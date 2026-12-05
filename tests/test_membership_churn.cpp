#include "../src/membership/membership.hpp"
#include "../src/transport/reliability/include/protocol.hpp"
#include <atomic>
#include <cassert>
#include <chrono>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

using namespace p2p;
using namespace p2p::membership;

namespace {

constexpr uint32_t kHostIp = 0x0A000001u;

struct NodeHarness {
    uint16_t port = 0;
    std::atomic<bool> drop_tx{false};
    std::atomic<int> join_events{0};
    std::atomic<int> failed_events{0};
    std::atomic<uint16_t> last_failed_id{PEER_ID_NONE};
    std::unique_ptr<MembershipManager> mgr;
};

class MockBus {
public:
    void attach(NodeHarness* node) {
        std::lock_guard<std::mutex> lock(mu_);
        nodes_[node->port] = node;
    }

    void detach(uint16_t port) {
        std::lock_guard<std::mutex> lock(mu_);
        nodes_.erase(port);
    }

    bool send(uint16_t src_port, uint32_t dst_ip, uint16_t dst_port,
              const std::vector<uint8_t>& datagram) {
        NodeHarness* sender = find(src_port);
        if (!sender || sender->drop_tx.load()) return false;

        Packet pkt{};
        if (decodePacket(datagram, pkt) != DecodeStatus::OK) return false;

        bool is_bcast = (dst_ip == 0xFFFFFFFFu) || ((dst_ip & 0xFFu) == 0xFFu);
        std::vector<NodeHarness*> targets;
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (is_bcast) {
                for (auto& [port, n] : nodes_) {
                    if (port != src_port) targets.push_back(n);
                }
            } else {
                auto it = nodes_.find(dst_port);
                if (it != nodes_.end()) targets.push_back(it->second);
            }
        }

        for (NodeHarness* target : targets) {
            if (!target->drop_tx.load()) {
                const uint8_t* ptr = pkt.payload.empty() ? nullptr : pkt.payload.data();
                target->mgr->handle_control_packet(pkt.header.msg_type, ptr,
                                                   pkt.payload.size(), kHostIp, src_port);
            }
        }
        return true;
    }

private:
    NodeHarness* find(uint16_t port) {
        std::lock_guard<std::mutex> lock(mu_);
        auto it = nodes_.find(port);
        return (it != nodes_.end()) ? it->second : nullptr;
    }

    std::mutex mu_;
    std::map<uint16_t, NodeHarness*> nodes_;
};

void wire_node(MockBus& bus, NodeHarness& node, uint16_t port) {
    node.port = port;
    node.mgr = std::make_unique<MembershipManager>(
        port, [&bus, port](uint32_t dst_ip, uint16_t dst_port, const std::vector<uint8_t>& dgram) {
            return bus.send(port, dst_ip, dst_port, dgram);
        });

    node.mgr->on_peer_joined([&node](const ActivePeer&) {
        node.join_events.fetch_add(1);
    });
    node.mgr->on_peer_failed([&node](uint16_t peer_id) {
        node.last_failed_id.store(peer_id);
        node.failed_events.fetch_add(1);
    });
    bus.attach(&node);
}

void test_peer_list_merge_and_graceful_leave() {
    MockBus bus;
    NodeHarness n1, n2, n3;
    wire_node(bus, n1, 9101);
    wire_node(bus, n2, 9102);
    wire_node(bus, n3, 9103);

    n1.mgr->start();
    n2.mgr->start("10.0.0.1", 9101);
    n3.mgr->start("10.0.0.1", 9101);

    std::this_thread::sleep_for(std::chrono::milliseconds(150));

    assert(n1.mgr->get_active_peers().size() == 3);
    assert(n2.mgr->get_active_peers().size() == 3);
    assert(n3.mgr->get_active_peers().size() == 3);

    uint16_t n3_id = n3.mgr->local_peer_id();
    auto t0 = std::chrono::steady_clock::now();
    n3.mgr->stop();
    bus.detach(9103);

    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - t0).count();

    assert(elapsed_ms < 1000);
    assert(n1.mgr->get_active_peers().size() == 2);
    assert(n2.mgr->get_active_peers().size() == 2);
    assert(n1.last_failed_id.load() == n3_id);
    assert(n2.last_failed_id.load() == n3_id);

    n2.mgr->stop();
    n1.mgr->stop();
    std::cout << "[PASS] PEER_LIST merge & graceful LEAVE (<1s)\n";
}

void test_sigkill_timeout_and_stale_heartbeat() {
    MockBus bus;
    NodeHarness n1, n2;
    wire_node(bus, n1, 9201);
    wire_node(bus, n2, 9202);

    n1.mgr->start();
    n2.mgr->start("10.0.0.1", 9201);
    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    assert(n1.mgr->get_active_peers().size() == 2);

    uint16_t n2_id = n2.mgr->local_peer_id();

    auto kill_start = std::chrono::steady_clock::now();
    n2.drop_tx.store(true);

    while (n1.failed_events.load() == 0) {
        auto waited = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - kill_start).count();
        assert(waited <= 5000);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    assert(n1.last_failed_id.load() == n2_id);
    assert(n1.mgr->get_active_peers().size() == 1);

    n1.mgr->handle_control_packet(HEARTBEAT, nullptr, 0, kHostIp, 9202);

    assert(n1.mgr->get_active_peers().size() == 1);
    bool found_dead_as_alive = false;
    for (const auto& p : n1.mgr->get_all_peers()) {
        if (p.peer_id == n2_id && p.status != PeerStatus::DEAD) {
            found_dead_as_alive = true;
        }
    }
    assert(!found_dead_as_alive);

    n2.mgr->stop();
    n1.mgr->stop();
    std::cout << "[PASS] SIGKILL heartbeat eviction (<=5s) & stale HEARTBEAT isolation\n";
}

void test_concurrent_table_stress() {
    MockBus bus;
    NodeHarness n1;
    wire_node(bus, n1, 9301);
    n1.mgr->start();

    std::atomic<bool> stop_stress{false};

    for (uint16_t i = 0; i < 16; ++i) {
        uint16_t pid   = static_cast<uint16_t>(0x2000 + i);
        uint16_t pport = static_cast<uint16_t>(9400 + i);
        MemberInfo info{pid, pport, JOIN_STATUS_OK, static_cast<uint32_t>(0xABC00 + i)};
        auto raw = encode(info);
        n1.mgr->handle_control_packet(JOIN, raw.data(), raw.size(), kHostIp, pport);
    }
    assert(n1.mgr->get_active_peers().size() == 17);

    std::vector<std::thread> workers;
    for (int r = 0; r < 4; ++r) {
        workers.emplace_back([&]() {
            while (!stop_stress.load()) {
                auto active = n1.mgr->get_active_peers();
                auto all    = n1.mgr->get_all_peers();
                assert(!active.empty());
                assert(all.size() >= active.size());
            }
        });
    }

    for (int w = 0; w < 4; ++w) {
        workers.emplace_back([&, w]() {
            uint16_t idx = static_cast<uint16_t>(w);
            while (!stop_stress.load()) {
                uint16_t slot  = static_cast<uint16_t>(idx % 16);
                uint16_t pid   = static_cast<uint16_t>(0x2000 + slot);
                uint16_t pport = static_cast<uint16_t>(9400 + slot);
                n1.mgr->notify_activity_by_id(pid);
                n1.mgr->handle_control_packet(HEARTBEAT, nullptr, 0, kHostIp, pport);
                ++idx;
            }
        });
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    stop_stress.store(true);
    for (auto& t : workers) t.join();

    assert(n1.mgr->get_active_peers().size() == 17);
    n1.mgr->stop();
    std::cout << "[PASS] Concurrent ActivePeerTable multi-threaded read/write stress\n";
}

} // namespace

int main() {
    test_peer_list_merge_and_graceful_leave();
    test_sigkill_timeout_and_stale_heartbeat();
    test_concurrent_table_stress();
    std::cout << "All P2P-37 membership churn & concurrency tests passed.\n";
    return 0;
}
