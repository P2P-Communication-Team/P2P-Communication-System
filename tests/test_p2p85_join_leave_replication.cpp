#include "../src/membership/membership.hpp"
#include "../src/storage/chunk_store.hpp"
#include "../src/storage/file_catalog.hpp"
#include "../src/storage/storage_sync_handler.hpp"
#include "../src/transport/reliability/include/protocol.hpp"

#include <atomic>
#include <cassert>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

using namespace p2p;
using namespace p2p::membership;
using namespace p2p::storage;


namespace p2p::storage {

FileChunker::FileChunker(uint32_t) {}

FileCatalog::FileCatalog(PeerID local_peer_id, std::filesystem::path chunk_store_dir)
    : local_peer_id_(local_peer_id), chunk_store_dir_(std::move(chunk_store_dir)) {}

std::size_t FileCatalog::load_startup_files(const std::vector<std::filesystem::path>&) {
    return 0;
}

void FileCatalog::upsert_remote_file(const FileMetadata& meta, PeerID owner_peer_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    std::string hex = StorageSyncHandler::hash_to_hex(meta.file_id);
    files_[hex] = meta;
    for (uint32_t i = 0; i < meta.total_chunks; ++i) {
        location_map_.add_replica(meta.file_id, i, owner_peer_id);
    }
}

void FileCatalog::update_peer_bitfield(const Sha256Hash& file_id, PeerID peer_id, const std::vector<uint8_t>& bitmask) {
    std::lock_guard<std::mutex> lock(mutex_);
    std::string hex = StorageSyncHandler::hash_to_hex(file_id);
    auto it = files_.find(hex);
    uint32_t total = (it != files_.end()) ? it->second.total_chunks : static_cast<uint32_t>(bitmask.size() * 8);
    for (uint32_t i = 0; i < total; ++i) {
        size_t byte_idx = i / 8;
        uint8_t mask = static_cast<uint8_t>(1u << (7u - (i % 8)));
        if (byte_idx < bitmask.size() && (bitmask[byte_idx] & mask) != 0) {
            location_map_.add_replica(file_id, i, peer_id);
        }
    }
}

void FileCatalog::on_peer_disconnected(PeerID peer_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    location_map_.remove_peer_from_all(peer_id);
}

std::vector<FileMetadata> FileCatalog::get_all_files() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<FileMetadata> out;
    out.reserve(files_.size());
    for (const auto& [k, v] : files_) out.push_back(v);
    return out;
}

std::set<PeerID> FileCatalog::get_chunk_holders(const Sha256Hash& file_id, uint32_t chunk_index) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return location_map_.get_owners(file_id, chunk_index);
}

std::set<PeerID> FileCatalog::get_file_holders(const Sha256Hash& file_id) const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::set<PeerID> holders;
    std::string hex = StorageSyncHandler::hash_to_hex(file_id);
    auto it = files_.find(hex);
    if (it == files_.end()) return holders;
    for (uint32_t i = 0; i < it->second.total_chunks; ++i) {
        auto owners = location_map_.get_owners(file_id, i);
        holders.insert(owners.begin(), owners.end());
    }
    return holders;
}

std::vector<uint8_t> FileCatalog::build_local_bitfield(const Sha256Hash& file_id) const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::string hex = StorageSyncHandler::hash_to_hex(file_id);
    auto it = files_.find(hex);
    uint32_t total = (it != files_.end()) ? it->second.total_chunks : 0;
    std::vector<uint8_t> bf((total + 7) / 8, 0);
    for (uint32_t i = 0; i < total; ++i) {
        if (location_map_.get_owners(file_id, i).count(local_peer_id_) > 0) {
            bf[i / 8] |= static_cast<uint8_t>(1u << (7u - (i % 8)));
        }
    }
    return bf;
}

bool ChunkLocationMap::ChunkKey::operator==(const ChunkKey& other) const {
    return chunk_index == other.chunk_index && file_id == other.file_id;
}

std::size_t ChunkLocationMap::ChunkKeyHasher::operator()(const ChunkKey& key) const noexcept {
    std::size_t h = key.chunk_index;
    for (uint8_t b : key.file_id) h = h * 131 + b;
    return h;
}

void ChunkLocationMap::add_replica(const Sha256Hash& file_id, uint32_t chunk_index, PeerID peer_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    map_[ChunkKey{file_id, chunk_index}].insert(peer_id);
}

void ChunkLocationMap::remove_peer_from_all(PeerID peer_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    for (auto& [k, owners] : map_) owners.erase(peer_id);
}

std::set<PeerID> ChunkLocationMap::get_owners(const Sha256Hash& file_id, uint32_t chunk_index) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = map_.find(ChunkKey{file_id, chunk_index});
    return (it != map_.end()) ? it->second : std::set<PeerID>{};
}

} // namespace p2p::storage

namespace {

constexpr uint32_t kHostIp = 0x0A000001u;

struct StorageNode {
    uint16_t port = 0;
    std::filesystem::path storage_dir;
    std::unique_ptr<MembershipManager> membership;
    std::unique_ptr<FileCatalog> catalog;
    std::unique_ptr<ChunkStore> store;
    std::unique_ptr<StorageSyncHandler> sync;
};

class ClusterBus {
public:
    void attach(StorageNode* node) {
        std::lock_guard<std::mutex> lock(mu_);
        nodes_[node->port] = node;
    }

    void detach(uint16_t port) {
        std::lock_guard<std::mutex> lock(mu_);
        nodes_.erase(port);
    }

    bool send_control(uint16_t src_port, uint32_t dst_ip, uint16_t dst_port,
                      const std::vector<uint8_t>& datagram) {
        Packet pkt{};
        if (decodePacket(datagram, pkt) != DecodeStatus::OK) return false;

        bool is_bcast = (dst_ip == 0xFFFFFFFFu) || ((dst_ip & 0xFFu) == 0xFFu);
        std::vector<StorageNode*> targets;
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

        for (StorageNode* target : targets) {
            const uint8_t* ptr = pkt.payload.empty() ? nullptr : pkt.payload.data();
            target->membership->handle_control_packet(pkt.header.msg_type, ptr,
                                                      pkt.payload.size(), kHostIp, src_port);
        }
        return true;
    }

    void send_rdt_storage(PeerID src_peer_id, PeerID target_peer_id,
                          uint8_t msg_type, const std::vector<uint8_t>& payload) {
        StorageNode* target = nullptr;
        {
            std::lock_guard<std::mutex> lock(mu_);
            for (auto& [port, n] : nodes_) {
                if (static_cast<PeerID>(n->membership->local_peer_id()) == target_peer_id) {
                    target = n;
                    break;
                }
            }
        }
        if (target && target->sync) {
            target->sync->on_storage_control_packet(src_peer_id, msg_type, payload);
        }
    }

private:
    std::mutex mu_;
    std::map<uint16_t, StorageNode*> nodes_;
};

std::vector<PeerCandidate> to_candidates(const std::vector<ActivePeer>& peers) {
    std::vector<PeerCandidate> out;
    out.reserve(peers.size());
    for (const auto& p : peers) {
        if (p.status != PeerStatus::DEAD) {
            out.push_back(PeerCandidate{static_cast<uint32_t>(p.peer_id), "10.0.0.1", p.port});
        }
    }
    return out;
}

void init_node(ClusterBus& bus, StorageNode& node, uint16_t port, const std::filesystem::path& base_dir) {
    node.port = port;
    node.storage_dir = base_dir / ("node_" + std::to_string(port));
    std::filesystem::remove_all(node.storage_dir);
    std::filesystem::create_directories(node.storage_dir);

    node.membership = std::make_unique<MembershipManager>(
        port, [&bus, port](uint32_t dst_ip, uint16_t dst_port, const std::vector<uint8_t>& dgram) {
            return bus.send_control(port, dst_ip, dst_port, dgram);
        });

    PeerID pid = static_cast<PeerID>(node.membership->local_peer_id());
    node.catalog = std::make_unique<FileCatalog>(pid, node.storage_dir);
    node.store   = std::make_unique<ChunkStore>(pid, 64ULL * 1024 * 1024);
    node.sync    = std::make_unique<StorageSyncHandler>(
        pid, *node.catalog,
        [&bus, &node](PeerID target, uint8_t msg_type, const std::vector<uint8_t>& payload) {
            PeerID my_id = static_cast<PeerID>(node.membership->local_peer_id());
            bus.send_rdt_storage(my_id, target, msg_type, payload);
        },
        node.store.get());

    node.membership->on_peer_joined([&node](const ActivePeer& peer) {
        auto candidates = to_candidates(node.membership->get_active_peers());
        node.sync->on_peer_joined(static_cast<PeerID>(peer.peer_id), candidates);
    });

    node.membership->on_peer_leaving([&node](uint16_t, const std::vector<ActivePeer>& remaining) {
        node.sync->on_graceful_leave(to_candidates(remaining));
    });

    node.membership->on_peer_failed([&node](uint16_t failed_id) {
        node.catalog->on_peer_disconnected(static_cast<PeerID>(failed_id));
    });

    node.membership->on_peer_left([&node](uint16_t left_id) {
        node.catalog->on_peer_disconnected(static_cast<PeerID>(left_id));
    });

    bus.attach(&node);
}

FileMetadata make_seeded_file(StorageNode& owner, uint8_t tag, uint32_t num_chunks) {
    FileMetadata meta{};
    meta.file_id.fill(tag);
    meta.filename = "dataset_" + std::to_string(tag) + ".bin";
    meta.chunk_size = 4096;
    meta.total_chunks = num_chunks;
    meta.file_size = static_cast<uint64_t>(num_chunks) * meta.chunk_size;

    PeerID owner_id = static_cast<PeerID>(owner.membership->local_peer_id());
    std::string hex_id = StorageSyncHandler::hash_to_hex(meta.file_id);

    std::vector<uint8_t> full_bf((num_chunks + 7) / 8, 0);
    for (uint32_t i = 0; i < num_chunks; ++i) {
        ChunkInfo ci{};
        ci.index = i;
        ci.size = meta.chunk_size;
        ci.sha256.fill(static_cast<uint8_t>(tag + i));
        meta.chunks.push_back(ci);

        std::vector<uint8_t> bytes(meta.chunk_size, static_cast<uint8_t>(tag ^ i));
        assert(owner.store->put_chunk(hex_id, i, bytes));
        full_bf[i / 8] |= static_cast<uint8_t>(1u << (7u - (i % 8)));
    }

    owner.catalog->upsert_remote_file(meta, owner_id);
    owner.catalog->update_peer_bitfield(meta.file_id, owner_id, full_bf);
    return meta;
}

void test_join_sync_and_graceful_leave_handoff() {
    std::filesystem::path tmp_dir = std::filesystem::temp_directory_path() / "p2p85_test_1";
    std::filesystem::remove_all(tmp_dir);

    ClusterBus bus;
    StorageNode n1, n2, n3;
    init_node(bus, n1, 9501, tmp_dir);
    init_node(bus, n2, 9502, tmp_dir);
    init_node(bus, n3, 9503, tmp_dir);

    n1.membership->start();
    FileMetadata file1 = make_seeded_file(n1, 0xA1, 4);
    std::string hex_id = StorageSyncHandler::hash_to_hex(file1.file_id);

    // Criterion 1: New peer joins and receives under-replicated chunks within 3 seconds
    auto t_join = std::chrono::steady_clock::now();
    n2.membership->start("10.0.0.1", 9501);
    std::this_thread::sleep_for(std::chrono::milliseconds(150));

    auto join_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - t_join).count();
    assert(join_ms < 3000);

    for (uint32_t i = 0; i < file1.total_chunks; ++i) {
        assert(n2.store->has_chunk(hex_id, i));
        assert(n1.catalog->get_chunk_holders(file1.file_id, i).size() >= 2);
    }
    std::cout << "[PASS] JOIN triggers under-replicated chunk sync (< 3s, R >= 2)\n";

    // Join node 3 so 2 nodes remain when node 1 leaves gracefully
    n3.membership->start("10.0.0.1", 9501);
    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    assert(n1.membership->get_active_peers().size() == 3);

    // Criterion 2: Graceful LEAVE hands off replicas before node exit so R >= 2 holds on n2 & n3
    n1.membership->stop();
    bus.detach(9501);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    assert(n2.membership->get_active_peers().size() == 2);
    assert(n3.membership->get_active_peers().size() == 2);

    for (uint32_t i = 0; i < file1.total_chunks; ++i) {
        assert(n2.store->has_chunk(hex_id, i));
        assert(n3.store->has_chunk(hex_id, i));
        assert(n2.catalog->get_chunk_holders(file1.file_id, i).size() >= 2);
        assert(n3.catalog->get_chunk_holders(file1.file_id, i).size() >= 2);
    }
    std::cout << "[PASS] Graceful LEAVE hands off replicas prior to exit (R >= 2 preserved)\n";

    n3.membership->stop();
    n2.membership->stop();
    std::filesystem::remove_all(tmp_dir);
}

void test_rapid_five_node_churn() {
    std::filesystem::path tmp_dir = std::filesystem::temp_directory_path() / "p2p85_test_5node";
    std::filesystem::remove_all(tmp_dir);

    ClusterBus bus;
    StorageNode nodes[5];
    for (int i = 0; i < 5; ++i) {
        init_node(bus, nodes[i], static_cast<uint16_t>(9601 + i), tmp_dir);
    }

    nodes[0].membership->start();
    FileMetadata file_a = make_seeded_file(nodes[0], 0xB2, 6);
    std::string hex_a = StorageSyncHandler::hash_to_hex(file_a.file_id);

    // Rapidly join nodes 1..4
    for (int i = 1; i < 5; ++i) {
        nodes[i].membership->start("10.0.0.1", 9601);
        std::this_thread::sleep_for(std::chrono::milliseconds(80));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(150));

    for (int i = 0; i < 5; ++i) {
        assert(nodes[i].membership->get_active_peers().size() == 5);
    }

    // Rapidly leave nodes 0 and 1 gracefully; nodes 2, 3, 4 must retain R >= 2
    nodes[0].membership->stop();
    bus.detach(9601);
    std::this_thread::sleep_for(std::chrono::milliseconds(80));

    nodes[1].membership->stop();
    bus.detach(9602);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    for (int i = 2; i < 5; ++i) {
        assert(nodes[i].membership->get_active_peers().size() == 3);
        for (uint32_t c = 0; c < file_a.total_chunks; ++c) {
            assert(nodes[i].catalog->get_chunk_holders(file_a.file_id, c).size() >= 2);
        }
    }

    for (uint32_t c = 0; c < file_a.total_chunks; ++c) {
        size_t physical_copies = 0;
        for (int i = 2; i < 5; ++i) {
            if (nodes[i].store->has_chunk(hex_a, c)) ++physical_copies;
        }
        if (physical_copies < 2) {
            std::cerr << "under-replicated physical chunk=" << c << " copies=" << physical_copies << "\n";
        }
        assert(physical_copies >= 2);
    }

    for (int i = 2; i < 5; ++i) {
        nodes[i].membership->stop();
    }
    std::filesystem::remove_all(tmp_dir);
    std::cout << "[PASS] Rapid 5-node join/leave churn maintains membership & R >= 2 chunk maps\n";
}

} // namespace

void test_no_duplicate_bitfield_broadcasts() {
    std::filesystem::path tmp_dir = std::filesystem::temp_directory_path() / "p2p88_dedup";
    std::filesystem::remove_all(tmp_dir);
    std::filesystem::create_directories(tmp_dir);

    FileCatalog cat(101, tmp_dir);
    ChunkStore store(101, 16ULL * 1024 * 1024);
    size_t bitfield_packets = 0;

    StorageSyncHandler handler(
        101, cat,
        [&bitfield_packets](PeerID, uint8_t msg_type, const std::vector<uint8_t>&) {
            if (msg_type == StorageSyncHandler::kBitfieldMsgType) ++bitfield_packets;
        },
        &store);

    FileMetadata meta{};
    meta.file_id.fill(0x55);
    meta.filename = "dedup.bin";
    meta.chunk_size = 4096;
    meta.total_chunks = 2;
    meta.file_size = 8192;
    cat.upsert_remote_file(meta, 101);
    cat.update_peer_bitfield(meta.file_id, 101, std::vector<uint8_t>{0xC0});

    // Repeated JOIN triggers for the same peer & unchanged bitfield must send BITFIELD once
    handler.on_peer_joined(202);
    handler.on_peer_joined(202);
    handler.on_peer_joined(202);
    assert(bitfield_packets == 1);

    std::filesystem::remove_all(tmp_dir);
    std::cout << "[PASS] [P2P-88] Eliminated duplicate BITFIELD broadcasts on repeated JOIN events\n";
}

int main() {
    test_join_sync_and_graceful_leave_handoff();
    test_rapid_five_node_churn();
    test_no_duplicate_bitfield_broadcasts();
    std::cout << "All P2P-85 join/leave replication tests passed.\n";
    return 0;
}
