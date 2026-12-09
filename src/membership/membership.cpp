#include "membership.hpp"
#include "../transport/reliability/include/protocol.hpp"
#include <iostream>
#include <random>
#include <set>

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#include <iphlpapi.h>
#else
#include <arpa/inet.h>
#include <ifaddrs.h>
#include <net/if.h>
#include <netinet/in.h>
#endif

namespace p2p::membership {

uint64_t MembershipManager::now_ms() {
    using namespace std::chrono;
    return static_cast<uint64_t>(
        duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count());
}

uint16_t MembershipManager::generate_candidate_id() const {
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<uint16_t> dist(1, 0xFFFE);
    return dist(gen);
}

std::vector<uint32_t> MembershipManager::get_broadcast_targets() const {
    std::set<uint32_t> targets;
    targets.insert(INADDR_BROADCAST);

#ifdef _WIN32
    ULONG buf_len = 15000;
    std::vector<uint8_t> buf(buf_len);
    auto* addrs = reinterpret_cast<PIP_ADAPTER_ADDRESSES>(buf.data());
    if (GetAdaptersAddresses(AF_INET, GAA_FLAG_INCLUDE_PREFIX, nullptr, addrs, &buf_len) == NO_ERROR) {
        for (auto* a = addrs; a != nullptr; a = a->Next) {
            if (a->OperStatus != IfOperStatusUp || a->IfType == IF_TYPE_SOFTWARE_LOOPBACK) continue;
            for (auto* u = a->FirstUnicastAddress; u != nullptr; u = u->Next) {
                auto* sin = reinterpret_cast<sockaddr_in*>(u->Address.lpSockaddr);
                uint32_t ip = ntohl(sin->sin_addr.s_addr);
                uint8_t prefix = u->OnLinkPrefixLength;
                uint32_t mask = (prefix == 0) ? 0 : (0xFFFFFFFFu << (32 - prefix));
                targets.insert(ip | ~mask);
            }
        }
    }
#else
    struct ifaddrs* ifaddr = nullptr;
    if (getifaddrs(&ifaddr) == 0) {
        for (auto* ifa = ifaddr; ifa != nullptr; ifa = ifa->ifa_next) {
            if (!ifa->ifa_addr || ifa->ifa_addr->sa_family != AF_INET) continue;
            if (!(ifa->ifa_flags & IFF_UP) || (ifa->ifa_flags & IFF_LOOPBACK)) continue;
            auto* sin = reinterpret_cast<sockaddr_in*>(ifa->ifa_addr);
            auto* net = reinterpret_cast<sockaddr_in*>(ifa->ifa_netmask);
            uint32_t ip = ntohl(sin->sin_addr.s_addr);
            uint32_t mask = net ? ntohl(net->sin_addr.s_addr) : 0xFFFFFF00u;
            targets.insert(ip | ~mask);
        }
        freeifaddrs(ifaddr);
    }
#endif
    return {targets.begin(), targets.end()};
}

uint32_t MembershipManager::resolve_local_ip_for(uint32_t remote_ip_host) const {
    if (remote_ip_host == INADDR_LOOPBACK) return INADDR_LOOPBACK;

#ifdef _WIN32
    ULONG buf_len = 15000;
    std::vector<uint8_t> buf(buf_len);
    auto* addrs = reinterpret_cast<PIP_ADAPTER_ADDRESSES>(buf.data());
    if (GetAdaptersAddresses(AF_INET, GAA_FLAG_INCLUDE_PREFIX, nullptr, addrs, &buf_len) == NO_ERROR) {
        for (auto* a = addrs; a != nullptr; a = a->Next) {
            if (a->OperStatus != IfOperStatusUp || a->IfType == IF_TYPE_SOFTWARE_LOOPBACK) continue;
            for (auto* u = a->FirstUnicastAddress; u != nullptr; u = u->Next) {
                auto* sin = reinterpret_cast<sockaddr_in*>(u->Address.lpSockaddr);
                uint32_t ip = ntohl(sin->sin_addr.s_addr);
                uint8_t prefix = u->OnLinkPrefixLength;
                uint32_t mask = (prefix == 0) ? 0 : (0xFFFFFFFFu << (32 - prefix));
                if ((ip & mask) == (remote_ip_host & mask)) return ip;
            }
        }
    }
#else
    struct ifaddrs* ifaddr = nullptr;
    if (getifaddrs(&ifaddr) == 0) {
        uint32_t matched = 0;
        for (auto* ifa = ifaddr; ifa != nullptr; ifa = ifa->ifa_next) {
            if (!ifa->ifa_addr || ifa->ifa_addr->sa_family != AF_INET) continue;
            if (!(ifa->ifa_flags & IFF_UP) || (ifa->ifa_flags & IFF_LOOPBACK)) continue;
            auto* sin = reinterpret_cast<sockaddr_in*>(ifa->ifa_addr);
            auto* net = reinterpret_cast<sockaddr_in*>(ifa->ifa_netmask);
            uint32_t ip = ntohl(sin->sin_addr.s_addr);
            uint32_t mask = net ? ntohl(net->sin_addr.s_addr) : 0xFFFFFF00u;
            if ((ip & mask) == (remote_ip_host & mask)) {
                matched = ip;
                break;
            }
        }
        freeifaddrs(ifaddr);
        if (matched != 0) return matched;
    }
#endif
    return INADDR_LOOPBACK;
}

MembershipManager::MembershipManager(uint16_t listen_port, SendDatagramFn send_fn)
    : listen_port_(listen_port), send_fn_(std::move(send_fn)) {
    std::random_device rd;
    std::mt19937 gen(rd());
    local_incarnation_ = gen();
    local_peer_id_.store(generate_candidate_id());
}

MembershipManager::~MembershipManager() {
    stop();
}

void MembershipManager::set_send_fn(SendDatagramFn send_fn) {
    send_fn_ = std::move(send_fn);
}

void MembershipManager::start(const std::string& bootstrap_ip, uint16_t bootstrap_port) {
    if (running_.exchange(true)) return;
    run_discovery(bootstrap_ip, bootstrap_port);
    heartbeat_thread_ = std::thread(&MembershipManager::heartbeat_loop, this);
    sweeper_thread_   = std::thread(&MembershipManager::sweeper_loop, this);
}

void MembershipManager::stop() {
    if (!running_.exchange(false)) return;

    auto active  = get_active_peers();
    uint16_t my_id = local_peer_id_.load();

    std::vector<ActivePeer> remaining;
    remaining.reserve(active.size());
    for (const auto& p : active) {
        if (p.peer_id != my_id && p.status != PeerStatus::DEAD) {
            remaining.push_back(p);
        }
    }

    std::vector<PeerLeavingCb> l_cbs;
    {
        std::lock_guard<std::mutex> lock(cb_mutex_);
        l_cbs = leaving_cbs_;
    }
    for (const auto& cb : l_cbs) {
        cb(my_id, remaining);
    }

    MemberInfo info{my_id, listen_port_, JOIN_STATUS_OK, local_incarnation_};
    auto payload = encode(info);

    for (const auto& p : active) {
        if (p.peer_id != my_id) {
            send_msg(LEAVE, p.ipv4, p.port, payload);
        }
    }

    if (heartbeat_thread_.joinable()) heartbeat_thread_.join();
    if (sweeper_thread_.joinable()) sweeper_thread_.join();
}

void MembershipManager::on_peer_failed(PeerFailedCb cb) {
    std::lock_guard<std::mutex> lock(cb_mutex_);
    failed_cbs_.push_back(std::move(cb));
}

void MembershipManager::on_peer_left(PeerFailedCb cb) {
    std::lock_guard<std::mutex> lock(cb_mutex_);
    failed_cbs_.push_back(std::move(cb));
}

void MembershipManager::on_peer_joined(PeerJoinedCb cb) {
    std::lock_guard<std::mutex> lock(cb_mutex_);
    join_cbs_.push_back(std::move(cb));
}

void MembershipManager::on_peer_leaving(PeerLeavingCb cb) {
    std::lock_guard<std::mutex> lock(cb_mutex_);
    leaving_cbs_.push_back(std::move(cb));
}

void MembershipManager::on_peer_restarted(SessionResetCb cb) {
    std::lock_guard<std::mutex> lock(cb_mutex_);
    reset_cbs_.push_back(std::move(cb));
}

std::vector<ActivePeer> MembershipManager::get_active_peers() const {
    std::shared_lock<std::shared_mutex> lock(table_mutex_);
    std::vector<ActivePeer> out;
    out.reserve(peers_.size());
    for (const auto& [id, peer] : peers_) {
        if (peer.status != PeerStatus::DEAD) {
            out.push_back(peer);
        }
    }
    return out;
}

std::vector<ActivePeer> MembershipManager::get_all_peers() const {
    std::shared_lock<std::shared_mutex> lock(table_mutex_);
    std::vector<ActivePeer> out;
    out.reserve(peers_.size());
    for (const auto& [id, peer] : peers_) {
        out.push_back(peer);
    }
    return out;
}

void MembershipManager::send_msg(uint8_t msg_type, uint32_t dst_ipv4_host, uint16_t dst_port,
                                 const std::vector<uint8_t>& payload) {
    std::vector<uint8_t> datagram;
    if (!encodePacket(msg_type, 0, STREAM_CONTROL, 0, 0, payload, datagram)) return;
    if (send_fn_) send_fn_(dst_ipv4_host, dst_port, datagram);
}

void MembershipManager::run_discovery(const std::string& bootstrap_ip, uint16_t bootstrap_port) {
    MemberInfo self_info{local_peer_id_.load(), listen_port_, JOIN_STATUS_OK, local_incarnation_};
    auto payload = encode(self_info);

    uint32_t boot_ip_host = 0;
    if (!bootstrap_ip.empty() && bootstrap_port > 0) {
        in_addr addr{};
        if (inet_pton(AF_INET, bootstrap_ip.c_str(), &addr) == 1) {
            boot_ip_host = ntohl(addr.s_addr);
        }
    }

    auto bcast_targets = get_broadcast_targets();
    const int backoffs_ms[3] = {500, 1000, 2000};

    for (int attempt = 0; attempt < 3 && !joined_.load() && running_.load(); ++attempt) {
        for (uint32_t bcast : bcast_targets) {
            send_msg(DISCOVER, bcast, listen_port_, payload);
        }
        if (boot_ip_host != 0) {
            send_msg(DISCOVER, boot_ip_host, bootstrap_port, payload);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(backoffs_ms[attempt]));
    }

    if (!joined_.load()) {
        std::unique_lock<std::shared_mutex> lock(table_mutex_);
        uint16_t my_id = local_peer_id_.load();
        uint64_t t = now_ms();
        peers_[my_id] = ActivePeer{my_id, INADDR_LOOPBACK, listen_port_,
                                   PeerStatus::ALIVE, local_incarnation_, t, t};
        joined_.store(true);
    }
}

void MembershipManager::notify_activity_by_id(uint16_t peer_id) {
    uint64_t t = now_ms();
    std::unique_lock<std::shared_mutex> lock(table_mutex_);
    auto it = peers_.find(peer_id);
    if (it != peers_.end() && it->second.status != PeerStatus::DEAD) {
        it->second.last_seen_ms = t;
        if (it->second.status == PeerStatus::SUSPECT) it->second.status = PeerStatus::ALIVE;
    }
}

void MembershipManager::notify_activity_by_endpoint(uint32_t src_ipv4_host, uint16_t src_port) {
    uint64_t t = now_ms();
    std::unique_lock<std::shared_mutex> lock(table_mutex_);
    for (auto& [id, peer] : peers_) {
        if (peer.ipv4 == src_ipv4_host && peer.port == src_port && peer.status != PeerStatus::DEAD) {
            peer.last_seen_ms = t;
            if (peer.status == PeerStatus::SUSPECT) peer.status = PeerStatus::ALIVE;
            break;
        }
    }
}

void MembershipManager::handle_control_packet(uint8_t msg_type, const uint8_t* payload_ptr,
                                              size_t payload_len, uint32_t src_ipv4_host,
                                              uint16_t src_port) {
    uint64_t t = now_ms();
    notify_activity_by_endpoint(src_ipv4_host, src_port);

    std::vector<uint8_t> payload;
    if (payload_ptr != nullptr && payload_len > 0) {
        payload.assign(payload_ptr, payload_ptr + payload_len);
    }

    switch (msg_type) {
        case DISCOVER: {
            if (!joined_.load()) return;
            MemberInfo probe{};
            if (!decode(payload, probe)) return;

            uint16_t reply_port = (probe.udp_port != 0) ? probe.udp_port : src_port;
            uint16_t my_id      = local_peer_id_.load();
            uint32_t my_lan_ip  = resolve_local_ip_for(src_ipv4_host);

            std::vector<PeerEntry> entries;
            {
                std::shared_lock<std::shared_mutex> lock(table_mutex_);
                for (const auto& [id, p] : peers_) {
                    if (p.status == PeerStatus::DEAD) continue;
                    uint32_t advertised_ip = (id == my_id && p.ipv4 == INADDR_LOOPBACK)
                                                 ? my_lan_ip
                                                 : p.ipv4;
                    entries.push_back(PeerEntry{p.peer_id, advertised_ip, p.port});
                }
            }
            send_msg(PEER_LIST, src_ipv4_host, reply_port, encode(entries));
            break;
        }

        case PEER_LIST: {
            std::vector<PeerEntry> entries;
            if (!decode(payload, entries)) return;

            uint16_t my_id = local_peer_id_.load();
            std::vector<PeerEntry> targets;
            {
                std::unique_lock<std::shared_mutex> lock(table_mutex_);
                for (const auto& e : entries) {
                    if (e.peer_id == PEER_ID_NONE || e.peer_id == my_id) continue;
                    uint32_t peer_ip = (e.ipv4 == INADDR_LOOPBACK) ? src_ipv4_host : e.ipv4;
                    auto it = peers_.find(e.peer_id);
                    if (it == peers_.end() || it->second.status == PeerStatus::DEAD) {
                        peers_[e.peer_id] = ActivePeer{e.peer_id, peer_ip, e.port,
                                                       PeerStatus::ALIVE, 0, t, t};
                        targets.push_back(PeerEntry{e.peer_id, peer_ip, e.port});
                    }
                }
            }

            if (!joined_.load() || !targets.empty()) {
                MemberInfo my_info{my_id, listen_port_, JOIN_STATUS_OK, local_incarnation_};
                auto join_payload = encode(my_info);
                for (const auto& target : targets) {
                    send_msg(JOIN, target.ipv4, target.port, join_payload);
                }
            }
            break;
        }

        case JOIN: {
            if (!joined_.load()) return;
            MemberInfo joiner{};
            if (!decode(payload, joiner)) return;

            uint16_t joiner_port = (joiner.udp_port != 0) ? joiner.udp_port : src_port;
            uint16_t my_id       = local_peer_id_.load();
            uint32_t my_lan_ip   = resolve_local_ip_for(src_ipv4_host);

            bool id_taken  = false;
            bool is_new    = false;
            bool restarted = false;
            ActivePeer new_peer{};
            std::vector<PeerEntry> current_list;

            {
                std::unique_lock<std::shared_mutex> lock(table_mutex_);
                auto it = peers_.find(joiner.peer_id);
                if (it != peers_.end() && it->second.status != PeerStatus::DEAD &&
                    (it->second.ipv4 != src_ipv4_host || it->second.port != joiner_port)) {
                    id_taken = true;
                } else {
                    if (it != peers_.end() && it->second.incarnation != 0 &&
                        it->second.incarnation != joiner.incarnation) {
                        restarted = true;
                    }
                    if (it == peers_.end() || it->second.status == PeerStatus::DEAD ||
                        it->second.incarnation == 0) {
                        is_new = true;
                    }
                    new_peer = ActivePeer{joiner.peer_id, src_ipv4_host, joiner_port,
                                          PeerStatus::ALIVE, joiner.incarnation, t, t};
                    peers_[joiner.peer_id] = new_peer;

                    for (const auto& [id, p] : peers_) {
                        if (p.status == PeerStatus::DEAD) continue;
                        uint32_t advertised_ip = (id == my_id && p.ipv4 == INADDR_LOOPBACK)
                                                     ? my_lan_ip
                                                     : p.ipv4;
                        current_list.push_back(PeerEntry{p.peer_id, advertised_ip, p.port});
                    }
                }
            }

            if (id_taken) {
                MemberInfo reject{joiner.peer_id, listen_port_, JOIN_STATUS_ID_TAKEN, local_incarnation_};
                send_msg(JOIN_ACK, src_ipv4_host, joiner_port, encode(reject));
                return;
            }

            MemberInfo ack_info{my_id, listen_port_, JOIN_STATUS_OK, local_incarnation_};
            send_msg(JOIN_ACK, src_ipv4_host, joiner_port, encode(ack_info));
            send_msg(PEER_LIST, src_ipv4_host, joiner_port, encode(current_list));

            std::vector<SessionResetCb> r_cbs;
            std::vector<PeerJoinedCb> j_cbs;
            {
                std::lock_guard<std::mutex> lock(cb_mutex_);
                if (restarted) r_cbs = reset_cbs_;
                if (is_new) j_cbs = join_cbs_;
            }
            for (const auto& cb : r_cbs) cb(joiner.peer_id);
            for (const auto& cb : j_cbs) cb(new_peer);
            break;
        }

        case JOIN_ACK: {
            MemberInfo ack{};
            if (!decode(payload, ack)) return;

            if (ack.status == JOIN_STATUS_ID_TAKEN) {
                uint16_t fresh_id = generate_candidate_id();
                local_peer_id_.store(fresh_id);
                MemberInfo retry{fresh_id, listen_port_, JOIN_STATUS_OK, local_incarnation_};
                send_msg(JOIN, src_ipv4_host, src_port, encode(retry));
                return;
            }

            uint16_t responder_port = (ack.udp_port != 0) ? ack.udp_port : src_port;
            bool notify_join = false;
            ActivePeer confirmed_peer{};

            {
                std::unique_lock<std::shared_mutex> lock(table_mutex_);
                uint16_t my_id = local_peer_id_.load();
                if (peers_.find(my_id) == peers_.end()) {
                    peers_[my_id] = ActivePeer{my_id, INADDR_LOOPBACK, listen_port_,
                                               PeerStatus::ALIVE, local_incarnation_, t, t};
                }

                auto it = peers_.find(ack.peer_id);
                if (it == peers_.end() || it->second.status == PeerStatus::DEAD ||
                    it->second.incarnation == 0) {
                    notify_join = true;
                }
                confirmed_peer = ActivePeer{ack.peer_id, src_ipv4_host, responder_port,
                                            PeerStatus::ALIVE, ack.incarnation, t, t};
                peers_[ack.peer_id] = confirmed_peer;
            }

            joined_.store(true);

            if (notify_join && ack.peer_id != local_peer_id_.load()) {
                std::vector<PeerJoinedCb> j_cbs;
                {
                    std::lock_guard<std::mutex> lock(cb_mutex_);
                    j_cbs = join_cbs_;
                }
                for (const auto& cb : j_cbs) cb(confirmed_peer);
            }
            break;
        }

        case LEAVE: {
            MemberInfo leaver{};
            if (!decode(payload, leaver)) return;

            bool was_alive = false;
            {
                std::unique_lock<std::shared_mutex> lock(table_mutex_);
                auto it = peers_.find(leaver.peer_id);
                if (it != peers_.end() && it->second.status != PeerStatus::DEAD) {
                    it->second.status = PeerStatus::DEAD;
                    was_alive = true;
                }
            }

            if (was_alive) {
                std::vector<PeerFailedCb> f_cbs;
                {
                    std::lock_guard<std::mutex> lock(cb_mutex_);
                    f_cbs = failed_cbs_;
                }
                for (const auto& cb : f_cbs) cb(leaver.peer_id);
            }
            break;
        }

        case HEARTBEAT:
        default:
            break;
    }
}

void MembershipManager::heartbeat_loop() {
    while (running_.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(SWEEPER_TICK_MS));
        if (!joined_.load()) continue;

        uint64_t t = now_ms();
        uint16_t my_id = local_peer_id_.load();
        std::vector<ActivePeer> targets;

        {
            std::unique_lock<std::shared_mutex> lock(table_mutex_);
            for (auto& [id, p] : peers_) {
                if (id != my_id && p.status != PeerStatus::DEAD &&
                    (t - p.last_tx_ms >= HEARTBEAT_INTERVAL_MS)) {
                    p.last_tx_ms = t;
                    targets.push_back(p);
                }
            }
        }

        for (const auto& dst : targets) {
            send_msg(HEARTBEAT, dst.ipv4, dst.port, {});
        }
    }
}

void MembershipManager::sweeper_loop() {
    while (running_.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(SWEEPER_TICK_MS));
        if (!joined_.load()) continue;

        uint16_t my_id = local_peer_id_.load();
        std::vector<uint16_t> failed_peers;

        {
            std::unique_lock<std::shared_mutex> lock(table_mutex_);
            uint64_t t = now_ms();
            for (auto& [id, p] : peers_) {
                if (id == my_id || p.status == PeerStatus::DEAD || t <= p.last_seen_ms) continue;
                uint64_t silence = t - p.last_seen_ms;
                if (silence > DEAD_TIMEOUT_MS) {
                    p.status = PeerStatus::DEAD;
                    failed_peers.push_back(id);
                } else if (silence > SUSPECT_TIMEOUT_MS && p.status == PeerStatus::ALIVE) {
                    p.status = PeerStatus::SUSPECT;
                }
            }
        }

        if (!failed_peers.empty()) {
            std::vector<PeerFailedCb> f_cbs;
            {
                std::lock_guard<std::mutex> lock(cb_mutex_);
                f_cbs = failed_cbs_;
            }
            for (uint16_t dead_id : failed_peers) {
                for (const auto& cb : f_cbs) cb(dead_id);
            }
        }
    }
}

} // namespace p2p::membership
