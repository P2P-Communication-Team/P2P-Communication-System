#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <thread>
#include <vector>

namespace p2p::membership {

enum class PeerStatus : uint8_t {
    ALIVE   = 1,
    SUSPECT = 2,
    DEAD    = 3
};

struct ActivePeer {
    uint16_t   peer_id      = 0;
    uint32_t   ipv4         = 0;
    uint16_t   port         = 0;
    PeerStatus status       = PeerStatus::ALIVE;
    uint32_t   incarnation  = 0;
    uint64_t   last_seen_ms = 0;
    uint64_t   last_tx_ms   = 0;
};

using PeerFailedCb   = std::function<void(uint16_t peer_id)>;
using PeerJoinedCb   = std::function<void(const ActivePeer& peer)>;
using PeerLeavingCb  = std::function<void(uint16_t leaving_peer_id, const std::vector<ActivePeer>& remaining_peers)>;
using SessionResetCb = std::function<void(uint16_t peer_id)>;
using SendDatagramFn = std::function<bool(uint32_t dst_ipv4_host, uint16_t dst_port,
                                          const std::vector<uint8_t>& datagram)>;

class MembershipManager {
public:
    static constexpr uint64_t HEARTBEAT_INTERVAL_MS = 1000;
    static constexpr uint64_t SUSPECT_TIMEOUT_MS    = 2000;
    static constexpr uint64_t DEAD_TIMEOUT_MS       = 3500;
    static constexpr uint64_t SWEEPER_TICK_MS       = 250;

    explicit MembershipManager(uint16_t listen_port, SendDatagramFn send_fn = nullptr);
    ~MembershipManager();

    void set_send_fn(SendDatagramFn send_fn);
    void start(const std::string& bootstrap_ip = "", uint16_t bootstrap_port = 0);
    void stop();

    std::vector<ActivePeer> get_active_peers() const;
    std::vector<ActivePeer> get_all_peers() const;
    uint64_t current_time_ms() const { return now_ms(); }

    uint16_t local_peer_id() const { return local_peer_id_.load(); }
    uint32_t local_incarnation() const { return local_incarnation_; }

    void on_peer_failed(PeerFailedCb cb);
    void on_peer_left(PeerFailedCb cb);
    void on_peer_joined(PeerJoinedCb cb);
    void on_peer_leaving(PeerLeavingCb cb);
    void on_peer_restarted(SessionResetCb cb);

    void notify_activity_by_id(uint16_t peer_id);
    void notify_activity_by_endpoint(uint32_t src_ipv4_host, uint16_t src_port);
    void handle_control_packet(uint8_t msg_type, const uint8_t* payload, size_t payload_len,
                               uint32_t src_ipv4_host, uint16_t src_port);

private:
    static uint64_t now_ms();
    uint16_t generate_candidate_id() const;
    uint32_t resolve_local_ip_for(uint32_t remote_ip_host) const;
    std::vector<uint32_t> get_broadcast_targets() const;

    void send_msg(uint8_t msg_type, uint32_t dst_ipv4_host, uint16_t dst_port,
                  const std::vector<uint8_t>& payload);
    void run_discovery(const std::string& bootstrap_ip, uint16_t bootstrap_port);
    void heartbeat_loop();
    void sweeper_loop();

    uint16_t              listen_port_;
    SendDatagramFn        send_fn_;
    std::atomic<uint16_t> local_peer_id_{0};
    uint32_t              local_incarnation_ = 0;

    std::atomic<bool> running_{false};
    std::atomic<bool> joined_{false};

    mutable std::shared_mutex      table_mutex_;
    std::map<uint16_t, ActivePeer> peers_;

    std::mutex                  cb_mutex_;
    std::vector<PeerFailedCb>   failed_cbs_;
    std::vector<PeerJoinedCb>   join_cbs_;
    std::vector<PeerLeavingCb>  leaving_cbs_;
    std::vector<SessionResetCb> reset_cbs_;

    std::thread heartbeat_thread_;
    std::thread sweeper_thread_;
};

} // namespace p2p::membership
