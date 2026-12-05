#pragma once

#include <cstdint>
#include <string>
#include <vector>

namespace p2p::storage {

struct PeerCandidate {
    uint32_t peer_id;
    std::string ip;
    uint16_t port;
};

class ReplicaPlacer {
public:
    // Selects up to replication_factor distinct target peers deterministically
    // using Rendezvous (HRW) hashing over (file_id, chunk_index, peer_id).
    // Excludes local_peer_id when enough remote peers exist so no single remote
    // node is forced to hold 100% of every file.
    static std::vector<PeerCandidate> select_targets(
        const std::string& file_id,
        uint32_t chunk_index,
        uint32_t local_peer_id,
        const std::vector<PeerCandidate>& active_peers,
        size_t replication_factor = 2);

private:
    static uint64_t compute_hrw_weight(
        const std::string& file_id,
        uint32_t chunk_index,
        uint32_t peer_id);
};

} // namespace p2p::storage