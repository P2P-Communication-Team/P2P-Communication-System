#include "storage/replica_placer.hpp"

#include <algorithm>

namespace p2p::storage {

uint64_t ReplicaPlacer::compute_hrw_weight(
    const std::string& file_id,
    uint32_t chunk_index,
    uint32_t peer_id) {
    // 64-bit FNV-1a hash + Murmur3 finalizer mix
    uint64_t hash = 14695981039346656037ULL;
    const uint64_t prime = 1099511628211ULL;

    for (unsigned char c : file_id) {
        hash ^= static_cast<uint64_t>(c);
        hash *= prime;
    }

    for (int i = 0; i < 4; ++i) {
        hash ^= static_cast<uint64_t>((chunk_index >> (i * 8)) & 0xFFu);
        hash *= prime;
    }

    for (int i = 0; i < 4; ++i) {
        hash ^= static_cast<uint64_t>((peer_id >> (i * 8)) & 0xFFu);
        hash *= prime;
    }

    hash ^= hash >> 33;
    hash *= 0xff51afd7ed558ccdULL;
    hash ^= hash >> 33;
    hash *= 0xc4ceb9fe1a85ec53ULL;
    hash ^= hash >> 33;
    return hash;
}

std::vector<PeerCandidate> ReplicaPlacer::select_targets(
    const std::string& file_id,
    uint32_t chunk_index,
    uint32_t local_peer_id,
    const std::vector<PeerCandidate>& active_peers,
    size_t replication_factor) {
    struct ScoredPeer {
        uint64_t weight;
        PeerCandidate peer;
    };

    std::vector<ScoredPeer> remote_candidates;
    std::vector<ScoredPeer> fallback_self;

    for (const auto& p : active_peers) {
        uint64_t w = compute_hrw_weight(file_id, chunk_index, p.peer_id);
        if (p.peer_id == local_peer_id) {
            fallback_self.push_back({w, p});
        } else {
            remote_candidates.push_back({w, p});
        }
    }

    auto cmp = [](const ScoredPeer& a, const ScoredPeer& b) {
        if (a.weight != b.weight) return a.weight > b.weight;
        return a.peer.peer_id < b.peer.peer_id;
    };

    std::sort(remote_candidates.begin(), remote_candidates.end(), cmp);
    std::sort(fallback_self.begin(), fallback_self.end(), cmp);

    std::vector<PeerCandidate> selected;
    for (const auto& sc : remote_candidates) {
        if (selected.size() >= replication_factor) break;
            const auto already_selected = std::find_if(
            selected.begin(), selected.end(), [&](const PeerCandidate& peer) {
                return peer.peer_id == sc.peer.peer_id;
            });
        if (already_selected != selected.end()) continue;
        selected.push_back(sc.peer);
    }

    if (selected.size() < replication_factor && !fallback_self.empty()) {
        selected.push_back(fallback_self.front().peer);
    }

    return selected;
}

} // namespace p2p::storage