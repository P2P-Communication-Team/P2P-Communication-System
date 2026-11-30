#include "chunk_location_map.hpp"

namespace p2p::storage {

bool ChunkLocationMap::ChunkKey::operator==(const ChunkKey& other) const {
    return chunk_index == other.chunk_index && file_id == other.file_id;
}

std::size_t ChunkLocationMap::ChunkKeyHasher::operator()(const ChunkKey& key) const noexcept {
    // TODO: Combine hash of key.file_id bytes and key.chunk_index
    return 0;
}

void ChunkLocationMap::register_file(const FileMetadata& meta) {
    std::lock_guard<std::mutex> lock(mutex_);
    // TODO: Initialize entries for 0 .. meta.total_chunks - 1
}

void ChunkLocationMap::remove_file(const Sha256Hash& file_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    // TODO: Erase all chunk mappings for file_id
}

void ChunkLocationMap::add_replica(const Sha256Hash& file_id, uint32_t chunk_index, PeerID peer_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    // TODO: Insert peer_id into map_[{file_id, chunk_index}]
}

void ChunkLocationMap::remove_replica(const Sha256Hash& file_id, uint32_t chunk_index, PeerID peer_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    // TODO: Erase peer_id from map_[{file_id, chunk_index}]
}

void ChunkLocationMap::remove_peer_from_all(PeerID peer_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    // TODO: Remove peer_id across all tracked chunks on peer failure/leave
}

std::set<PeerID> ChunkLocationMap::get_owners(const Sha256Hash& file_id, uint32_t chunk_index) const {
    std::lock_guard<std::mutex> lock(mutex_);
    // TODO: Return set of PeerIDs holding (file_id, chunk_index)
    return {};
}

std::size_t ChunkLocationMap::replica_count(const Sha256Hash& file_id, uint32_t chunk_index) const {
    std::lock_guard<std::mutex> lock(mutex_);
    // TODO: Return owner count for (file_id, chunk_index)
    return 0;
}

bool ChunkLocationMap::is_adequately_replicated(const Sha256Hash& file_id, uint32_t chunk_index) const {
    return replica_count(file_id, chunk_index) >= MIN_REPLICATION_FACTOR;
}

std::vector<uint32_t> ChunkLocationMap::get_under_replicated_chunks(const Sha256Hash& file_id) const {
    std::lock_guard<std::mutex> lock(mutex_);
    // TODO: Return all chunk indices where owner count < MIN_REPLICATION_FACTOR (2)
    return {};
}

} // namespace p2p::storage