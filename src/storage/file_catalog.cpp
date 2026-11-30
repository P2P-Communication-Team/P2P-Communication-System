#include "file_catalog.hpp"

namespace p2p::storage {

FileCatalog::FileCatalog(PeerID local_peer_id, std::filesystem::path chunk_store_dir)
    : local_peer_id_(local_peer_id), chunk_store_dir_(std::move(chunk_store_dir)) {}

std::size_t FileCatalog::load_startup_files(const std::vector<std::filesystem::path>& file_paths) {
    // TODO:
    // 1. Iterate over file_paths (ensure >= 2 valid files >= MIN_SHARED_FILE_SIZE)
    // 2. Call chunker_.split_file(path, chunk_store_dir_)
    // 3. Store FileMetadata in files_ and register local_peer_id_ for all chunks in location_map_
    return 0;
}

void FileCatalog::upsert_remote_file(const FileMetadata& meta, PeerID owner_peer_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    // TODO: Insert/merge FileMetadata into files_ and register in location_map_
}

void FileCatalog::update_peer_bitfield(
    const Sha256Hash& file_id,
    PeerID peer_id,
    const std::vector<uint8_t>& bitmask
) {
    // TODO: Decode bitmask bits 0..total_chunks-1 and call location_map_.add_replica(file_id, i, peer_id)
}

void FileCatalog::on_peer_disconnected(PeerID peer_id) {
    location_map_.remove_peer_from_all(peer_id);
}

std::vector<FileMetadata> FileCatalog::get_all_files() const {
    std::lock_guard<std::mutex> lock(mutex_);
    // TODO: Return snapshot of all known FileMetadata entries
    return {};
}

std::set<PeerID> FileCatalog::get_chunk_holders(const Sha256Hash& file_id, uint32_t chunk_index) const {
    return location_map_.get_owners(file_id, chunk_index);
}

std::set<PeerID> FileCatalog::get_file_holders(const Sha256Hash& file_id) const {
    // TODO: Union of all PeerIDs holding at least one chunk of file_id
    return {};
}

std::vector<uint8_t> FileCatalog::build_local_bitfield(const Sha256Hash& file_id) const {
    // TODO: Pack ceil(total_chunks / 8) bitmask bytes indicating which chunks local_peer_id_ holds
    return {};
}

} // namespace p2p::storage