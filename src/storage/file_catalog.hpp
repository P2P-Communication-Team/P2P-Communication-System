#pragma once

#include "chunk_location_map.hpp"
#include "file_chunker.hpp"
#include "file_metadata.hpp"
#include <filesystem>
#include <mutex>
#include <unordered_map>
#include <vector>

namespace p2p::storage {

class FileCatalog {
public:
    FileCatalog(PeerID local_peer_id, std::filesystem::path chunk_store_dir);

    // Startup requirement: loads >= 2 local files (>= 2 MB), chunks them, and registers self as owner
    std::size_t load_startup_files(const std::vector<std::filesystem::path>& file_paths);

    void upsert_remote_file(const FileMetadata& meta, PeerID owner_peer_id);
    void update_peer_bitfield(const Sha256Hash& file_id, PeerID peer_id, const std::vector<uint8_t>& bitmask);
    void on_peer_disconnected(PeerID peer_id);

    std::vector<FileMetadata> get_all_files() const;
    std::set<PeerID> get_chunk_holders(const Sha256Hash& file_id, uint32_t chunk_index) const;
    std::set<PeerID> get_file_holders(const Sha256Hash& file_id) const;
    std::vector<uint8_t> build_local_bitfield(const Sha256Hash& file_id) const;

private:
    PeerID local_peer_id_;
    std::filesystem::path chunk_store_dir_;
    FileChunker chunker_;

    mutable std::mutex mutex_;
    std::unordered_map<std::string, FileMetadata> files_; // key: hex(file_id)
    ChunkLocationMap location_map_;
};

} // namespace p2p::storage