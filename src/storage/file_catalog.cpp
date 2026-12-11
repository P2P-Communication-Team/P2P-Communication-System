#include "file_catalog.hpp"

namespace p2p::storage {

FileCatalog::FileCatalog(PeerID local_peer_id, std::filesystem::path chunk_store_dir)
    : local_peer_id_(local_peer_id), chunk_store_dir_(std::move(chunk_store_dir)) {}

std::size_t FileCatalog::load_startup_files(const std::vector<std::filesystem::path>& file_paths) {
    std::vector<std::filesystem::path> valid_paths;
    for (const auto& path : file_paths) {
        std::error_code ec;
        if (!std::filesystem::is_regular_file(path, ec) || ec) {
            continue;
        }
        const auto size = std::filesystem::file_size(path, ec);
        if (!ec && size >= MIN_SHARED_FILE_SIZE) {
            valid_paths.push_back(path);
        }
    }

    if (valid_paths.size() < 2) {
        return 0;
    }

    std::vector<FileMetadata> loaded_files;
    for (const auto& path : valid_paths) {
        try {
            loaded_files.push_back(chunker_.split_file(path, chunk_store_dir_));
        } catch (const std::exception&) {
            // A file that cannot be split is not available for sharing.
        }
    }

    if (loaded_files.size() < 2) {
        return 0;
    }

    std::lock_guard<std::mutex> lock(mutex_);
    for (const auto& meta : loaded_files) {
        files_[FileChunker::hash_to_hex(meta.file_id)] = meta;
        location_map_.register_file(meta);
        for (uint32_t i = 0; i < meta.total_chunks; ++i) {
            location_map_.add_replica(meta.file_id, i, local_peer_id_);
        }
    }
    return loaded_files.size();
}

FileMetadata FileCatalog::share_file(const std::filesystem::path& file_path) {
    FileMetadata meta = chunker_.split_file(file_path, chunk_store_dir_);
    std::lock_guard<std::mutex> lock(mutex_);
    const auto key = FileChunker::hash_to_hex(meta.file_id);
    files_[key] = meta;
    location_map_.register_file(meta);
    for (uint32_t i = 0; i < meta.total_chunks; ++i) location_map_.add_replica(meta.file_id, i, local_peer_id_);
    return meta;
}

void FileCatalog::upsert_remote_file(const FileMetadata& meta, PeerID owner_peer_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    files_[FileChunker::hash_to_hex(meta.file_id)] = meta;
    location_map_.register_file(meta);
    for (uint32_t i = 0; i < meta.total_chunks; ++i) {
        location_map_.add_replica(meta.file_id, i, owner_peer_id);
    }
}

void FileCatalog::upsert_metadata(const FileMetadata& meta) {
    std::lock_guard<std::mutex> lock(mutex_);
    files_[FileChunker::hash_to_hex(meta.file_id)] = meta;
    location_map_.register_file(meta);
}

void FileCatalog::remove_local_chunk(const Sha256Hash& file_id, uint32_t chunk_index) {
    location_map_.remove_replica(file_id, chunk_index, local_peer_id_);
}

void FileCatalog::set_peer_chunk(const Sha256Hash& file_id, uint32_t chunk_index, PeerID peer_id, bool present) {
    if (present) location_map_.add_replica(file_id, chunk_index, peer_id);
    else location_map_.remove_replica(file_id, chunk_index, peer_id);
}

void FileCatalog::update_peer_bitfield(
    const Sha256Hash& file_id,
    PeerID peer_id,
    const std::vector<uint8_t>& bitmask
) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = files_.find(FileChunker::hash_to_hex(file_id));
    if (it == files_.end()) {
        return;
    }

    for (uint32_t i = 0; i < it->second.total_chunks; ++i) {
        const std::size_t byte_index = i / 8;
        if (byte_index < bitmask.size() && (bitmask[byte_index] & (1u << (i % 8))) != 0) {
            location_map_.add_replica(file_id, i, peer_id);
        }
    }
}

void FileCatalog::on_peer_disconnected(PeerID peer_id) {
    location_map_.remove_peer_from_all(peer_id);
}

std::vector<FileMetadata> FileCatalog::get_all_files() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<FileMetadata> result;
    result.reserve(files_.size());
    for (const auto& [file_id, meta] : files_) {
        (void)file_id;
        result.push_back(meta);
    }
    return result;
}

std::set<PeerID> FileCatalog::get_chunk_holders(const Sha256Hash& file_id, uint32_t chunk_index) const {
    return location_map_.get_owners(file_id, chunk_index);
}

std::set<PeerID> FileCatalog::get_file_holders(const Sha256Hash& file_id) const {
    uint32_t total_chunks = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto it = files_.find(FileChunker::hash_to_hex(file_id));
        if (it == files_.end()) {
            return {};
        }
        total_chunks = it->second.total_chunks;
    }

    std::set<PeerID> holders;
    for (uint32_t i = 0; i < total_chunks; ++i) {
        const auto owners = location_map_.get_owners(file_id, i);
        holders.insert(owners.begin(), owners.end());
    }
    return holders;
}

std::vector<uint8_t> FileCatalog::build_local_bitfield(const Sha256Hash& file_id) const {
    uint32_t total_chunks = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto it = files_.find(FileChunker::hash_to_hex(file_id));
        if (it == files_.end()) {
            return {};
        }
        total_chunks = it->second.total_chunks;
    }

    std::vector<uint8_t> bitfield((total_chunks + 7) / 8, 0);
    for (uint32_t i = 0; i < total_chunks; ++i) {
        const auto owners = location_map_.get_owners(file_id, i);
        if (owners.find(local_peer_id_) != owners.end()) {
            bitfield[i / 8] |= static_cast<uint8_t>(1u << (i % 8));
        }
    }
    return bitfield;
}

} // namespace p2p::storage
