#include "storage/chunk_store.hpp"

#include <cstdio>
#include <filesystem>
#include <fstream>

namespace fs = std::filesystem;

namespace p2p::storage {

ChunkStore::ChunkStore(uint32_t peer_id, size_t max_cache_bytes)
    : peer_id_(peer_id),
      max_cache_bytes_(max_cache_bytes),
      current_bytes_(0),
      base_dir_("node_data/peer_" + std::to_string(peer_id) + "/chunks") {
    ensure_storage_dir();
}

void ChunkStore::ensure_storage_dir() const {
    std::error_code ec;
    fs::create_directories(base_dir_, ec);
}

std::string ChunkStore::make_chunk_path(const std::string& file_id, uint32_t chunk_index) const {
    return base_dir_ + "/" + file_id + "_" + std::to_string(chunk_index) + ".chk";
}

bool ChunkStore::put_chunk(
    const std::string& file_id,
    uint32_t chunk_index,
    const std::vector<uint8_t>& data,
    std::vector<ChunkKey>* evicted_keys) {
    if (data.size() > max_cache_bytes_) {
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex_);
    ChunkKey key{file_id, chunk_index};

    auto existing = index_.find(key);
    if (existing != index_.end()) {
        lru_list_.splice(lru_list_.begin(), lru_list_, existing->second);
        return true;
    }

    while (current_bytes_ + data.size() > max_cache_bytes_ && !lru_list_.empty()) {
        const CacheEntry& victim = lru_list_.back();
        std::error_code ec;
        fs::remove(victim.file_path, ec);
        current_bytes_ -= victim.size_bytes;
        if (evicted_keys != nullptr) {
            evicted_keys->push_back(victim.key);
        }
        index_.erase(victim.key);
        lru_list_.pop_back();
    }

    ensure_storage_dir();
    std::string path = make_chunk_path(file_id, chunk_index);
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    if (!out.is_open()) {
        return false;
    }
    out.write(reinterpret_cast<const char*>(data.data()), static_cast<std::streamsize>(data.size()));
    if (!out.good()) {
        return false;
    }
    out.close();

    lru_list_.push_front(CacheEntry{key, data.size(), path});
    index_[key] = lru_list_.begin();
    current_bytes_ += data.size();
    return true;
}

bool ChunkStore::get_chunk(
    const std::string& file_id,
    uint32_t chunk_index,
    std::vector<uint8_t>& out_data) {
    std::lock_guard<std::mutex> lock(mutex_);
    ChunkKey key{file_id, chunk_index};

    auto it = index_.find(key);
    if (it == index_.end()) {
        return false;
    }

    std::ifstream in(it->second->file_path, std::ios::binary);
    if (!in.is_open()) {
        return false;
    }

    out_data.resize(it->second->size_bytes);
    in.read(reinterpret_cast<char*>(out_data.data()), static_cast<std::streamsize>(out_data.size()));
    if (!in.good() && !in.eof()) {
        return false;
    }

    lru_list_.splice(lru_list_.begin(), lru_list_, it->second);
    return true;
}

bool ChunkStore::has_chunk(const std::string& file_id, uint32_t chunk_index) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return index_.find(ChunkKey{file_id, chunk_index}) != index_.end();
}

size_t ChunkStore::used_bytes() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return current_bytes_;
}

size_t ChunkStore::chunk_count() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return index_.size();
}

} // namespace p2p::storage