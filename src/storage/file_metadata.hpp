#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace p2p::storage {

constexpr std::size_t SHA256_DIGEST_LEN = 32;
constexpr std::size_t DEFAULT_CHUNK_SIZE = 65536; // 64 KB
constexpr std::size_t MIN_SHARED_FILE_SIZE = 2 * 1024 * 1024; // 2 MB

using Sha256Hash = std::array<uint8_t, SHA256_DIGEST_LEN>;
using PeerID = uint32_t;

struct ChunkInfo {
    uint32_t index = 0;
    uint32_t size = 0;
    Sha256Hash sha256{};
};

struct FileMetadata {
    Sha256Hash file_id{};
    std::string filename;
    uint64_t file_size = 0;
    uint32_t chunk_size = DEFAULT_CHUNK_SIZE;
    uint32_t total_chunks = 0;
    std::vector<ChunkInfo> chunks;

    bool is_valid() const;
};

} // namespace p2p::storage