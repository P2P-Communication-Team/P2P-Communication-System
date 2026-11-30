#include "file_chunker.hpp"
#include <fstream>
#include <openssl/evp.h>
#include <stdexcept>

namespace p2p::storage {

FileChunker::FileChunker(uint32_t chunk_size) : chunk_size_(chunk_size) {}

Sha256Hash FileChunker::compute_sha256(const uint8_t* data, std::size_t len) {
    Sha256Hash digest{};
    // TODO: Compute SHA-256 via EVP_DigestInit_ex / EVP_DigestUpdate / EVP_DigestFinal_ex
    return digest;
}

Sha256Hash FileChunker::compute_file_sha256(const std::filesystem::path& file_path) {
    Sha256Hash digest{};
    // TODO: Stream file in 64 KB buffer and compute whole-file SHA-256
    return digest;
}

std::string FileChunker::hash_to_hex(const Sha256Hash& hash) {
    // TODO: Format 32-byte digest into 64-char lowercase hex string
    return {};
}

FileMetadata FileChunker::split_file(
    const std::filesystem::path& source_path,
    const std::filesystem::path& chunk_store_dir
) const {
    // TODO:
    // 1. Validate source_path exists and size >= MIN_SHARED_FILE_SIZE (2 MB)
    // 2. Compute whole-file SHA-256 for meta.file_id
    // 3. Read chunk_size_ blocks (+ final remainder block), compute per-chunk SHA-256
    // 4. Write each chunk to chunk_path(...) and populate FileMetadata
    return {};
}

bool FileChunker::verify_chunk(
    const std::vector<uint8_t>& chunk_data,
    const Sha256Hash& expected_hash
) {
    return compute_sha256(chunk_data.data(), chunk_data.size()) == expected_hash;
}

bool FileChunker::reassemble_file(
    const FileMetadata& meta,
    const std::filesystem::path& chunk_store_dir,
    const std::filesystem::path& output_path
) const {
    // TODO:
    // 1. Read chunks 0 .. meta.total_chunks - 1 from chunk_store_dir
    // 2. Call verify_chunk() on each; abort immediately if any hash fails
    // 3. Write verified bytes sequentially to output_path
    // 4. Verify compute_file_sha256(output_path) == meta.file_id
    return false;
}

std::filesystem::path FileChunker::chunk_path(
    const std::filesystem::path& chunk_store_dir,
    const Sha256Hash& file_id,
    uint32_t chunk_index
) const {
    return chunk_store_dir / (hash_to_hex(file_id) + "_chunk_" + std::to_string(chunk_index) + ".bin");
}

} // namespace p2p::storage