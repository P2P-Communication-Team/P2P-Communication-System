#include "file_chunker.hpp"
#include <algorithm>
#include <array>
#include <filesystem>
#include <fstream>
#include <limits>
#include "auth.hpp"
#include <sstream>
#include <stdexcept>

namespace p2p::storage {

FileChunker::FileChunker(uint32_t chunk_size) : chunk_size_(chunk_size) {
    if (chunk_size_ == 0) {
        throw std::invalid_argument("Chunk size must be greater than zero");
    }
}

Sha256Hash FileChunker::compute_sha256(const uint8_t* data, std::size_t len) {
    return p2p::sha256(data, len);
}

Sha256Hash FileChunker::compute_file_sha256(const std::filesystem::path& file_path) {
    p2p::Sha256 hash;
    std::ifstream input(file_path, std::ios::binary);
    if (!input) {
        throw std::runtime_error("Unable to open file for hashing: " + file_path.string());
    }

    std::array<char, 64 * 1024> buffer{};
    while (input) {
        input.read(buffer.data(), static_cast<std::streamsize>(buffer.size()));
        const auto count = input.gcount();
        if (count > 0) hash.update(reinterpret_cast<const uint8_t*>(buffer.data()), static_cast<size_t>(count));
    }
    if (!input.eof()) {
        throw std::runtime_error("Failed while reading file for hashing: " + file_path.string());
    }

    return hash.finish();
}

std::string FileChunker::hash_to_hex(const Sha256Hash& hash) {
    static constexpr char hex_digits[] = "0123456789abcdef";
    std::string result;
    result.reserve(hash.size() * 2);
    for (const auto byte : hash) {
        result.push_back(hex_digits[(byte >> 4) & 0x0f]);
        result.push_back(hex_digits[byte & 0x0f]);
    }
    return result;
}

FileMetadata FileChunker::split_file(
    const std::filesystem::path& source_path,
    const std::filesystem::path& chunk_store_dir
) const {
    if (!std::filesystem::exists(source_path) || !std::filesystem::is_regular_file(source_path)) {
        throw std::invalid_argument("Source path must be an existing regular file");
    }
    const auto file_size = std::filesystem::file_size(source_path);
    if (file_size < MIN_SHARED_FILE_SIZE) {
        throw std::invalid_argument("File is smaller than the minimum shareable size");
    }

    const auto chunk_count = file_size / chunk_size_ + (file_size % chunk_size_ != 0);
    if (chunk_count > std::numeric_limits<uint32_t>::max()) {
        throw std::overflow_error("File requires too many chunks");
    }

    FileMetadata meta{};
    meta.file_id = compute_file_sha256(source_path);
    meta.filename = source_path.filename().string();
    meta.file_size = file_size;
    meta.chunk_size = chunk_size_;
    meta.total_chunks = static_cast<uint32_t>(chunk_count);
    meta.chunk_hashes.reserve(meta.total_chunks);
    meta.chunks.reserve(meta.total_chunks);

    std::filesystem::create_directories(chunk_store_dir);
    std::ifstream input(source_path, std::ios::binary);
    if (!input) {
        throw std::runtime_error("Unable to open source file: " + source_path.string());
    }

    uint64_t bytes_remaining = file_size;
    for (uint32_t index = 0; index < meta.total_chunks; ++index) {
        const auto bytes_to_read = static_cast<std::size_t>(std::min<uint64_t>(bytes_remaining, chunk_size_));
        std::vector<uint8_t> chunk(bytes_to_read);
        input.read(reinterpret_cast<char*>(chunk.data()), static_cast<std::streamsize>(bytes_to_read));
        if (input.gcount() != static_cast<std::streamsize>(bytes_to_read)) {
            throw std::runtime_error("Source file changed or could not be read completely");
        }

        const auto chunk_hash = compute_sha256(chunk.data(), chunk.size());
        const auto path = chunk_path(chunk_store_dir, meta.file_id, index);
        std::ofstream output(path, std::ios::binary | std::ios::trunc);
        if (!output || (!chunk.empty() && !output.write(reinterpret_cast<const char*>(chunk.data()),
                                                         static_cast<std::streamsize>(chunk.size())))) {
            throw std::runtime_error("Unable to write chunk: " + path.string());
        }
        output.close();
        if (!output) {
            throw std::runtime_error("Failed to finish writing chunk: " + path.string());
        }

        meta.chunk_hashes.push_back(chunk_hash);
        meta.chunks.push_back(ChunkInfo{index, static_cast<uint32_t>(chunk.size()), chunk_hash});
        bytes_remaining -= bytes_to_read;
    }
    if (bytes_remaining != 0 || input.peek() != std::char_traits<char>::eof()) {
        throw std::runtime_error("Source file changed while it was being split");
    }
    return meta;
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
    const std::filesystem::path& output_path,
    std::string* error
) const {
    const auto fail = [&](const std::string& message) {
        if (error) *error = message;
        return false;
    };
    if (error) error->clear();
    if (meta.total_chunks == 0 || meta.chunk_hashes.size() != meta.total_chunks) {
        return fail("invalid metadata: chunk hash count does not match total chunks");
    }

    try {
        if (!output_path.parent_path().empty()) {
            std::filesystem::create_directories(output_path.parent_path());
        }
        std::ofstream output(output_path, std::ios::binary | std::ios::trunc);
        if (!output) {
            return fail("unable to open output file: " + output_path.string());
        }

        uint64_t bytes_written = 0;
        for (uint32_t index = 0; index < meta.total_chunks; ++index) {
            const auto path = chunk_path(chunk_store_dir, meta.file_id, index);
            std::ifstream input(path, std::ios::binary);
            if (!input) {
                output.close();
                std::filesystem::remove(output_path);
                return fail("missing chunk " + std::to_string(index) + ": " + path.string());
            }

            std::vector<uint8_t> chunk((std::istreambuf_iterator<char>(input)), std::istreambuf_iterator<char>());
            // istreambuf_iterator reads the underlying streambuf directly and does not set eofbit.
            const uint64_t offset = static_cast<uint64_t>(index) * meta.chunk_size;
            const uint64_t remaining = meta.file_size > offset ? meta.file_size - offset : 0;
            const size_t expected_size = static_cast<size_t>(std::min<uint64_t>(remaining, meta.chunk_size));
            if (input.bad() || chunk.size() != expected_size) {
                output.close();
                std::filesystem::remove(output_path);
                return fail("chunk " + std::to_string(index) + " has " + std::to_string(chunk.size()) +
                            " bytes; expected " + std::to_string(expected_size));
            }
            if (!verify_chunk(chunk, meta.chunk_hashes[index])) {
                output.close();
                std::filesystem::remove(output_path);
                return fail("chunk SHA-256 mismatch at index " + std::to_string(index));
            }
            if (!chunk.empty()) {
                output.write(reinterpret_cast<const char*>(chunk.data()), static_cast<std::streamsize>(chunk.size()));
            }
            if (!output) {
                output.close();
                std::filesystem::remove(output_path);
                return fail("write failed for output file: " + output_path.string());
            }
            bytes_written += chunk.size();
        }

        output.close();
        const auto final_hash = compute_file_sha256(output_path);
        if (!output || bytes_written != meta.file_size) {
            std::filesystem::remove(output_path);
            return fail("assembled byte count mismatch: wrote " + std::to_string(bytes_written) +
                        ", expected " + std::to_string(meta.file_size));
        }
        if (final_hash != meta.file_id) {
            std::filesystem::remove(output_path);
            return fail("whole-file SHA-256 mismatch: expected " + hash_to_hex(meta.file_id) +
                        ", actual " + hash_to_hex(final_hash));
        }
        return true;
    } catch (const std::exception& e) {
        std::error_code ignored;
        std::filesystem::remove(output_path, ignored);
        return fail(std::string("reassembly failed: ") + e.what());
    }
}

std::filesystem::path FileChunker::chunk_path(
    const std::filesystem::path& chunk_store_dir,
    const Sha256Hash& file_id,
    uint32_t chunk_index
) const {
    return chunk_store_dir / (hash_to_hex(file_id) + "_chunk_" + std::to_string(chunk_index) + ".bin");
}

} // namespace p2p::storage
