#include <atomic>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <system_error>
#include <vector>

namespace p2p::storage {

// Stores each file's chunks in a separate directory. File identifiers are
// hex-encoded so they cannot introduce path separators or traversal segments.
class ChunkManager {
public:
	explicit ChunkManager(std::filesystem::path root) : root_(std::move(root)) {
		std::error_code error;
		std::filesystem::create_directories(root_, error);
		if (error) {
			throw std::filesystem::filesystem_error(
				"Unable to create chunk storage directory", root_, error);
		}
	}

	bool storeChunk(const std::string& fileId, std::uint32_t index,
					const std::vector<std::uint8_t>& data) {
		const auto directory = fileDirectory(fileId);
		const auto destination = chunkPath(fileId, index);
		std::lock_guard<std::mutex> lock(mutex_);

		std::error_code error;
		std::filesystem::create_directories(directory, error);
		if (error) return false;

		const auto temporary = destination.string() + ".tmp." +
							   std::to_string(nextTemporaryId());
		{
			std::ofstream output(temporary, std::ios::binary | std::ios::trunc);
			if (!output) return false;
			if (!data.empty()) {
				output.write(reinterpret_cast<const char*>(data.data()),
							 static_cast<std::streamsize>(data.size()));
			}
			output.flush();
			if (!output) {
				output.close();
				std::filesystem::remove(temporary, error);
				return false;
			}
		}

		std::filesystem::rename(temporary, destination, error);
		if (error) {
			std::filesystem::remove(temporary, error);
			return false;
		}
		return true;
	}

	std::optional<std::vector<std::uint8_t>> loadChunk(
		const std::string& fileId, std::uint32_t index) const {
		std::lock_guard<std::mutex> lock(mutex_);
		std::ifstream input(chunkPath(fileId, index), std::ios::binary);
		if (!input) return std::nullopt;

		input.seekg(0, std::ios::end);
		const auto end = input.tellg();
		if (end < 0) return std::nullopt;
		std::vector<std::uint8_t> data(static_cast<std::size_t>(end));
		input.seekg(0, std::ios::beg);
		if (!data.empty()) {
			input.read(reinterpret_cast<char*>(data.data()),
					   static_cast<std::streamsize>(data.size()));
			if (!input) return std::nullopt;
		}
		return data;
	}

	bool hasChunk(const std::string& fileId, std::uint32_t index) const {
		std::lock_guard<std::mutex> lock(mutex_);
		std::error_code error;
		const bool exists = std::filesystem::is_regular_file(
			chunkPath(fileId, index), error);
		return exists && !error;
	}

	bool deleteChunk(const std::string& fileId, std::uint32_t index) {
		std::lock_guard<std::mutex> lock(mutex_);
		std::error_code error;
		const bool removed = std::filesystem::remove(chunkPath(fileId, index), error);
		return removed && !error;
	}

	std::vector<std::uint32_t> listChunks(const std::string& fileId) const {
		std::vector<std::uint32_t> indices;
		std::lock_guard<std::mutex> lock(mutex_);
		std::error_code error;
		const auto directory = fileDirectory(fileId);
		if (!std::filesystem::is_directory(directory, error) || error) return indices;

		for (std::filesystem::directory_iterator it(directory, error), end;
			 !error && it != end; it.increment(error)) {
			if (!it->is_regular_file(error) || error) {
				error.clear();
				continue;
			}
			const auto name = it->path().filename().string();
			constexpr char prefix[] = "chunk_";
			constexpr char suffix[] = ".bin";
			if (name.size() <= sizeof(prefix) - 1 + sizeof(suffix) - 1 ||
				name.compare(0, sizeof(prefix) - 1, prefix) != 0 ||
				name.compare(name.size() - (sizeof(suffix) - 1),
							 sizeof(suffix) - 1, suffix) != 0) {
				continue;
			}

			const auto number = name.substr(sizeof(prefix) - 1,
				name.size() - (sizeof(prefix) - 1) - (sizeof(suffix) - 1));
			try {
				std::size_t parsed = 0;
				const auto value = std::stoull(number, &parsed);
				if (parsed == number.size() &&
					value <= UINT32_MAX) {
					indices.push_back(static_cast<std::uint32_t>(value));
				}
			} catch (...) {
				// Ignore files that do not contain a valid chunk index.
			}
		}
		return indices;
	}

	bool assembleFile(const std::string& fileId, std::uint32_t chunkCount,
					  const std::filesystem::path& destination) const {
		std::lock_guard<std::mutex> lock(mutex_);
		const auto temporary = destination.string() + ".tmp." +
							   std::to_string(nextTemporaryId());
		std::error_code error;
		if (destination.has_parent_path()) {
			std::filesystem::create_directories(destination.parent_path(), error);
			if (error) return false;
		}

		std::ofstream output(temporary, std::ios::binary | std::ios::trunc);
		if (!output) return false;
		for (std::uint32_t index = 0; index < chunkCount; ++index) {
			std::ifstream input(chunkPath(fileId, index), std::ios::binary);
			if (!input) {
				output.close();
				std::filesystem::remove(temporary, error);
				return false;
			}
			output << input.rdbuf();
			if (!output || input.bad()) {
				output.close();
				std::filesystem::remove(temporary, error);
				return false;
			}
		}
		output.flush();
		if (!output) {
			output.close();
			std::filesystem::remove(temporary, error);
			return false;
		}
		output.close();
		std::filesystem::rename(temporary, destination, error);
		if (error) {
			std::filesystem::remove(temporary, error);
			return false;
		}
		return true;
	}

private:
	static std::uint64_t nextTemporaryId() {
		static std::atomic<std::uint64_t> id{0};
		return id.fetch_add(1, std::memory_order_relaxed);
	}

	static std::string encodeFileId(const std::string& fileId) {
		std::ostringstream encoded;
		encoded << std::hex << std::setfill('0');
		for (const unsigned char byte : fileId) {
			encoded << std::setw(2) << static_cast<unsigned int>(byte);
		}
		return encoded.str();
	}

	std::filesystem::path fileDirectory(const std::string& fileId) const {
		return root_ / encodeFileId(fileId);
	}

	std::filesystem::path chunkPath(const std::string& fileId,
									std::uint32_t index) const {
		return fileDirectory(fileId) / ("chunk_" + std::to_string(index) + ".bin");
	}

	std::filesystem::path root_;
	mutable std::mutex mutex_;
};

} // namespace p2p::storage
