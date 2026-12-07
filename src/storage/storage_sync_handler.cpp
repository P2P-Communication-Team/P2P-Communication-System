#include "storage_sync_handler.hpp"
#include <arpa/inet.h> // htons, htonl, ntohs, ntohl

#include <algorithm>
#include <cstring>
#include <limits>
#include <stdexcept>

namespace p2p::storage {

constexpr uint8_t MSG_FILE_ANNOUNCE = 0x30;
constexpr uint8_t MSG_BITFIELD      = 0x31;

StorageSyncHandler::StorageSyncHandler(PeerID local_peer_id, FileCatalog& catalog, RdtSendFn rdt_send)
    : local_peer_id_(local_peer_id), catalog_(catalog), rdt_send_(std::move(rdt_send)) {}

void StorageSyncHandler::on_peer_joined(PeerID new_peer_id) {
    for (const FileMetadata& meta : catalog_.get_all_files()) {
        std::vector<uint8_t> packet;
        packet.reserve(1 + 50 + meta.filename.size());
        packet.push_back(MSG_FILE_ANNOUNCE);
        const auto payload = serialize_file_announce(meta);
        packet.insert(packet.end(), payload.begin(), payload.end());
        rdt_send_(new_peer_id, packet);
    }

    for (const auto& [file_id, bitmask] : catalog_.build_local_bitfield()) {
        std::vector<uint8_t> packet;
        packet.push_back(MSG_BITFIELD);
        const auto payload = serialize_bitfield(file_id, bitmask);
        packet.insert(packet.end(), payload.begin(), payload.end());
        rdt_send_(new_peer_id, packet);
    }
}

void StorageSyncHandler::on_storage_control_packet(
    PeerID sender_id,
    uint8_t msg_type,
    const std::vector<uint8_t>& payload
) {
    try {
        if (msg_type == MSG_FILE_ANNOUNCE) {
            catalog_.upsert_remote_file(deserialize_file_announce(payload), sender_id);
        } else if (msg_type == MSG_BITFIELD) {
            Sha256Hash file_id;
            std::vector<uint8_t> bitmask;
            deserialize_bitfield(payload, file_id, bitmask);
            catalog_.update_peer_bitfield(file_id, sender_id, bitmask);
        }
    } catch (const std::exception&) {
        // Ignore malformed storage-control packets.
    }
}

std::vector<uint8_t> StorageSyncHandler::serialize_file_announce(const FileMetadata& meta) {
    if (meta.filename.size() > std::numeric_limits<uint16_t>::max()) {
        throw std::length_error("filename too long for file announcement");
    }

    std::vector<uint8_t> payload;
    payload.reserve(50 + meta.filename.size());
    payload.insert(payload.end(), meta.file_id.begin(), meta.file_id.end());

    uint64_t file_size = meta.file_size;
    for (int shift = 56; shift >= 0; shift -= 8) {
        payload.push_back(static_cast<uint8_t>((file_size >> shift) & 0xff));
    }

    uint32_t chunk_size = htonl(meta.chunk_size);
    const auto* chunk_bytes = reinterpret_cast<const uint8_t*>(&chunk_size);
    payload.insert(payload.end(), chunk_bytes, chunk_bytes + sizeof(chunk_size));

    uint32_t total_chunks = htonl(meta.total_chunks);
    const auto* chunks_bytes = reinterpret_cast<const uint8_t*>(&total_chunks);
    payload.insert(payload.end(), chunks_bytes, chunks_bytes + sizeof(total_chunks));

    uint16_t name_length = htons(static_cast<uint16_t>(meta.filename.size()));
    const auto* name_bytes = reinterpret_cast<const uint8_t*>(&name_length);
    payload.insert(payload.end(), name_bytes, name_bytes + sizeof(name_length));
    payload.insert(payload.end(), meta.filename.begin(), meta.filename.end());

    return payload;
}

FileMetadata StorageSyncHandler::deserialize_file_announce(const std::vector<uint8_t>& payload) {
    constexpr size_t fixed_size = 32 + 8 + 4 + 4 + 2;
    if (payload.size() < fixed_size) {
        throw std::invalid_argument("truncated file announcement");
    }

    FileMetadata meta;
    std::copy_n(payload.begin(), 32, meta.file_id.begin());

    size_t offset = 32;
    meta.file_size = 0;
    for (size_t i = 0; i < 8; ++i) {
        meta.file_size = (meta.file_size << 8) | payload[offset + i];
    }
    offset += 8;

    uint32_t chunk_size;
    std::memcpy(&chunk_size, payload.data() + offset, sizeof(chunk_size));
    meta.chunk_size = ntohl(chunk_size);
    offset += 4;

    uint32_t total_chunks;
    std::memcpy(&total_chunks, payload.data() + offset, sizeof(total_chunks));
    meta.total_chunks = ntohl(total_chunks);
    offset += 4;

    uint16_t name_length;
    std::memcpy(&name_length, payload.data() + offset, sizeof(name_length));
    name_length = ntohs(name_length);
    offset += 2;

    if (payload.size() != fixed_size + name_length) {
        throw std::invalid_argument("invalid file announcement length");
    }

    meta.filename.assign(payload.begin() + offset, payload.end());
    return meta;
}

std::vector<uint8_t> StorageSyncHandler::serialize_bitfield(
    const Sha256Hash& file_id,
    const std::vector<uint8_t>& bitmask
) {
    if (bitmask.size() > std::numeric_limits<uint16_t>::max()) {
        throw std::length_error("bitfield too long");
    }

    std::vector<uint8_t> payload;
    payload.reserve(34 + bitmask.size());
    payload.insert(payload.end(), file_id.begin(), file_id.end());

    uint16_t bitmask_length = htons(static_cast<uint16_t>(bitmask.size()));
    const auto* length_bytes = reinterpret_cast<const uint8_t*>(&bitmask_length);
    payload.insert(payload.end(), length_bytes, length_bytes + sizeof(bitmask_length));
    payload.insert(payload.end(), bitmask.begin(), bitmask.end());
    return payload;
}

void StorageSyncHandler::deserialize_bitfield(
    const std::vector<uint8_t>& payload,
    Sha256Hash& out_file_id,
    std::vector<uint8_t>& out_bitmask
) {
    if (payload.size() < 34) {
        throw std::invalid_argument("truncated bitfield");
    }

    out_file_id = {};
    std::copy_n(payload.begin(), 32, out_file_id.begin());

    uint16_t bitmask_length;
    std::memcpy(&bitmask_length, payload.data() + 32, sizeof(bitmask_length));
    bitmask_length = ntohs(bitmask_length);

    if (payload.size() != 34 + bitmask_length) {
        throw std::invalid_argument("invalid bitfield length");
    }

    out_bitmask.assign(payload.begin() + 34, payload.end());
}

} // namespace p2p::storage