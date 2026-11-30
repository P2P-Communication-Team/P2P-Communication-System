#include "storage_sync_handler.hpp"
#include <arpa/inet.h> // htons, htonl, ntohs, ntohl

namespace p2p::storage {

constexpr uint8_t MSG_FILE_ANNOUNCE = 0x30;
constexpr uint8_t MSG_BITFIELD      = 0x31;

StorageSyncHandler::StorageSyncHandler(PeerID local_peer_id, FileCatalog& catalog, RdtSendFn rdt_send)
    : local_peer_id_(local_peer_id), catalog_(catalog), rdt_send_(std::move(rdt_send)) {}

void StorageSyncHandler::on_peer_joined(PeerID new_peer_id) {
    // TODO:
    // 1. Fetch all local/known files from catalog_.get_all_files()
    // 2. For each file, serialize FILE_ANNOUNCE (0x30) and send to new_peer_id via rdt_send_
    // 3. Build local bitfield via catalog_.build_local_bitfield() and send BITFIELD (0x31) via rdt_send_
}

void StorageSyncHandler::on_storage_control_packet(
    PeerID sender_id,
    uint8_t msg_type,
    const std::vector<uint8_t>& payload
) {
    // TODO:
    // - If msg_type == MSG_FILE_ANNOUNCE (0x30):
    //     deserialize metadata -> catalog_.upsert_remote_file(meta, sender_id)
    // - If msg_type == MSG_BITFIELD (0x31):
    //     deserialize bitmask -> catalog_.update_peer_bitfield(file_id, sender_id, bitmask)
}

std::vector<uint8_t> StorageSyncHandler::serialize_file_announce(const FileMetadata& meta) {
    // TODO: Pack [FileID (32B) | FileSize (8B) | ChunkSize (4B) | TotalChunks (4B) | NameLen (2B) | Filename]
    return {};
}

FileMetadata StorageSyncHandler::deserialize_file_announce(const std::vector<uint8_t>& payload) {
    // TODO: Unpack network-byte-order fields back into FileMetadata
    return {};
}

std::vector<uint8_t> StorageSyncHandler::serialize_bitfield(
    const Sha256Hash& file_id,
    const std::vector<uint8_t>& bitmask
) {
    // TODO: Pack [FileID (32B) | BitfieldLen (2B) | BitmaskBytes]
    return {};
}

void StorageSyncHandler::deserialize_bitfield(
    const std::vector<uint8_t>& payload,
    Sha256Hash& out_file_id,
    std::vector<uint8_t>& out_bitmask
) {
    // TODO: Unpack FileID and BitmaskBytes
}

} // namespace p2p::storage