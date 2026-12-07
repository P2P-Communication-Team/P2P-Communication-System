#pragma once

#include "file_catalog.hpp"
#include <cstdint>
#include <functional>
#include <vector>

namespace p2p::storage {

// Callback signature into the RDT / Transport layer (StreamID = 0, ACK_REQ = true)
using RdtSendFn = std::function<void(PeerID target_peer, uint8_t msg_type, const std::vector<uint8_t>& payload)>;

class StorageSyncHandler {
public:
    static constexpr uint8_t kFileAnnounceMsgType = 0x30;
    static constexpr uint8_t kBitfieldMsgType = 0x31;

    StorageSyncHandler(PeerID local_peer_id, FileCatalog& catalog, RdtSendFn rdt_send);
    ~StorageSyncHandler() = default;

    StorageSyncHandler(const StorageSyncHandler&) = delete;
    StorageSyncHandler& operator=(const StorageSyncHandler&) = delete;

    // Hook registered with Noman's Peer Discovery JOIN / PEER_LIST event
    void on_peer_joined(PeerID new_peer_id);

    // Dispatcher hook when MsgType 0x30 (FILE_ANNOUNCE) or 0x31 (BITFIELD) arrives from RDT
    void on_storage_control_packet(PeerID sender_id, uint8_t msg_type, const std::vector<uint8_t>& payload);

    // Big-endian binary serialization helpers (htonl / htons)
    static std::vector<uint8_t> serialize_file_announce(const FileMetadata& meta);
    static FileMetadata deserialize_file_announce(const std::vector<uint8_t>& payload);

    static std::vector<uint8_t> serialize_bitfield(const Sha256Hash& file_id, const std::vector<uint8_t>& bitmask);
    static void deserialize_bitfield(
        const std::vector<uint8_t>& payload,
        Sha256Hash& out_file_id,
        std::vector<uint8_t>& out_bitmask
    );

private:
    PeerID local_peer_id_;
    FileCatalog& catalog_;
    RdtSendFn rdt_send_;
};

} // namespace p2p::storage