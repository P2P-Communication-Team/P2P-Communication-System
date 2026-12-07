#include "protocol.h"
#include "crypto.h"
#include <arpa/inet.h>
#include <cstring>

namespace protocol {

namespace {

inline void putU16(uint8_t* dst, uint16_t v) {
    uint16_t net = htons(v);
    std::memcpy(dst, &net, 2);
}

inline void putU32(uint8_t* dst, uint32_t v) {
    uint32_t net = htonl(v);
    std::memcpy(dst, &net, 4);
}

inline uint16_t getU16(const uint8_t* src) {
    uint16_t net = 0;
    std::memcpy(&net, src, 2);
    return ntohs(net);
}

inline uint32_t getU32(const uint8_t* src) {
    uint32_t net = 0;
    std::memcpy(&net, src, 4);
    return ntohl(net);
}

void encodeHeaderBytes(const ProtocolHeader& hdr, uint8_t out[PROTOCOL_HEADER_SIZE], bool zero_checksum) {
    putU16(out + 0, hdr.magic);
    out[2] = hdr.version;
    out[3] = hdr.type;
    out[4] = hdr.flags;
    out[5] = hdr.reserved;
    putU16(out + 6, hdr.stream_id);
    putU32(out + 8, hdr.seq);
    putU32(out + 12, hdr.ack);
    putU16(out + 16, hdr.window);
    putU16(out + 18, hdr.payload_len);
    putU32(out + 20, hdr.sender_id);
    putU32(out + 24, zero_checksum ? 0u : hdr.checksum);
}

} // namespace

bool isValidMessageType(uint8_t type) {
    return type >= MSG_DISCOVER && type <= MSG_PEER_DOWN;
}

const char* messageTypeName(uint8_t type) {
    switch (type) {
        case MSG_DISCOVER: return "DISCOVER";
        case MSG_DISCOVER_REPLY: return "DISCOVER_REPLY";
        case MSG_JOIN: return "JOIN";
        case MSG_JOIN_ACK: return "JOIN_ACK";
        case MSG_LEAVE: return "LEAVE";
        case MSG_HEARTBEAT: return "HEARTBEAT";
        case MSG_CHAT: return "CHAT";
        case MSG_ACK: return "ACK";
        case MSG_FILE_LIST: return "FILE_LIST";
        case MSG_CHUNK_REQUEST: return "CHUNK_REQUEST";
        case MSG_CHUNK_DATA: return "CHUNK_DATA";
        case MSG_CHUNK_STORE: return "CHUNK_STORE";
        case MSG_CHUNK_STORE_ACK: return "CHUNK_STORE_ACK";
        case MSG_CHUNK_MISSING: return "CHUNK_MISSING";
        case MSG_PEER_DOWN: return "PEER_DOWN";
        default: return "UNKNOWN";
    }
}

uint32_t computePacketCRC32(const ProtocolHeader& hdr, const std::vector<uint8_t>& payload) {
    uint8_t hdr_bytes[PROTOCOL_HEADER_SIZE];
    ProtocolHeader copy = hdr;
    copy.payload_len = static_cast<uint16_t>(payload.size());
    encodeHeaderBytes(copy, hdr_bytes, true);
    uint32_t c = crypto::crc32(hdr_bytes, PROTOCOL_HEADER_SIZE, 0);
    if (!payload.empty()) {
        c = crypto::crc32(payload.data(), payload.size(), c);
    }
    return c;
}

bool serializePacket(ProtocolHeader hdr,
                     const std::vector<uint8_t>& payload,
                     std::vector<uint8_t>& out_wire) {
    if (payload.size() > MAX_PAYLOAD_SIZE) {
        return false;
    }
    if (!isValidMessageType(hdr.type)) {
        return false;
    }
    hdr.magic = PROTOCOL_MAGIC;
    hdr.version = PROTOCOL_VERSION;
    hdr.payload_len = static_cast<uint16_t>(payload.size());
    hdr.checksum = computePacketCRC32(hdr, payload);

    out_wire.resize(PROTOCOL_HEADER_SIZE + payload.size());
    encodeHeaderBytes(hdr, out_wire.data(), false);
    if (!payload.empty()) {
        std::memcpy(out_wire.data() + PROTOCOL_HEADER_SIZE, payload.data(), payload.size());
    }
    return true;
}

bool deserializePacket(const uint8_t* data,
                       size_t len,
                       ProtocolHeader& out_hdr,
                       std::vector<uint8_t>& out_payload) {
    if (!data || len < PROTOCOL_HEADER_SIZE) {
        return false;
    }
    out_hdr.magic = getU16(data + 0);
    out_hdr.version = data[2];
    out_hdr.type = data[3];
    out_hdr.flags = data[4];
    out_hdr.reserved = data[5];
    out_hdr.stream_id = getU16(data + 6);
    out_hdr.seq = getU32(data + 8);
    out_hdr.ack = getU32(data + 12);
    out_hdr.window = getU16(data + 16);
    out_hdr.payload_len = getU16(data + 18);
    out_hdr.sender_id = getU32(data + 20);
    out_hdr.checksum = getU32(data + 24);

    if (out_hdr.magic != PROTOCOL_MAGIC || out_hdr.version != PROTOCOL_VERSION) {
        return false;
    }
    if (!isValidMessageType(out_hdr.type)) {
        return false;
    }
    if (out_hdr.payload_len > MAX_PAYLOAD_SIZE) {
        return false;
    }
    if (len != static_cast<size_t>(PROTOCOL_HEADER_SIZE) + out_hdr.payload_len) {
        return false;
    }

    out_payload.assign(data + PROTOCOL_HEADER_SIZE, data + len);
    uint32_t expected_crc = computePacketCRC32(out_hdr, out_payload);
    if (expected_crc != out_hdr.checksum) {
        return false;
    }
    return true;
}

void ByteWriter::writeU8(uint8_t v) {
    buf_.push_back(v);
}

void ByteWriter::writeU16(uint16_t v) {
    uint8_t b[2];
    putU16(b, v);
    buf_.insert(buf_.end(), b, b + 2);
}

void ByteWriter::writeU32(uint32_t v) {
    uint8_t b[4];
    putU32(b, v);
    buf_.insert(buf_.end(), b, b + 4);
}

void ByteWriter::writeU64(uint64_t v) {
    writeU32(static_cast<uint32_t>((v >> 32) & 0xFFFFFFFFu));
    writeU32(static_cast<uint32_t>(v & 0xFFFFFFFFu));
}

void ByteWriter::writeBytes(const uint8_t* data, size_t len) {
    if (data && len > 0) {
        buf_.insert(buf_.end(), data, data + len);
    }
}

void ByteWriter::writeString16(const std::string& s) {
    uint16_t len = static_cast<uint16_t>(s.size() > 65535 ? 65535 : s.size());
    writeU16(len);
    writeBytes(reinterpret_cast<const uint8_t*>(s.data()), len);
}

bool ByteReader::readU8(uint8_t& v) {
    if (remaining() < 1) return false;
    v = data_[pos_++];
    return true;
}

bool ByteReader::readU16(uint16_t& v) {
    if (remaining() < 2) return false;
    v = getU16(data_ + pos_);
    pos_ += 2;
    return true;
}

bool ByteReader::readU32(uint32_t& v) {
    if (remaining() < 4) return false;
    v = getU32(data_ + pos_);
    pos_ += 4;
    return true;
}

bool ByteReader::readU64(uint64_t& v) {
    uint32_t hi = 0, lo = 0;
    if (!readU32(hi) || !readU32(lo)) return false;
    v = (static_cast<uint64_t>(hi) << 32) | static_cast<uint64_t>(lo);
    return true;
}

bool ByteReader::readBytes(uint8_t* dst, size_t n) {
    if (remaining() < n) return false;
    if (n > 0) {
        std::memcpy(dst, data_ + pos_, n);
        pos_ += n;
    }
    return true;
}

bool ByteReader::readVec(std::vector<uint8_t>& dst, size_t n) {
    if (remaining() < n) return false;
    dst.assign(data_ + pos_, data_ + pos_ + n);
    pos_ += n;
    return true;
}

bool ByteReader::readString16(std::string& s) {
    uint16_t len = 0;
    if (!readU16(len)) return false;
    if (remaining() < len) return false;
    s.assign(reinterpret_cast<const char*>(data_ + pos_), len);
    pos_ += len;
    return true;
}

} // namespace protocol
