// chat_sprint1_baseline.cpp
// Jira Story: Initial Touch: Wire CHAT Packet Framing, Per-Sender Sequence IDs & Deduplication Buffer
// Compile: g++ -std=c++17 -O2 -Wall -Wextra -pthread chat_sprint1_baseline.cpp -o test_chat_s1

#include <cassert>
#include <cstdint>
#include <cstring>
#include <functional>
#include <iostream>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>

namespace p2p::chat_s1 {

constexpr uint8_t PROTOCOL_VERSION = 2;
constexpr uint8_t MSG_TYPE_CHAT    = 7;
constexpr uint16_t STREAM_CHAT     = 1;
constexpr uint8_t FLAG_RELIABLE    = 0x20;
constexpr uint8_t FLAG_FIN         = 0x08;
constexpr uint8_t FLAG_PRIV        = 0x04;

struct ChatPacketFrame {
    uint16_t sender_id = 0;
    uint32_t chat_seq  = 0;
    uint8_t  flags     = FLAG_RELIABLE | FLAG_FIN;
    std::string text;

    // Serialize into wire bytes: [16B common header] + [2B sender_id | 4B chat_seq | UTF-8 text]
    std::vector<uint8_t> serialize() const {
        uint16_t payload_len = static_cast<uint16_t>(6 + text.size());
        std::vector<uint8_t> buf(16 + payload_len, 0);

        buf[0] = static_cast<uint8_t>((PROTOCOL_VERSION << 6) | (flags & 0x3F));
        buf[1] = MSG_TYPE_CHAT;
        buf[2] = static_cast<uint8_t>((STREAM_CHAT >> 8) & 0xFF);
        buf[3] = static_cast<uint8_t>(STREAM_CHAT & 0xFF);
        buf[4] = static_cast<uint8_t>((payload_len >> 8) & 0xFF);
        buf[5] = static_cast<uint8_t>(payload_len & 0xFF);

        // Transport sequence number (big-endian)
        buf[8]  = static_cast<uint8_t>((chat_seq >> 24) & 0xFF);
        buf[9]  = static_cast<uint8_t>((chat_seq >> 16) & 0xFF);
        buf[10] = static_cast<uint8_t>((chat_seq >> 8) & 0xFF);
        buf[11] = static_cast<uint8_t>(chat_seq & 0xFF);

        // Chat framing payload: sender_id (2B) + chat_seq (4B) + UTF-8 text
        buf[16] = static_cast<uint8_t>((sender_id >> 8) & 0xFF);
        buf[17] = static_cast<uint8_t>(sender_id & 0xFF);
        buf[18] = static_cast<uint8_t>((chat_seq >> 24) & 0xFF);
        buf[19] = static_cast<uint8_t>((chat_seq >> 16) & 0xFF);
        buf[20] = static_cast<uint8_t>((chat_seq >> 8) & 0xFF);
        buf[21] = static_cast<uint8_t>(chat_seq & 0xFF);

        std::memcpy(buf.data() + 22, text.data(), text.size());
        return buf;
    }

    static bool deserialize(const std::vector<uint8_t>& buf, ChatPacketFrame& out) {
        if (buf.size() < 22) return false;
        uint8_t ver = (buf[0] >> 6) & 0x03;
        if (ver != PROTOCOL_VERSION || buf[1] != MSG_TYPE_CHAT) return false;

        uint16_t payload_len = (static_cast<uint16_t>(buf[4]) << 8) | buf[5];
        if (buf.size() != static_cast<size_t>(16 + payload_len) || payload_len < 6) return false;

        out.flags     = buf[0] & 0x3F;
        out.sender_id = (static_cast<uint16_t>(buf[16]) << 8) | buf[17];
        out.chat_seq  = (static_cast<uint32_t>(buf[18]) << 24) |
                        (static_cast<uint32_t>(buf[19]) << 16) |
                        (static_cast<uint32_t>(buf[20]) << 8)  |
                        static_cast<uint32_t>(buf[21]);
        out.text.assign(reinterpret_cast<const char*>(buf.data() + 22), payload_len - 6);
        return true;
    }
};

// Receiver-side per-sender hold-back & deduplication buffer for FIFO delivery
class SenderHoldBackBuffer {
public:
    explicit SenderHoldBackBuffer(uint32_t initial_expected_seq = 1)
        : next_expected_seq_(initial_expected_seq) {}

    // Returns zero or more contiguous in-order messages ready for display
    std::vector<ChatPacketFrame> insertAndRelease(const ChatPacketFrame& frame) {
        std::vector<ChatPacketFrame> ready;

        // 1. Discard duplicates (already delivered or already buffered)
        if (frame.chat_seq < next_expected_seq_ || holdback_.count(frame.chat_seq) > 0) {
            ++duplicates_discarded_;
            return ready;
        }

        // 2. Buffer out-of-order message
        holdback_[frame.chat_seq] = frame;

        // 3. Release contiguous in-order prefix
        while (true) {
            auto it = holdback_.find(next_expected_seq_);
            if (it == holdback_.end()) break;
            ready.push_back(std::move(it->second));
            holdback_.erase(it);
            ++next_expected_seq_;
        }
        return ready;
    }

    uint32_t nextExpectedSeq() const { return next_expected_seq_; }
    size_t bufferedCount() const { return holdback_.size(); }
    uint64_t duplicatesDiscarded() const { return duplicates_discarded_; }

private:
    uint32_t next_expected_seq_ = 1;
    std::map<uint32_t, ChatPacketFrame> holdback_;
    uint64_t duplicates_discarded_ = 0;
};

class Sprint1ChatEngine {
public:
    using RdtTransmitFn = std::function<void(uint16_t target_peer_id, const std::vector<uint8_t>& wire_bytes)>;
    using DisplayFn     = std::function<void(uint16_t sender_id, uint32_t seq, const std::string& text)>;

    Sprint1ChatEngine(uint16_t local_id, RdtTransmitFn tx_fn, DisplayFn display_fn)
        : local_id_(local_id), tx_fn_(std::move(tx_fn)), display_fn_(std::move(display_fn)) {}

    // Wire CLI chat input -> framed CHAT packets sent over RDT with monotonic per-sender seq
    uint32_t sendGroupChat(const std::string& text, const std::vector<uint16_t>& active_peers) {
        std::lock_guard<std::mutex> lock(mu_);
        uint32_t seq = ++local_seq_counter_;

        ChatPacketFrame frame;
        frame.sender_id = local_id_;
        frame.chat_seq  = seq;
        frame.flags     = FLAG_RELIABLE | FLAG_FIN;
        frame.text      = text;

        std::vector<uint8_t> wire = frame.serialize();
        for (uint16_t peer_id : active_peers) {
            if (peer_id == local_id_) continue;
            if (tx_fn_) tx_fn_(peer_id, wire);
        }
        return seq;
    }

    // Receive framed CHAT packet from RDT -> deduplicate & hold-back until FIFO order holds
    void onReceiveWirePacket(const std::vector<uint8_t>& wire_bytes) {
        ChatPacketFrame frame;
        if (!ChatPacketFrame::deserialize(wire_bytes, frame)) return;

        std::vector<ChatPacketFrame> deliverables;
        {
            std::lock_guard<std::mutex> lock(mu_);
            auto& buf = sender_buffers_[frame.sender_id];
            deliverables = buf.insertAndRelease(frame);
        }

        for (const auto& msg : deliverables) {
            if (display_fn_) {
                display_fn_(msg.sender_id, msg.chat_seq, msg.text);
            }
        }
    }

    uint64_t totalDuplicatesDiscarded(uint16_t sender_id) const {
        std::lock_guard<std::mutex> lock(mu_);
        auto it = sender_buffers_.find(sender_id);
        return (it == sender_buffers_.end()) ? 0 : it->second.duplicatesDiscarded();
    }

private:
    uint16_t local_id_;
    RdtTransmitFn tx_fn_;
    DisplayFn display_fn_;

    mutable std::mutex mu_;
    uint32_t local_seq_counter_ = 0;
    std::unordered_map<uint16_t, SenderHoldBackBuffer> sender_buffers_;
};

} // namespace p2p::chat_s1

int main() {
    using namespace p2p::chat_s1;

    std::vector<std::pair<uint16_t, std::vector<uint8_t>>> network_wire;
    std::vector<std::string> displayed_log;

    Sprint1ChatEngine nodeA(
        101,
        [&](uint16_t target, const std::vector<uint8_t>& bytes) {
            network_wire.push_back({target, bytes});
        },
        nullptr
    );

    Sprint1ChatEngine nodeB(
        102,
        nullptr,
        [&](uint16_t sender, uint32_t seq, const std::string& text) {
            displayed_log.push_back("[" + std::to_string(sender) + " #" + std::to_string(seq) + "] " + text);
        }
    );

    // Node A sends 3 group messages to active peers {102, 103}
    nodeA.sendGroupChat("Hello group (1)", {102, 103});
    nodeA.sendGroupChat("Second message (2)", {102, 103});
    nodeA.sendGroupChat("Third message (3)", {102, 103});

    // Extract packets addressed to Node B (102)
    std::vector<std::vector<uint8_t>> toB;
    for (const auto& item : network_wire) {
        if (item.first == 102) toB.push_back(item.second);
    }
    assert(toB.size() == 3);

    // Simulate out-of-order + duplicate arrival at Node B: #3, #2, duplicate #2, then #1
    nodeB.onReceiveWirePacket(toB[2]); // seq 3 -> buffered
    assert(displayed_log.empty());

    nodeB.onReceiveWirePacket(toB[1]); // seq 2 -> buffered
    assert(displayed_log.empty());

    nodeB.onReceiveWirePacket(toB[1]); // duplicate seq 2 -> discarded
    assert(nodeB.totalDuplicatesDiscarded(101) == 1);

    nodeB.onReceiveWirePacket(toB[0]); // seq 1 -> flushes #1, #2, #3 in FIFO order!
    assert(displayed_log.size() == 3);
    assert(displayed_log[0] == "[101 #1] Hello group (1)");
    assert(displayed_log[1] == "[101 #2] Second message (2)");
    assert(displayed_log[2] == "[101 #3] Third message (3)");

    std::cout << "[PASS] Sprint 1 CHAT framing, monotonic seq IDs, deduplication & FIFO hold-back verified.\n";
    return 0;
}
