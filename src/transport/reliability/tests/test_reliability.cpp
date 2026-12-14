// test_reliability.cpp -- unit tests + simulated-network tests for the reliability module.
//
// No real sockets are used. SimNet is a fake network with a simulated clock (1 ms steps) that can
// drop, duplicate, delay, reorder and corrupt datagrams, drop ACKs, crash and restart a node.
// All engine calls get the SIMULATED time, so tests are fast and fully deterministic.
//
// Build & run:   make test
//
// Packet naming used in the comments:  "data k" = the k-th reliable packet of a stream (seq k, since
// sequence numbers start at 1), "ACK(a, bits)" = DATA_ACK with ack_num = a and the SACK bitmap bits.
#include "reliability_engine.hpp"

#include <cerrno>
#include <cmath>
#include <cstdio>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <vector>

using namespace p2p;

// ============================================================================ tiny test framework
static int g_checks = 0;
static int g_failures = 0;

#define CHECK(cond) do { g_checks++; if (!(cond)) { g_failures++; \
    std::printf("      CHECK FAILED (line %d): %s\n", __LINE__, #cond); } } while (0)
#define CHECK_EQ(a, b) do { g_checks++; long long va_ = static_cast<long long>(a); long long vb_ = static_cast<long long>(b); \
    if (va_ != vb_) { g_failures++; std::printf("      CHECK FAILED (line %d): %s == %s  (%lld vs %lld)\n", \
    __LINE__, #a, #b, va_, vb_); } } while (0)
#define CHECK_NEAR(a, b, eps) do { g_checks++; double va_ = (a), vb_ = (b); \
    if (!(std::fabs(va_ - vb_) <= (eps))) { g_failures++; std::printf("      CHECK FAILED (line %d): %s ~= %s  (%f vs %f)\n", \
    __LINE__, #a, #b, va_, vb_); } } while (0)

struct TestCase { const char* name; void (*fn)(); };
static std::vector<TestCase>& registry() { static std::vector<TestCase> r; return r; }
struct Registrar { Registrar(const char* n, void (*f)()) { registry().push_back(TestCase{n, f}); } };
#define TEST(name) static void name(); static Registrar registrar_##name(#name, name); static void name()

// ============================================================================ simulated time & network
static const TimePoint T0 = Clock::now();
static TimePoint at(int ms) { return T0 + std::chrono::milliseconds(ms); }

struct Meta {                       // what we remember about every datagram put on the wire
    int time_ms = 0;
    int from = 0, to = 0;
    uint8_t type = 0, flags = 0;
    uint16_t stream = 0;
    uint32_t seq = 0, ack = 0, sack = 0;
    bool dropped = false;
    bool local_failed = false;      // the SendCallback reported a failure (datagram never entered the network)
    bool isRetx() const { return (flags & F_RETX) != 0; }
    bool isAck() const { return type == DATA_ACK; }
    bool isData() const { return type != DATA_ACK && (flags & F_RELIABLE) != 0; }
};

static Meta peek(const std::vector<uint8_t>& d) {
    Meta m;
    if (d.size() < HEADER_SIZE) return m;
    ByteReader r(d);
    uint8_t first = r.u8();
    m.flags = static_cast<uint8_t>(first & FLAG_MASK);
    m.type = r.u8();
    m.stream = r.u16();
    r.u16(); r.u16();
    m.seq = r.u32();
    m.ack = r.u32();
    if (m.type == DATA_ACK && d.size() == HEADER_SIZE + 4) {
        m.sack = (static_cast<uint32_t>(d[16]) << 24) | (static_cast<uint32_t>(d[17]) << 16) |
                 (static_cast<uint32_t>(d[18]) << 8) | d[19];
    }
    return m;
}

struct Fate {                       // what the fake network does to one datagram
    bool drop = false;
    bool duplicate = false;
    bool corrupt = false;
    int extra_delay_ms = 0;
};

struct Received {
    int from;
    uint16_t stream;
    uint8_t type;
    std::vector<uint8_t> payload;
    bool reliable;
    uint32_t seq;
};

// The original 39 tests were written for "protocol v1 behaviour": every stream starts at seq 1 and every packet is
// ACKed immediately. They run in this explicit legacy mode so that their exact ACK/seq expectations stay valid.
// The session binding (derived initial sequence) and the delayed-ACK policy have their own tests below.
static EngineConfig legacyConfig() {
    EngineConfig c;
    c.fixed_initial_sequence_for_testing = 1;
    c.ack_every_n_packets = 1;
    return c;
}

struct SimNode {
    PeerIdentity id;
    std::unique_ptr<ReliabilityEngine> engine;
    std::vector<Received> got;
    std::vector<std::pair<ErrorCode, uint16_t>> errors;
    bool crashed = false;
    bool hasError(ErrorCode code) const {
        for (const auto& e : errors) if (e.first == code) return true;
        return false;
    }
};

class SimNet {
public:
    explicit SimNet(int count, const EngineConfig& config = legacyConfig()) : config_(config) {
        for (int i = 0; i < count; i++) {
            incarnations_.push_back(1000u + static_cast<uint32_t>(i));      // every node has its own incarnation
            nodes.emplace_back(new SimNode);
            nodes[i]->id = idOf(i);
            makeEngine(i);
        }
        for (int i = 0; i < count; i++)
            for (int j = 0; j < count; j++)
                if (i != j) nodes[i]->engine->registerPeer(idOf(j), incarnations_[j]);
    }
    uint32_t incarnationOf(int i) const { return incarnations_[i]; }

    static PeerIdentity idOf(int i) {
        PeerIdentity p; p.ip = 0x7F000001u; p.port = static_cast<uint16_t>(9000 + i); return p;
    }
    static int indexOf(const PeerIdentity& p) { return static_cast<int>(p.port) - 9000; }

    ReliabilityEngine& eng(int i) { return *nodes[i]->engine; }

    SendResult chat(int from, int to, const std::string& text, uint16_t stream = STREAM_CHAT) {
        return nodes[from]->engine->sendReliable(idOf(to), stream, CHAT_MSG, encodeText(text), 0, at(now_ms));
    }
    void chatMany(int from, int to, int count, uint16_t stream = STREAM_CHAT) {
        for (int i = 0; i < count; i++) chat(from, to, "msg-" + std::to_string(i), stream);
    }

    // advance the simulated clock in 1 ms steps
    void run(int ms) {
        for (int step = 0; step < ms; step++) {
            now_ms++;
            while (!events_.empty() && events_.begin()->first <= now_ms) {
                Event ev = std::move(events_.begin()->second);
                events_.erase(events_.begin());
                if (nodes[ev.to]->crashed) continue;
                nodes[ev.to]->engine->processIncomingDatagram(idOf(ev.from), ev.bytes.data(), ev.bytes.size(), at(now_ms));
            }
            for (auto& n : nodes) if (!n->crashed) n->engine->handleTimeouts(at(now_ms));
        }
    }

    // a node loses all memory and starts again with a brand-new engine (process restart)
    // The new process gets a NEW incarnation; it knows the others' current incarnations (learned via JOIN_ACK).
    // The other nodes are NOT told here: the test calls registerPeer(new incarnation) itself, like membership would.
    void restartNode(int i) {
        nodes[i]->got.clear();
        nodes[i]->errors.clear();
        nodes[i]->crashed = false;
        incarnations_[i] += 100;
        makeEngine(i);
        for (size_t j = 0; j < nodes.size(); j++)
            if (static_cast<int>(j) != i) nodes[i]->engine->registerPeer(idOf(static_cast<int>(j)), incarnations_[j]);
    }

    std::vector<std::string> chatFrom(int node, int from, uint16_t stream = STREAM_CHAT) const {
        std::vector<std::string> out;
        for (const Received& r : nodes[node]->got)
            if (r.reliable && r.from == from && r.stream == stream && r.type == CHAT_MSG) out.push_back(decodeText(r.payload));
        return out;
    }
    static std::vector<std::string> numbered(int count) {
        std::vector<std::string> v;
        for (int i = 0; i < count; i++) v.push_back("msg-" + std::to_string(i));
        return v;
    }
    // index in `log` of the first / n-th datagram matching pred, or -1
    int findWire(const std::function<bool(const Meta&)>& pred, int nth = 0) const {
        for (size_t i = 0; i < log.size(); i++) if (pred(log[i]) && nth-- == 0) return static_cast<int>(i);
        return -1;
    }
    // raw bytes of log entry `index`; empty (instead of undefined behaviour) if index is -1 / out of range
    std::vector<uint8_t> rawAt(int index) const {
        if (index < 0 || index >= static_cast<int>(captured.size())) return std::vector<uint8_t>();
        return captured[index];
    }
    // hand raw bytes to a node as if they came from `from` (replay / forgery)
    DecodeStatus inject(int to, int from, const std::vector<uint8_t>& bytes) {
        return nodes[to]->engine->processIncomingDatagram(idOf(from), bytes.data(), bytes.size(), at(now_ms));
    }
    int countWire(const std::function<bool(const Meta&)>& pred) const {
        int n = 0;
        for (const Meta& m : log) if (pred(m)) n++;
        return n;
    }
    std::set<uint32_t> retxSeqs() const {
        std::set<uint32_t> s;
        for (const Meta& m : log) if (m.isData() && m.isRetx()) s.insert(m.seq);
        return s;
    }

    int now_ms = 0;
    int delay_ms = 5;                        // one-way latency  => RTT = 10 ms
    std::function<Fate(const Meta&)> filter; // set by tests to inject faults
    std::function<SendStatus(const Meta&)> local_send_status;   // simulate sendto() failing locally
    std::vector<Meta> log;                   // every datagram ever sent
    std::vector<std::vector<uint8_t>> captured;   // raw bytes, same index as log
    std::vector<std::unique_ptr<SimNode>> nodes;

private:
    struct Event { int from; int to; std::vector<uint8_t> bytes; };

    void makeEngine(int i) {
        SimNode* n = nodes[i].get();
        EngineConfig node_config = config_;
        node_config.local_incarnation = incarnations_[i];
        n->engine.reset(new ReliabilityEngine(
            node_config,
            [this, i](const PeerIdentity& peer, const std::vector<uint8_t>& d) { return onSend(i, indexOf(peer), d); },
            [n](const PeerIdentity& from, const Packet& p, bool reliable) {
                n->got.push_back(Received{indexOf(from), p.header.stream_id, p.header.msg_type, p.payload, reliable, p.header.seq});
            },
            [n](const PeerIdentity&, uint16_t stream, ErrorCode code, const std::string&) {
                n->errors.emplace_back(code, stream);
            }));
    }

    SendStatus onSend(int from, int to, const std::vector<uint8_t>& datagram) {
        Meta m = peek(datagram);
        m.time_ms = now_ms; m.from = from; m.to = to;
        // local socket outcome first: a failed sendto() means the datagram never reaches the network
        SendStatus status = local_send_status ? local_send_status(m) : SendStatus::OK;
        if (status != SendStatus::OK) {
            m.local_failed = true;
            log.push_back(m); captured.push_back(datagram);
            return status;
        }
        Fate fate = filter ? filter(m) : Fate();
        m.dropped = fate.drop;
        log.push_back(m);
        captured.push_back(datagram);                 // raw bytes of every datagram, so tests can replay/tamper
        if (fate.drop || to < 0 || to >= static_cast<int>(nodes.size())) return SendStatus::OK;
        std::vector<uint8_t> bytes = datagram;
        if (fate.corrupt && !bytes.empty()) bytes.back() ^= 0x5A;           // flip bits of the last byte
        int when = now_ms + delay_ms + fate.extra_delay_ms;
        events_.insert({when, Event{from, to, bytes}});
        if (fate.duplicate) events_.insert({when + 1, Event{from, to, bytes}});
        return SendStatus::OK;
    }

    EngineConfig config_;
    std::vector<uint32_t> incarnations_;
    std::multimap<int, Event> events_;
};

// An engine on its own (no network) for checking validation and statistics.
struct Standalone {
    std::function<SendStatus()> status_hook;       // optional: what the fake sendto() reports
    std::vector<std::vector<uint8_t>> sent;
    std::vector<Received> delivered;
    std::vector<ErrorCode> errors;
    std::unique_ptr<ReliabilityEngine> engine;
    explicit Standalone(const EngineConfig& cfg = legacyConfig()) {
        engine.reset(new ReliabilityEngine(
            cfg,
            [this](const PeerIdentity&, const std::vector<uint8_t>& d) {
                sent.push_back(d);
                return status_hook ? status_hook() : SendStatus::OK;
            },
            [this](const PeerIdentity& from, const Packet& p, bool reliable) {
                delivered.push_back(Received{SimNet::indexOf(from), p.header.stream_id, p.header.msg_type, p.payload, reliable, p.header.seq});
            },
            [this](const PeerIdentity&, uint16_t, ErrorCode c, const std::string&) { errors.push_back(c); }));
    }
};

// metadata of the i-th datagram a Standalone engine sent (default-constructed if there is none: a failed CHECK, not a crash)
static Meta peekSent(const Standalone& s, size_t i) { return i < s.sent.size() ? peek(s.sent[i]) : Meta(); }

static std::vector<uint8_t> bytesOf(const std::string& s) { return std::vector<uint8_t>(s.begin(), s.end()); }

// Build a datagram by hand (so tests can create INVALID packets that encodePacket would refuse).
static std::vector<uint8_t> rawDatagram(uint8_t version, uint8_t flags, uint8_t type, uint16_t stream, uint32_t seq,
                                        uint32_t ack, const std::vector<uint8_t>& payload, int declared_len = -1,
                                        bool fix_crc = true) {
    ByteWriter w;
    w.u8(static_cast<uint8_t>((version << 6) | (flags & FLAG_MASK)));
    w.u8(type);
    w.u16(stream);
    w.u16(declared_len >= 0 ? static_cast<uint16_t>(declared_len) : static_cast<uint16_t>(payload.size()));
    w.u16(0);
    w.u32(seq);
    w.u32(ack);
    w.bytes(payload.data(), payload.size());
    if (fix_crc) {
        uint16_t crc = crc16::computeForDatagram(w.buffer.data(), w.buffer.size());
        w.buffer[6] = static_cast<uint8_t>(crc >> 8);
        w.buffer[7] = static_cast<uint8_t>(crc & 0xFF);
    }
    return w.buffer;
}

static std::vector<uint8_t> makeAck(uint16_t stream, uint32_t ack, uint32_t sack) {
    std::vector<uint8_t> d;
    encodePacket(DATA_ACK, 0, stream, 0, ack, SackBitmap(sack).encode(), d);
    return d;
}

static DecodeStatus feed(Standalone& s, const PeerIdentity& from, const std::vector<uint8_t>& d, int ms = 0) {
    return s.engine->processIncomingDatagram(from, d.data(), d.size(), at(ms));
}

// ============================================================================ UNIT TESTS: crc16
TEST(unit_crc16_known_vector_and_empty) {
    // Initial: nothing. Action: CRC of "123456789". Expected: 0x29B1 (CRC-16/CCITT-FALSE check value).
    const std::string s = "123456789";
    CHECK_EQ(crc16::compute(reinterpret_cast<const uint8_t*>(s.data()), s.size()), 0x29B1);
    CHECK_EQ(crc16::compute(nullptr, 0), 0xFFFF);                       // empty input -> initial value
    // incremental == one-shot
    uint16_t part = crc16::update(crc16::INITIAL_VALUE, reinterpret_cast<const uint8_t*>(s.data()), 4);
    part = crc16::update(part, reinterpret_cast<const uint8_t*>(s.data()) + 4, 5);
    CHECK_EQ(part, 0x29B1);
}

TEST(unit_crc16_datagram_ignores_crc_field) {
    // The CRC is computed with the two CRC bytes treated as zero, whatever they currently hold.
    std::vector<uint8_t> d;
    CHECK(encodePacket(CHAT_MSG, F_RELIABLE, 1, 7, 0, bytesOf("hello"), d));
    uint16_t before = crc16::computeForDatagram(d.data(), d.size());
    d[6] = 0xAB; d[7] = 0xCD;
    CHECK_EQ(crc16::computeForDatagram(d.data(), d.size()), before);
    d[6] = static_cast<uint8_t>(before >> 8); d[7] = static_cast<uint8_t>(before & 0xFF);
    CHECK(crc16::verifyDatagram(d.data(), d.size(), before));
    d[10] ^= 0x01;                                                       // flip one bit anywhere
    CHECK(!crc16::verifyDatagram(d.data(), d.size(), before));
}

// ============================================================================ UNIT TESTS: protocol
TEST(unit_protocol_header_layout_and_roundtrip) {
    // Initial: none. Action: encode CHAT_MSG with version 1, flags RELIABLE|PRIV, stream 0x1234, seq 5.
    std::vector<uint8_t> d;
    CHECK(encodePacket(CHAT_MSG, F_RELIABLE | F_PRIV, 0x1234, 5, 0, bytesOf("hi"), d));
    CHECK_EQ(d.size(), 18);
    CHECK_EQ(d[0], (PROTOCOL_VERSION << 6) | 0x24);                  // version in the top 2 bits, flags in the low 6 bits
    CHECK_EQ(d[1], CHAT_MSG);
    CHECK_EQ(d[2], 0x12); CHECK_EQ(d[3], 0x34);       // stream_id big-endian
    CHECK_EQ(d[4], 0); CHECK_EQ(d[5], 2);             // payload_len = 2
    CHECK_EQ(d[8], 0); CHECK_EQ(d[11], 5);            // seq big-endian
    Packet p;
    CHECK(decodePacket(d, p) == DecodeStatus::OK);
    CHECK_EQ(p.header.version, PROTOCOL_VERSION);
    CHECK_EQ(p.header.flags, F_RELIABLE | F_PRIV);
    CHECK_EQ(p.header.stream_id, 0x1234);
    CHECK_EQ(p.header.seq, 5);
    CHECK(decodeText(p.payload) == "hi");
}

TEST(unit_protocol_encode_limits) {
    std::vector<uint8_t> d;
    CHECK(!encodePacket(CHAT_MSG, 0x40, 1, 0, 0, bytesOf("x"), d));                       // flags wider than 6 bits
    CHECK(!encodePacket(CHAT_MSG, F_RELIABLE, 1, 0, 0, std::vector<uint8_t>(MAX_PAYLOAD_SIZE + 1), d));
    CHECK(!encodePacket(CHAT_MSG, F_RELIABLE, 1, 0, 0, nullptr, 5, d));                   // null input with length
    CHECK(encodePacket(CHUNK_DATA, F_RELIABLE, 16, 1, 0, std::vector<uint8_t>(MAX_PAYLOAD_SIZE, 7), d));
    CHECK_EQ(d.size(), HEADER_SIZE + MAX_PAYLOAD_SIZE);                                    // 1424 without tag
    Packet p;
    CHECK(decodePacket(d, p) == DecodeStatus::OK);
}

TEST(unit_payload_codecs_roundtrip) {
    MemberInfo m; m.peer_id = 7; m.udp_port = 9001; m.status = JOIN_STATUS_ID_TAKEN; m.incarnation = 0xDEADBEEF;
    std::vector<uint8_t> mb = encode(m);
    CHECK_EQ(mb.size(), MEMBER_INFO_SIZE);
    MemberInfo m2; CHECK(decode(mb, m2));
    CHECK_EQ(m2.peer_id, 7); CHECK_EQ(m2.udp_port, 9001); CHECK_EQ(m2.status, 1); CHECK_EQ(m2.incarnation, 0xDEADBEEFu);
    mb.pop_back(); CHECK(!decode(mb, m2));                                 // 8 bytes: malformed

    std::vector<PeerEntry> peers(3);
    for (int i = 0; i < 3; i++) { peers[i].peer_id = static_cast<uint16_t>(i + 1); peers[i].ipv4 = 0xC0A80100u + i; peers[i].port = static_cast<uint16_t>(9000 + i); }
    std::vector<uint8_t> pb = encode(peers);
    CHECK_EQ(pb.size(), 2 + 8 * 3);                                         // 2 + 8N (not 2 + 6N)
    std::vector<PeerEntry> peers2; CHECK(decode(pb, peers2));
    CHECK_EQ(peers2.size(), 3); CHECK_EQ(peers2[2].ipv4, 0xC0A80102u);
    pb[1] = 4; CHECK(!decode(pb, peers2));                                  // count says 4, only 3 present

    FileManifest f; f.file_id = 9; f.file_size = 2u * 1024 * 1024 + 5; f.chunk_size = 1024; f.name = "a.bin"; f.sha256[0] = 0xAA; f.sha256[31] = 0xBB;
    FileManifest f2; CHECK(decode(encode(f), f2));
    CHECK(f2.name == "a.bin"); CHECK_EQ(f2.file_size, f.file_size); CHECK_EQ(f2.sha256[31], 0xBB);
    CHECK_EQ(f2.chunkCount(), 2049); CHECK_EQ(f2.chunkLength(2048), 5); CHECK_EQ(f2.chunkLength(0), 1024); CHECK_EQ(f2.chunkLength(2049), 0);

    ChunkData cd; cd.file_id = 1; cd.chunk_index = 2; cd.data = {1, 2, 3};
    ChunkData cd2; CHECK(decode(encode(cd), cd2)); CHECK_EQ(cd2.data.size(), 3);
    cd.data.clear(); CHECK(!decode(encode(cd), cd2));                       // empty chunk bytes are invalid
    ChunkRef cr; cr.file_id = 3; cr.chunk_index = 4; ChunkRef cr2; CHECK(decode(encode(cr), cr2)); CHECK_EQ(cr2.chunk_index, 4);
    ChunkHave h; h.file_id = 1; h.set(0); h.set(9);
    ChunkHave h2; CHECK(decode(encode(h), h2)); CHECK(h2.get(0)); CHECK(!h2.get(1)); CHECK(h2.get(9));
    ChunkNak nk; nk.file_id = 5; nk.chunk_index = 6; nk.reason = NAK_BUSY;
    ChunkNak nk2; CHECK(decode(encode(nk), nk2)); CHECK_EQ(nk2.reason, NAK_BUSY);
}

// ============================================================================ UNIT TESTS: SACK bitmap
TEST(unit_sack_bit_patterns) {
    SackBitmap zero;                                  // all bits zero
    CHECK_EQ(zero.countSet(), 0); CHECK(zero.isValid());
    SackBitmap ones(0xFFFFFFFFu);                     // all bits one: bit 0 is reserved -> invalid on the wire
    CHECK_EQ(ones.countSet(), 32); CHECK(!ones.isValid());
    SackBitmap b0(1u);                                // only bit 0
    CHECK(b0.testBit(0)); CHECK(!b0.testBit(1)); CHECK(!b0.isValid());
    SackBitmap b31(0x80000000u);                      // only bit 31
    CHECK(b31.testBit(31)); CHECK(!b31.testBit(30)); CHECK(b31.isValid());
    SackBitmap odd(0xAAAAAAAAu);                      // alternating, bits 1,3,5..31
    CHECK_EQ(odd.countSet(), 16); CHECK(odd.isValid());
    SackBitmap even(0x55555555u);
    CHECK(!even.isValid());
    SackBitmap s;
    CHECK(!s.setBit(32)); CHECK(!s.testBit(32)); CHECK(!s.clearBit(99)); CHECK_EQ(s.raw(), 0);   // out of range: rejected
    CHECK(s.setBit(31)); CHECK(s.testBit(31)); CHECK(s.clearBit(31)); CHECK_EQ(s.raw(), 0);
}

TEST(unit_sack_mapping_window_is_exactly_32) {
    // ack = 10: bit 0 <-> 11 ... bit 31 <-> 42.  ack+33 and ack itself are NOT representable.
    unsigned bit = 99;
    CHECK(SackBitmap::seqToBit(10, 11, bit)); CHECK_EQ(bit, 0);
    CHECK(SackBitmap::seqToBit(10, 42, bit)); CHECK_EQ(bit, 31);
    CHECK(!SackBitmap::seqToBit(10, 43, bit));          // 33rd position: outside the window
    CHECK(!SackBitmap::seqToBit(10, 10, bit));          // the ack itself: already received
    CHECK(!SackBitmap::seqToBit(10, 9, bit));           // older
    CHECK_EQ(SackBitmap::bitToSeq(10, 0), 11); CHECK_EQ(SackBitmap::bitToSeq(10, 31), 42);
    SackBitmap s;
    CHECK(s.setSeq(10, 13)); CHECK(s.testBit(2)); CHECK(s.testSeq(10, 13)); CHECK(!s.testSeq(10, 14));
    CHECK(!s.setSeq(10, 43));
}

TEST(unit_sack_advance_and_wraparound) {
    SackBitmap a(0x6u);  a.advance(1); CHECK_EQ(a.raw(), 0x3);          // base moved by one
    SackBitmap b(0xF0u); b.advance(3); CHECK_EQ(b.raw(), 0x1E);         // base moved by several
    SackBitmap c(0x80000000u); c.advance(31); CHECK_EQ(c.raw(), 1);
    SackBitmap d(0xFFFFFFFFu); d.advance(32); CHECK_EQ(d.raw(), 0);     // shift by 32: no undefined behaviour
    SackBitmap e(0xFFFFFFFFu); e.advance(1000); CHECK_EQ(e.raw(), 0);
    SackBitmap f(0xFFFFFFFFu); f.advance(0); CHECK_EQ(f.raw(), 0xFFFFFFFFu);

    // wrap-around: ack = 0xFFFFFFFE  =>  bit0 = 0xFFFFFFFF, bit1 = 0, bit2 = 1, bit31 = 0x1E
    unsigned bit = 99;
    CHECK(SackBitmap::seqToBit(0xFFFFFFFEu, 0xFFFFFFFFu, bit)); CHECK_EQ(bit, 0);
    CHECK(SackBitmap::seqToBit(0xFFFFFFFEu, 0u, bit)); CHECK_EQ(bit, 1);
    CHECK(SackBitmap::seqToBit(0xFFFFFFFEu, 1u, bit)); CHECK_EQ(bit, 2);
    CHECK(SackBitmap::seqToBit(0xFFFFFFFEu, 0x1Eu, bit)); CHECK_EQ(bit, 31);
    CHECK(!SackBitmap::seqToBit(0xFFFFFFFEu, 0x1Fu, bit));
    CHECK(seqLess(0xFFFFFFFFu, 0u)); CHECK(!seqLess(0u, 0xFFFFFFFFu)); CHECK_EQ(seqDiff(2, 0xFFFFFFFEu), 4);
}

TEST(unit_sack_wire_encoding) {
    SackBitmap s(0x80000001u);
    std::vector<uint8_t> w = s.encode();
    CHECK_EQ(w.size(), 4); CHECK_EQ(w[0], 0x80); CHECK_EQ(w[1], 0); CHECK_EQ(w[2], 0); CHECK_EQ(w[3], 1);   // big-endian
    SackBitmap r; CHECK(SackBitmap::decode(w, r)); CHECK(r == s);
    CHECK(!SackBitmap::decode(w.data(), 3, r)); CHECK(!SackBitmap::decode(w.data(), 5, r)); CHECK(!SackBitmap::decode(nullptr, 4, r));
}

// ============================================================================ UNIT TESTS: ring buffers
TEST(unit_send_ring_never_overwrites_and_checks_full_seq) {
    SendRing ring;
    CHECK(ring.put(5, CHAT_MSG, 0, bytesOf("a"), at(0)));
    CHECK(!ring.isFree(5)); CHECK(!ring.isFree(5 + 32));           // same slot index
    CHECK(!ring.put(5 + 32, CHAT_MSG, 0, bytesOf("b"), at(0)));    // occupied: must NOT overwrite
    CHECK(ring.find(5) != nullptr);
    CHECK(ring.find(5 + 32) == nullptr);                           // same index, different sequence number
    CHECK(!ring.release(5 + 32));
    CHECK(ring.release(5)); CHECK(ring.find(5) == nullptr); CHECK(ring.isFree(5 + 32));
    CHECK(ring.put(5 + 32, CHAT_MSG, 0, bytesOf("b"), at(0)));     // reuse after release
    CHECK(ring.find(5) == nullptr); CHECK(ring.find(37) != nullptr);

    SendRing full;                                                  // 32 consecutive numbers across the wrap
    for (uint32_t i = 0; i < 32; i++) CHECK(full.put(0xFFFFFFF0u + i, CHAT_MSG, 0, bytesOf("x"), at(0)));
    CHECK_EQ(full.usedCount(), 32);
    CHECK(!full.put(0xFFFFFFF0u + 32, CHAT_MSG, 0, bytesOf("x"), at(0)));   // 33rd packet: no room
    full.clear(); CHECK_EQ(full.usedCount(), 0);
}

TEST(unit_recv_ring_duplicates_and_aliasing) {
    RecvRing ring;
    Packet p; p.header.seq = 9; p.payload = {1};
    CHECK(ring.store(9, p)); CHECK(!ring.store(9, p));              // duplicate rejected
    CHECK(ring.has(9)); CHECK(!ring.has(9 + 32)); CHECK(!ring.has(8));
    Packet out; CHECK(!ring.take(9 + 32, out));                     // aliasing seq must not match
    CHECK(ring.take(9, out)); CHECK_EQ(out.payload.size(), 1); CHECK(!ring.has(9)); CHECK_EQ(ring.count(), 0);
}

// ============================================================================ UNIT TESTS: RTT estimator
TEST(unit_rtt_first_sample_and_jacobson_karels) {
    RttEstimator r;
    CHECK(!r.hasSample()); CHECK_NEAR(r.rtoMs(), 200, 1e-9);        // initial RTO
    CHECK(r.addSample(100));                                        // first: SRTT=100 RTTVAR=50 RTO=100+200
    CHECK_NEAR(r.srttMs(), 100, 1e-9); CHECK_NEAR(r.rttvarMs(), 50, 1e-9); CHECK_NEAR(r.rtoMs(), 300, 1e-9);
    CHECK(r.addSample(100));                                        // RTTVAR=37.5, SRTT=100, RTO=250
    CHECK_NEAR(r.rttvarMs(), 37.5, 1e-9); CHECK_NEAR(r.rtoMs(), 250, 1e-9);
    double before = r.rtoMs();
    CHECK(r.addSample(500));                                        // sudden delay: RTO must jump up
    CHECK(r.rtoMs() > before);
}

TEST(unit_rtt_clamps_backoff_and_invalid_samples) {
    RttEstimator r;
    CHECK(r.addSample(1.0)); CHECK_NEAR(r.rtoMs(), 50, 1e-9);       // very small RTT: minimum RTO
    RttEstimator big;
    CHECK(big.addSample(59000)); CHECK_NEAR(big.rtoMs(), 2000, 1e-9);   // very large RTT: maximum RTO
    CHECK(!r.addSample(-1)); CHECK(!r.addSample(std::numeric_limits<double>::quiet_NaN()));
    CHECK(!r.addSample(std::numeric_limits<double>::infinity())); CHECK(!r.addSample(60001));
    CHECK_NEAR(r.srttMs(), 1.0, 1e-9);                              // invalid samples changed nothing

    RttEstimator b;
    CHECK(b.addSample(100));                                        // RTO 300
    CHECK_NEAR(b.rtoWithBackoffMs(0), 300, 1e-9); CHECK_NEAR(b.rtoWithBackoffMs(1), 600, 1e-9);
    CHECK_NEAR(b.rtoWithBackoffMs(2), 1200, 1e-9); CHECK_NEAR(b.rtoWithBackoffMs(3), 2000, 1e-9);   // clamped
    CHECK_NEAR(b.rtoWithBackoffMs(100000), 2000, 1e-9);             // no overflow, no endless loop
    b.reset(); CHECK(!b.hasSample()); CHECK_NEAR(b.rtoMs(), 200, 1e-9);   // session restart resets the timer state
}

// ============================================================================ ENGINE TESTS (simulated network)

TEST(t01_normal_delivery) {
    // Initial: A and B registered, empty. Sent: 10 chat messages A->B at t=0, no faults.
    // Expected: ACK(k) for each, no retransmission, B delivers msg-0..9 once, in order. A has nothing pending.
    SimNet net(2);
    net.chatMany(0, 1, 10);
    net.run(100);
    CHECK(net.chatFrom(1, 0) == SimNet::numbered(10));
    CHECK_EQ(net.countWire([](const Meta& m) { return m.isRetx(); }), 0);
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), STREAM_CHAT), 0);
    PeerStatistics a; CHECK(net.eng(0).getPeerStatistics(SimNet::idOf(1), a));
    CHECK_EQ(a.packets_sent, 10); CHECK_EQ(a.retransmissions, 0); CHECK_EQ(a.acks_received, 10);
    CHECK_EQ(net.countWire([](const Meta& m) { return m.isAck() && m.ack == 10 && m.sack == 0; }), 1);
}

TEST(t02_one_lost_data_packet) {
    // Initial: empty. Sent: data 1..6 at t=0. Dropped: first transmission of data 3.
    // Expected ACKs: ACK(1),ACK(2), then ACK(2, bit1) ACK(2, bits1-2) ACK(2, bits1-3) for data 4,5,6 (SACK).
    // Expected: only data 3 retransmitted once; B delivers 1..6 in order exactly once.
    SimNet net(2);
    net.filter = [](const Meta& m) { Fate f; f.drop = m.isData() && !m.isRetx() && m.seq == 3; return f; };
    net.chatMany(0, 1, 6);
    net.run(300);
    CHECK(net.chatFrom(1, 0) == SimNet::numbered(6));
    CHECK(net.retxSeqs() == std::set<uint32_t>({3}));
    CHECK_EQ(net.countWire([](const Meta& m) { return m.isData() && m.isRetx(); }), 1);
    CHECK_EQ(net.countWire([](const Meta& m) { return m.isAck() && m.ack == 2 && m.sack == 0x2; }), 1);   // data 4 -> bit 1
    CHECK_EQ(net.countWire([](const Meta& m) { return m.isAck() && m.ack == 2 && m.sack == 0xE; }), 1);   // data 4,5,6
    CHECK_EQ(net.countWire([](const Meta& m) { return m.isAck() && m.ack == 6 && m.sack == 0; }), 1);
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), STREAM_CHAT), 0);
}

TEST(t03_multiple_lost_packets) {
    // Sent: data 1..10. Dropped (first tx): 2, 5, 6. Expected: exactly 2,5,6 retransmitted; all delivered in order.
    SimNet net(2);
    net.filter = [](const Meta& m) { Fate f; f.drop = m.isData() && !m.isRetx() && (m.seq == 2 || m.seq == 5 || m.seq == 6); return f; };
    net.chatMany(0, 1, 10);
    net.run(500);
    CHECK(net.chatFrom(1, 0) == SimNet::numbered(10));
    CHECK(net.retxSeqs() == std::set<uint32_t>({2, 5, 6}));
}

TEST(t04_out_of_order_delivery) {
    // Sent: data 1..5. Network delays data 1 by 30 ms so 2,3,4,5 arrive first.
    // Expected: B buffers 2..5 (ACK(0, 0x1E) after data 5), delivers NOTHING until data 1 arrives,
    //           then delivers 1..5 in order. No retransmission (RTO 200 ms > delay).
    SimNet net(2);
    net.filter = [](const Meta& m) { Fate f; if (m.isData() && m.seq == 1) f.extra_delay_ms = 30; return f; };
    net.chatMany(0, 1, 5);
    net.run(20);
    CHECK_EQ(net.chatFrom(1, 0).size(), 0);
    PeerStatistics b; CHECK(net.eng(1).getPeerStatistics(SimNet::idOf(0), b)); CHECK_EQ(b.out_of_order_buffered, 4);
    net.run(100);
    CHECK(net.chatFrom(1, 0) == SimNet::numbered(5));
    CHECK_EQ(net.countWire([](const Meta& m) { return m.isRetx(); }), 0);
    CHECK_EQ(net.countWire([](const Meta& m) { return m.isAck() && m.ack == 0 && m.sack == 0x1E; }), 1);
    CHECK_EQ(net.countWire([](const Meta& m) { return m.isAck() && m.ack == 5 && m.sack == 0; }), 1);
}

TEST(t05_duplicate_packets) {
    // Sent: data 1..5. Network duplicates data 2 and one ACK.
    // Expected: B delivers each message once (duplicates counted, not delivered). Both sides stay consistent.
    SimNet net(2);
    net.filter = [](const Meta& m) { Fate f; f.duplicate = (m.isData() && m.seq == 2) || (m.isAck() && m.ack == 3); return f; };
    net.chatMany(0, 1, 5);
    net.run(100);
    CHECK(net.chatFrom(1, 0) == SimNet::numbered(5));
    PeerStatistics b, a;
    CHECK(net.eng(1).getPeerStatistics(SimNet::idOf(0), b)); CHECK(net.eng(0).getPeerStatistics(SimNet::idOf(1), a));
    CHECK(b.duplicates_received >= 1); CHECK(a.duplicate_acks >= 1);
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), STREAM_CHAT), 0);
}

TEST(t06_lost_ack) {
    // Sent: data 1 at t=0. Dropped: the first ACK. Expected: A times out after the initial RTO (200 ms), retransmits
    // data 1 ONCE; B sees a duplicate, does NOT deliver again, re-ACKs; A's pending becomes 0.
    SimNet net(2);
    bool dropped = false;
    net.filter = [&dropped](const Meta& m) { Fate f; if (m.isAck() && !dropped) { f.drop = true; dropped = true; } return f; };
    net.chat(0, 1, "msg-0");
    net.run(150);
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), STREAM_CHAT), 1);      // still waiting
    net.run(150);
    CHECK(net.chatFrom(1, 0) == SimNet::numbered(1));
    CHECK_EQ(net.countWire([](const Meta& m) { return m.isData() && m.isRetx(); }), 1);
    PeerStatistics b; CHECK(net.eng(1).getPeerStatistics(SimNet::idOf(0), b)); CHECK_EQ(b.duplicates_received, 1);
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), STREAM_CHAT), 0);
}

TEST(t07_corrupted_packet_is_dropped_and_recovered) {
    // Sent: data 1..4. Network flips bits in the first transmission of data 2.
    // Expected: B rejects it (CRC), no ACK for it, delivers nothing wrong; A retransmits data 2; final stream is intact.
    SimNet net(2);
    net.filter = [](const Meta& m) { Fate f; f.corrupt = m.isData() && !m.isRetx() && m.seq == 2; return f; };
    net.chatMany(0, 1, 4);
    net.run(500);
    CHECK(net.chatFrom(1, 0) == SimNet::numbered(4));
    CHECK_EQ(net.eng(1).getEngineStatistics().malformed_packets, 1);
    CHECK(net.retxSeqs() == std::set<uint32_t>({2}));
}

TEST(t08_crc_failure_detected_everywhere) {
    // Initial: engine with one registered peer. Action: take a valid reliable packet and corrupt (a) a payload bit,
    // (b) a header byte, (c) the CRC field itself. Expected: CRC_MISMATCH each time, nothing delivered, no ACK sent.
    Standalone s;
    PeerIdentity peer = SimNet::idOf(1);
    s.engine->registerPeer(peer, 1);
    std::vector<uint8_t> good;
    CHECK(encodePacket(CHAT_MSG, F_RELIABLE, STREAM_CHAT, 1, 0, bytesOf("hello"), good));
    std::vector<uint8_t> a = good; a[HEADER_SIZE + 2] ^= 0x04;
    std::vector<uint8_t> b = good; b[8] ^= 0x01;
    std::vector<uint8_t> c = good; c[6] ^= 0xFF;
    CHECK(feed(s, peer, a) == DecodeStatus::CRC_MISMATCH);
    CHECK(feed(s, peer, b) == DecodeStatus::CRC_MISMATCH);
    CHECK(feed(s, peer, c) == DecodeStatus::CRC_MISMATCH);
    CHECK_EQ(s.delivered.size(), 0); CHECK_EQ(s.sent.size(), 0);
    CHECK(feed(s, peer, good) == DecodeStatus::OK);                          // the untouched copy works
    CHECK_EQ(s.delivered.size(), 1); CHECK_EQ(s.sent.size(), 1);             // one delivery + one ACK
    CHECK_EQ(s.engine->getEngineStatistics().malformed_packets, 3);
}

TEST(t09_timeout_retransmission_with_exponential_backoff) {
    // Sent: data 1 at t=0. Dropped: first 3 transmissions. No RTT sample exists, so RTO = 200 ms.
    // Expected transmissions at t = 0, 200, 600 (+400), 1400 (+800); the 4th arrives, is ACKed, delivered once.
    SimNet net(2);
    int seen = 0;
    net.filter = [&seen](const Meta& m) { Fate f; if (m.isData() && ++seen <= 3) f.drop = true; return f; };
    net.chat(0, 1, "msg-0");
    net.run(2000);
    std::vector<int> times;
    for (const Meta& m : net.log) if (m.isData()) times.push_back(m.time_ms);
    CHECK_EQ(times.size(), 4);
    if (times.size() == 4) { CHECK_EQ(times[0], 0); CHECK_EQ(times[1], 200); CHECK_EQ(times[2], 600); CHECK_EQ(times[3], 1400); }
    CHECK(net.chatFrom(1, 0) == SimNet::numbered(1));
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), STREAM_CHAT), 0);
}

TEST(t10_rtt_and_rto_follow_the_network) {
    // Network RTT = 10 ms. Sent 10 messages one after another. Expected: SRTT ~ 10 ms, 10 valid samples,
    // RTO = minimum clamp (50 ms) because SRTT + 4*RTTVAR is smaller than that.
    SimNet net(2);
    for (int i = 0; i < 10; i++) { net.chat(0, 1, "msg-" + std::to_string(i)); net.run(30); }
    PeerStatistics a; CHECK(net.eng(0).getPeerStatistics(SimNet::idOf(1), a));
    CHECK_NEAR(a.srtt_ms, 10.0, 0.01); CHECK_EQ(a.rtt_samples, 10); CHECK_NEAR(a.rto_ms, 50.0, 1e-9);
}

TEST(t11_karns_rule_no_sample_from_retransmitted_packet) {
    // Sent: data 1, first transmission dropped. Its retransmission is ACKed -> ambiguous -> NO RTT sample.
    // Then data 2 is sent cleanly -> exactly one sample.
    SimNet net(2);
    bool dropped = false;
    net.filter = [&dropped](const Meta& m) { Fate f; if (m.isData() && !m.isRetx() && m.seq == 1 && !dropped) { f.drop = true; dropped = true; } return f; };
    net.chat(0, 1, "msg-0");
    net.run(400);
    PeerStatistics a; CHECK(net.eng(0).getPeerStatistics(SimNet::idOf(1), a));
    CHECK_EQ(a.retransmissions, 1); CHECK_EQ(a.rtt_samples, 0); CHECK_NEAR(a.srtt_ms, 0.0, 1e-9);
    net.chat(0, 1, "msg-1");
    net.run(100);
    CHECK(net.eng(0).getPeerStatistics(SimNet::idOf(1), a));
    CHECK_EQ(a.rtt_samples, 1); CHECK_NEAR(a.srtt_ms, 10.0, 0.01);
    CHECK(net.chatFrom(1, 0) == SimNet::numbered(2));
}

TEST(t12_sack_retransmits_only_the_missing_packet) {
    // Sent: data 1..8. Dropped: data 3 only. A Go-Back-N sender would resend 3..8.
    // Expected: exactly ONE retransmission (data 3); 9 data packets on the wire in total.
    SimNet net(2);
    net.filter = [](const Meta& m) { Fate f; f.drop = m.isData() && !m.isRetx() && m.seq == 3; return f; };
    net.chatMany(0, 1, 8);
    net.run(400);
    CHECK(net.chatFrom(1, 0) == SimNet::numbered(8));
    CHECK_EQ(net.countWire([](const Meta& m) { return m.isData(); }), 9);
    CHECK(net.retxSeqs() == std::set<uint32_t>({3}));
}

TEST(t13_window_of_32_and_configurable_in_flight_limit) {
    // Sent: 100 messages at t=0 with max_in_flight 32. Expected: exactly 32 data packets leave immediately, the
    // other 68 wait in the backlog; later everything is delivered in order. With max_in_flight 4: only 4 leave.
    SimNet net(2);
    net.chatMany(0, 1, 100);
    CHECK_EQ(net.countWire([](const Meta& m) { return m.isData() && m.time_ms == 0; }), 32);
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), STREAM_CHAT), 100);
    net.run(500);
    CHECK(net.chatFrom(1, 0) == SimNet::numbered(100));
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), STREAM_CHAT), 0);

    EngineConfig small = legacyConfig(); small.max_in_flight = 4;
    SimNet net4(2, small);
    net4.chatMany(0, 1, 20);
    CHECK_EQ(net4.countWire([](const Meta& m) { return m.isData() && m.time_ms == 0; }), 4);
    net4.run(500);
    CHECK(net4.chatFrom(1, 0) == SimNet::numbered(20));

    EngineConfig silly = legacyConfig(); silly.max_in_flight = 1000;       // clamped to the 32-slot ring
    SimNet net32(2, silly);
    net32.chatMany(0, 1, 50);
    CHECK_EQ(net32.countWire([](const Meta& m) { return m.isData() && m.time_ms == 0; }), 32);
}

TEST(t14_sequence_number_wraparound) {
    // Streams start at 0xFFFFFFF0. Sent: 40 messages (crosses 0xFFFFFFFF -> 0). Dropped (first tx): 0xFFFFFFFF and 0.
    // Expected: a SACK bitmap that spans the wrap (ack 0xFFFFFFFE with a bit for seq 1), retransmission of exactly
    // those two, in-order delivery, final ACK = 0x17.
    EngineConfig cfg = legacyConfig(); cfg.fixed_initial_sequence_for_testing = 0xFFFFFFF0u;
    SimNet net(2, cfg);
    net.filter = [](const Meta& m) { Fate f; f.drop = m.isData() && !m.isRetx() && (m.seq == 0xFFFFFFFFu || m.seq == 0u); return f; };
    net.chatMany(0, 1, 40);
    net.run(1000);
    CHECK(net.chatFrom(1, 0) == SimNet::numbered(40));
    CHECK(net.retxSeqs() == std::set<uint32_t>({0xFFFFFFFFu, 0u}));
    CHECK(net.countWire([](const Meta& m) { return m.isAck() && m.ack == 0xFFFFFFFEu && (m.sack & (1u << 2)) != 0; }) >= 1);
    CHECK(net.countWire([](const Meta& m) { return m.isAck() && m.ack == 0x17u && m.sack == 0; }) >= 1);
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), STREAM_CHAT), 0);

    EngineConfig zero = legacyConfig(); zero.fixed_initial_sequence_for_testing = 0;     // first seq 0, initial ACK = 0xFFFFFFFF
    SimNet net0(2, zero);
    net0.chatMany(0, 1, 5);
    net0.run(200);
    CHECK(net0.chatFrom(1, 0) == SimNet::numbered(5));
    CHECK_EQ(net0.countWire([](const Meta& m) { return m.isAck() && m.ack == 4 && m.sack == 0; }), 1);
}

TEST(t15_many_peers_are_independent) {
    // Node 0 sends 20 messages to each of nodes 1..4. Dropped: first tx of data 2 on the link to node 3 only.
    // Expected: nodes 1,2,4 complete immediately, node 3 is delayed but not the others; every peer's sequence numbers
    // start at 1 independently; only the link to node 3 sees a retransmission.
    SimNet net(5);
    net.filter = [](const Meta& m) { Fate f; f.drop = m.isData() && !m.isRetx() && m.to == 3 && m.seq == 2; return f; };
    for (int to = 1; to <= 4; to++) net.chatMany(0, to, 20);
    net.run(30);
    CHECK_EQ(net.chatFrom(1, 0).size(), 20); CHECK_EQ(net.chatFrom(2, 0).size(), 20); CHECK_EQ(net.chatFrom(4, 0).size(), 20);
    CHECK_EQ(net.chatFrom(3, 0).size(), 1);
    net.run(500);
    for (int to = 1; to <= 4; to++) CHECK(net.chatFrom(to, 0) == SimNet::numbered(20));
    for (int to = 1; to <= 4; to++) {
        PeerStatistics s; CHECK(net.eng(0).getPeerStatistics(SimNet::idOf(to), s));
        CHECK_EQ(s.retransmissions, to == 3 ? 1 : 0);
        CHECK_EQ(net.countWire([to](const Meta& m) { return m.isData() && m.to == to && m.seq == 1; }), 1);   // same seq 1 on each peer
    }
}

TEST(t16_many_streams_per_peer_are_independent) {
    // A->B: chat stream 1 and file streams 16, 17, 10 packets each. Dropped: first tx of data 2 on stream 16 only.
    // Expected: streams 1 and 17 finish at once, stream 16 recovers later; each stream has its own seq starting at 1.
    SimNet net(2);
    net.filter = [](const Meta& m) { Fate f; f.drop = m.isData() && !m.isRetx() && m.stream == 16 && m.seq == 2; return f; };
    net.chatMany(0, 1, 10, STREAM_CHAT);
    for (uint16_t stream : {static_cast<uint16_t>(16), static_cast<uint16_t>(17)}) {
        for (uint32_t i = 0; i < 10; i++) {
            ChunkData cd; cd.file_id = stream; cd.chunk_index = i; cd.data = {static_cast<uint8_t>(i)};
            net.eng(0).sendReliable(SimNet::idOf(1), stream, CHUNK_DATA, encode(cd), 0, at(net.now_ms));
        }
    }
    net.run(30);
    auto countStream = [&](uint16_t stream) { int n = 0; for (const Received& r : net.nodes[1]->got) if (r.stream == stream) n++; return n; };
    CHECK_EQ(countStream(STREAM_CHAT), 10); CHECK_EQ(countStream(17), 10); CHECK_EQ(countStream(16), 1);
    net.run(400);
    CHECK_EQ(countStream(16), 10);
    uint32_t expect = 0;                                   // stream 16 arrived in order 0..9
    for (const Received& r : net.nodes[1]->got) if (r.stream == 16) { ChunkData cd; CHECK(decode(r.payload, cd)); CHECK_EQ(cd.chunk_index, expect++); }
    for (uint16_t stream : {static_cast<uint16_t>(1), static_cast<uint16_t>(16), static_cast<uint16_t>(17)})
        CHECK_EQ(net.countWire([stream](const Meta& m) { return m.isData() && m.stream == stream && m.seq == 1; }), 1);
    PeerStatistics a; CHECK(net.eng(0).getPeerStatistics(SimNet::idOf(1), a)); CHECK_EQ(a.active_streams, 3); CHECK_EQ(a.retransmissions, 1);
}

TEST(t17_peer_crash_during_transfer) {
    // A sends 100 messages to B. B crashes at t=25 ms (stops answering). Fast timers, max 3 retransmissions.
    // Expected: B delivered only a prefix, in order; A retransmits a bounded number of times, then reports
    // PEER_UNREACHABLE and DELIVERY_FAILED(stream) once, stops transmitting, and refuses new sends.
    EngineConfig cfg = legacyConfig(); cfg.max_retransmissions = 3; cfg.rtt.initial_rto_ms = 40; cfg.rtt.min_rto_ms = 20; cfg.rtt.max_rto_ms = 160;
    SimNet net(2, cfg);
    net.chatMany(0, 1, 100);
    net.run(25);
    net.nodes[1]->crashed = true;
    net.run(3000);
    std::vector<std::string> got = net.chatFrom(1, 0);
    CHECK(got.size() >= 1 && got.size() < 100);
    for (size_t i = 0; i < got.size(); i++) CHECK(got[i] == "msg-" + std::to_string(i));       // prefix, in order
    CHECK(net.nodes[0]->hasError(ErrorCode::PEER_UNREACHABLE)); CHECK(net.nodes[0]->hasError(ErrorCode::DELIVERY_FAILED));
    PeerStatistics a; CHECK(net.eng(0).getPeerStatistics(SimNet::idOf(1), a));
    CHECK(a.unreachable); CHECK(a.retransmissions <= 3u * 32u);
    size_t wire_before = net.log.size();
    net.run(3000);
    CHECK_EQ(net.log.size(), wire_before);                                                   // no endless retransmission
    CHECK(net.chat(0, 1, "late") == SendResult::PEER_UNREACHABLE);
}

TEST(t18_peer_removed_while_packets_in_flight) {
    // A sends 10 messages; every ACK is dropped so A keeps retransmitting. At t=250 (retransmissions already happened)
    // the membership module removes B. Expected: pending 0, no further datagram from A, sends rejected with UNKNOWN_PEER,
    // and an ACK that arrives afterwards is ignored safely.
    SimNet net(2);
    net.filter = [](const Meta& m) { Fate f; f.drop = m.isAck(); return f; };
    net.chatMany(0, 1, 10);
    net.run(250);
    CHECK(net.countWire([](const Meta& m) { return m.isRetx(); }) >= 10);
    net.eng(0).removePeer(SimNet::idOf(1));
    size_t wire_before = net.log.size();
    net.run(3000);
    CHECK_EQ(net.log.size(), wire_before);
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), STREAM_CHAT), 0);
    CHECK(!net.eng(0).isPeerRegistered(SimNet::idOf(1)));
    CHECK(net.chat(0, 1, "x") == SendResult::UNKNOWN_PEER);
    std::vector<uint8_t> lateAck = makeAck(STREAM_CHAT, 10, 0);
    CHECK(net.eng(0).processIncomingDatagram(SimNet::idOf(1), lateAck.data(), lateAck.size(), at(net.now_ms)) == DecodeStatus::OK);
    CHECK_EQ(net.eng(0).getEngineStatistics().unknown_peer_drops, 1);
    PeerStatistics s; CHECK(!net.eng(0).getPeerStatistics(SimNet::idOf(1), s));
}

TEST(t19_stream_cancellation_and_reuse) {
    // A->B on streams 16 and 17 (10 packets each). ACKs of stream 16 are dropped so it stays unacknowledged.
    // At t=100 A cancels stream 16. Expected: stream 16 pending 0 and silent, new sends -> STREAM_CLOSED,
    // stream 17 completes normally. A late data packet for the cancelled stream is dropped by the receiver
    // that also cancelled it. After resetStream on BOTH sides the id can be reused starting again at seq 1.
    SimNet net(2);
    net.filter = [](const Meta& m) { Fate f; f.drop = m.isAck() && m.stream == 16; return f; };
    for (uint16_t stream : {static_cast<uint16_t>(16), static_cast<uint16_t>(17)}) net.chatMany(0, 1, 10, stream);
    net.run(100);
    CHECK(net.eng(0).cancelStream(SimNet::idOf(1), 16));
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), 16), 0);
    size_t wire_before = net.countWire([](const Meta& m) { return m.isData() && m.stream == 16; });
    net.run(2000);
    CHECK_EQ(net.countWire([](const Meta& m) { return m.isData() && m.stream == 16; }), wire_before);
    CHECK(net.chat(0, 1, "x", 16) == SendResult::STREAM_CLOSED);
    CHECK(net.chatFrom(1, 0, 17) == SimNet::numbered(10));
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), 17), 0);

    net.eng(1).cancelStream(SimNet::idOf(0), 16);
    std::vector<uint8_t> late; CHECK(encodePacket(CHAT_MSG, F_RELIABLE, 16, 11, 0, bytesOf("late"), late));
    size_t delivered_before = net.nodes[1]->got.size();
    net.eng(1).processIncomingDatagram(SimNet::idOf(0), late.data(), late.size(), at(net.now_ms));
    CHECK_EQ(net.nodes[1]->got.size(), delivered_before);
    PeerStatistics b; CHECK(net.eng(1).getPeerStatistics(SimNet::idOf(0), b)); CHECK_EQ(b.closed_stream_drops, 1);

    net.filter = nullptr;
    net.eng(0).resetStream(SimNet::idOf(1), 16); net.eng(1).resetStream(SimNet::idOf(0), 16);
    net.nodes[1]->got.clear();
    net.chatMany(0, 1, 3, 16);
    net.run(200);
    CHECK(net.chatFrom(1, 0, 16) == SimNet::numbered(3));
    CHECK(net.countWire([](const Meta& m) { return m.isData() && m.stream == 16 && m.seq == 1 && m.time_ms >= 2000; }) >= 1);
}

TEST(t20_malformed_packets_are_rejected_safely) {
    // Initial: engine with peer P registered. Action: feed 24 broken datagrams. Expected: the exact DecodeStatus
    // for each, nothing delivered, nothing sent, no crash. A valid empty-payload HEARTBEAT (exactly 16 bytes) passes.
    Standalone s;
    PeerIdentity p = SimNet::idOf(1);
    s.engine->registerPeer(p, 1);
    const std::vector<uint8_t> none;
    const std::vector<uint8_t> text = bytesOf("hello");
    int rejected = 0;
    auto expect = [&](const std::vector<uint8_t>& d, DecodeStatus want) {
        DecodeStatus got = feed(s, p, d);
        CHECK(got == want);
        if (want != DecodeStatus::OK) rejected++;
        if (got != want) std::printf("      got %s, wanted %s\n", decodeStatusName(got), decodeStatusName(want));
    };

    CHECK(s.engine->processIncomingDatagram(p, nullptr, 0, at(0)) == DecodeStatus::EMPTY_INPUT); rejected++;
    CHECK(s.engine->processIncomingDatagram(p, nullptr, 20, at(0)) == DecodeStatus::EMPTY_INPUT); rejected++;   // null + length
    expect(std::vector<uint8_t>(5, 1), DecodeStatus::TOO_SHORT);
    expect(std::vector<uint8_t>(15, 1), DecodeStatus::TOO_SHORT);
    expect(rawDatagram(PROTOCOL_VERSION, 0, HEARTBEAT, 0, 0, 0, none), DecodeStatus::OK);                         // exactly 16 bytes, valid
    expect(rawDatagram(3, 0, HEARTBEAT, 0, 0, 0, none), DecodeStatus::UNSUPPORTED_VERSION);
    expect(rawDatagram(1, 0, HEARTBEAT, 0, 0, 0, none), DecodeStatus::UNSUPPORTED_VERSION);
    expect(rawDatagram(PROTOCOL_VERSION, F_RELIABLE, CHAT_MSG, 1, 1, 0, text, 10), DecodeStatus::LENGTH_MISMATCH);   // claims 10, has 5
    std::vector<uint8_t> trailing = rawDatagram(PROTOCOL_VERSION, F_RELIABLE, CHAT_MSG, 1, 1, 0, text);
    trailing.push_back(0);
    expect(trailing, DecodeStatus::LENGTH_MISMATCH);                                                // extra trailing byte
    expect(rawDatagram(PROTOCOL_VERSION, F_RELIABLE, CHAT_MSG, 1, 1, 0, text, 65535), DecodeStatus::PAYLOAD_TOO_LARGE);
    expect(rawDatagram(PROTOCOL_VERSION, F_RELIABLE, CHUNK_DATA, 16, 1, 0, std::vector<uint8_t>(MAX_PAYLOAD_SIZE + 1, 1)), DecodeStatus::PAYLOAD_TOO_LARGE);
    expect(rawDatagram(PROTOCOL_VERSION, 0, 99, 0, 0, 0, none), DecodeStatus::UNKNOWN_MSG_TYPE);
    expect(rawDatagram(PROTOCOL_VERSION, 0, 0, 0, 0, 0, none), DecodeStatus::UNKNOWN_MSG_TYPE);
    expect(rawDatagram(PROTOCOL_VERSION, F_RELIABLE, HEARTBEAT, 0, 1, 0, none), DecodeStatus::INVALID_FLAGS);      // unreliable-only type, RELIABLE set
    expect(rawDatagram(PROTOCOL_VERSION, F_ENC, HEARTBEAT, 0, 0, 0, none), DecodeStatus::INVALID_FLAGS);           // ENC is not implemented
    expect(rawDatagram(PROTOCOL_VERSION, F_RETX, HEARTBEAT, 0, 0, 0, none), DecodeStatus::INVALID_FLAGS);          // RETX without RELIABLE
    expect(rawDatagram(PROTOCOL_VERSION, 0, CHAT_MSG, 1, 0, 0, text), DecodeStatus::INVALID_FLAGS);                // reliable-only type without RELIABLE
    expect(rawDatagram(PROTOCOL_VERSION, F_RELIABLE, CHAT_MSG, 0, 1, 0, text), DecodeStatus::INVALID_STREAM);      // stream 0 is not a reliable stream
    expect(rawDatagram(PROTOCOL_VERSION, 0, DATA_ACK, 0, 0, 0, SackBitmap(0).encode()), DecodeStatus::INVALID_STREAM);
    expect(rawDatagram(PROTOCOL_VERSION, F_RELIABLE, CHAT_MSG, 1, 1, 0, none), DecodeStatus::INVALID_PAYLOAD_SIZE);       // empty chat
    expect(rawDatagram(PROTOCOL_VERSION, 0, DATA_ACK, 1, 0, 0, std::vector<uint8_t>(3, 0)), DecodeStatus::INVALID_PAYLOAD_SIZE);   // malformed SACK
    expect(rawDatagram(PROTOCOL_VERSION, F_RELIABLE, CHUNK_REQ, 2, 1, 0, std::vector<uint8_t>(7, 0)), DecodeStatus::INVALID_PAYLOAD_SIZE);
    expect(rawDatagram(PROTOCOL_VERSION, 0, HEARTBEAT, 0, 0, 0, std::vector<uint8_t>(1, 0)), DecodeStatus::INVALID_PAYLOAD_SIZE);
    expect(rawDatagram(PROTOCOL_VERSION, F_RELIABLE, CHAT_MSG, 1, 1, 0, text, -1, false), DecodeStatus::CRC_MISMATCH);   // CRC never filled in
    CHECK_EQ(s.delivered.size(), 1);                  // only the valid HEARTBEAT, passed through as unreliable
    CHECK(!s.delivered[0].reliable);
    CHECK_EQ(s.sent.size(), 0);
    CHECK_EQ(s.engine->getEngineStatistics().malformed_packets, rejected);
}

TEST(t21_invalid_acks_are_rejected) {
    // A sent data 1..3 to B (nothing comes back, so they stay in flight). Forged ACKs from B:
    //  ACK(10)            -> acks data never sent          : rejected
    //  ACK(0, bit0)       -> reserved bit 0                : rejected
    //  ACK(0, bit19)      -> SACK for seq 20, never sent   : rejected
    //  ACK(2, bit1)       -> SACK for seq 4, never sent    : rejected
    //  ACK(0, none)       -> valid but stale/duplicate     : counted as duplicate, nothing released
    //  ACK(1, bit1)       -> data 1 acked + data 3 selectively acked : pending 3 -> 2
    //  ACK(3)             -> everything acked              : pending 0
    // Also: ACK from an unregistered peer and an ACK for an unknown stream change nothing.
    SimNet net(2);
    net.filter = [](const Meta& m) { Fate f; f.drop = m.from == 1; return f; };
    net.chatMany(0, 1, 3);
    PeerIdentity b = SimNet::idOf(1);
    auto inject = [&](uint16_t stream, uint32_t ack, uint32_t sack) {
        std::vector<uint8_t> d = makeAck(stream, ack, sack);
        net.eng(0).processIncomingDatagram(b, d.data(), d.size(), at(1));
    };
    PeerStatistics s;
    inject(STREAM_CHAT, 10, 0);          net.eng(0).getPeerStatistics(b, s); CHECK_EQ(s.invalid_acks, 1);
    inject(STREAM_CHAT, 0, 0x1);         net.eng(0).getPeerStatistics(b, s); CHECK_EQ(s.invalid_acks, 2);
    inject(STREAM_CHAT, 0, 1u << 19);    net.eng(0).getPeerStatistics(b, s); CHECK_EQ(s.invalid_acks, 3);
    inject(STREAM_CHAT, 2, 0x2);         net.eng(0).getPeerStatistics(b, s); CHECK_EQ(s.invalid_acks, 4);
    CHECK_EQ(net.eng(0).getPendingPackets(b, STREAM_CHAT), 3);
    inject(STREAM_CHAT, 0, 0);           net.eng(0).getPeerStatistics(b, s);
    CHECK_EQ(s.duplicate_acks, 1); CHECK_EQ(s.invalid_acks, 4); CHECK_EQ(net.eng(0).getPendingPackets(b, STREAM_CHAT), 3);
    inject(STREAM_CHAT, 1, 0x2);
    CHECK_EQ(net.eng(0).getPendingPackets(b, STREAM_CHAT), 2);                                  // base moved to 2, data 3 acked
    inject(STREAM_CHAT, 1, 0x2);         net.eng(0).getPeerStatistics(b, s); CHECK_EQ(s.duplicate_acks, 2);   // same ACK again
    inject(STREAM_CHAT, 3, 0);
    CHECK_EQ(net.eng(0).getPendingPackets(b, STREAM_CHAT), 0);
    inject(99, 5, 0);                    net.eng(0).getPeerStatistics(b, s); CHECK_EQ(s.acks_for_unknown_stream, 1);
    std::vector<uint8_t> stranger = makeAck(STREAM_CHAT, 1, 0);
    net.eng(0).processIncomingDatagram(SimNet::idOf(7), stranger.data(), stranger.size(), at(1));
    CHECK_EQ(net.eng(0).getEngineStatistics().unknown_peer_drops, 1);
}

TEST(t22_dynamic_peer_registration_has_no_fixed_limit) {
    // Register 3000 peers, send one message to each, remove them all. Expected: no limit, independent state per peer.
    Standalone s;
    const int count = 3000;
    for (int i = 0; i < count; i++) {
        PeerIdentity p; p.ip = 0x0A000000u + static_cast<uint32_t>(i / 60000); p.port = static_cast<uint16_t>(1000 + (i % 60000));
        CHECK(s.engine->registerPeer(p, 1));
        CHECK(s.engine->sendReliable(p, STREAM_CHAT, CHAT_MSG, bytesOf("hi"), 0, at(0)) == SendResult::OK);
    }
    CHECK_EQ(s.engine->peerCount(), count);
    CHECK_EQ(s.sent.size(), count);
    for (const auto& d : s.sent) CHECK_EQ(peek(d).seq, 1);                       // every peer starts at seq 1
    PeerIdentity first; first.ip = 0x0A000000u; first.port = 1000;
    CHECK(!s.engine->registerPeer(first, 1));                                    // duplicate registration: state kept
    CHECK_EQ(s.engine->getPendingPackets(first, STREAM_CHAT), 1);
    for (int i = 0; i < count; i++) {
        PeerIdentity p; p.ip = 0x0A000000u + static_cast<uint32_t>(i / 60000); p.port = static_cast<uint16_t>(1000 + (i % 60000));
        s.engine->removePeer(p);
    }
    CHECK_EQ(s.engine->peerCount(), 0);
}

TEST(t23_peer_restart_with_new_incarnation) {
    // A->B 5 messages delivered. B restarts (empty state, same endpoint). Membership calls A.registerPeer(B, 2).
    // Expected: A resets its state for B (sequence numbers start again at 1), B accepts the new stream, no stale
    // state is reused; registering the same incarnation again changes nothing.
    SimNet net(2);
    net.chatMany(0, 1, 5);
    net.run(100);
    CHECK(net.chatFrom(1, 0) == SimNet::numbered(5));
    net.restartNode(1);
    CHECK(net.eng(0).registerPeer(SimNet::idOf(1), net.incarnationOf(1)));       // new incarnation -> reset
    CHECK(!net.eng(0).registerPeer(SimNet::idOf(1), net.incarnationOf(1)));      // same again -> no-op
    PeerStatistics a; CHECK(net.eng(0).getPeerStatistics(SimNet::idOf(1), a)); CHECK_EQ(a.session_resets, 1);
    int mark = static_cast<int>(net.log.size());
    net.chatMany(0, 1, 3);
    net.run(100);
    CHECK(net.chatFrom(1, 0) == SimNet::numbered(3));
    CHECK_EQ(net.log[mark].seq, 1);                                              // fresh sequence space
    CHECK(net.eng(0).resetPeerSession(SimNet::idOf(1), 3));
    CHECK(!net.eng(0).resetPeerSession(SimNet::idOf(9), 3));                     // unknown peer
}

TEST(t24_ack_only_packets_never_trigger_acks_and_unreliable_passes_through) {
    // An ACK-only packet must produce no reply (no ACK loop). A HEARTBEAT from an unregistered endpoint is passed to
    // the application as unreliable; reliable data from that same endpoint is refused with UNKNOWN_PEER.
    Standalone s;
    PeerIdentity known = SimNet::idOf(1), stranger = SimNet::idOf(2);
    s.engine->registerPeer(known, 1);
    s.engine->sendReliable(known, STREAM_CHAT, CHAT_MSG, bytesOf("x"), 0, at(0));
    size_t sent_before = s.sent.size();
    CHECK(feed(s, known, makeAck(STREAM_CHAT, 1, 0)) == DecodeStatus::OK);
    CHECK_EQ(s.sent.size(), sent_before);
    CHECK(feed(s, stranger, rawDatagram(PROTOCOL_VERSION, 0, HEARTBEAT, 0, 0, 0, std::vector<uint8_t>())) == DecodeStatus::OK);
    CHECK_EQ(s.delivered.size(), 1); CHECK(!s.delivered[0].reliable);
    CHECK(feed(s, stranger, rawDatagram(PROTOCOL_VERSION, F_RELIABLE, CHAT_MSG, 1, 1, 0, bytesOf("hi"))) == DecodeStatus::OK);
    CHECK_EQ(s.delivered.size(), 1); CHECK_EQ(s.sent.size(), sent_before);       // not delivered, not ACKed
    CHECK(s.errors.size() == 1 && s.errors[0] == ErrorCode::UNKNOWN_PEER);
    CHECK(s.engine->sendUnreliable(stranger, STREAM_CONTROL, HEARTBEAT, std::vector<uint8_t>()) == SendResult::OK);
    CHECK(s.engine->sendUnreliable(stranger, STREAM_CONTROL, CHAT_MSG, bytesOf("x")) == SendResult::INVALID_ARGUMENT);
    CHECK(s.engine->sendReliable(known, STREAM_CONTROL, CHAT_MSG, bytesOf("x")) == SendResult::INVALID_ARGUMENT);
    CHECK(s.engine->sendReliable(known, STREAM_CHAT, HEARTBEAT, std::vector<uint8_t>()) == SendResult::INVALID_ARGUMENT);
    CHECK(s.engine->sendReliable(known, STREAM_CHAT, CHAT_MSG, std::vector<uint8_t>()) == SendResult::INVALID_ARGUMENT);
    CHECK(s.engine->sendReliable(known, STREAM_CHAT, CHAT_MSG, bytesOf("x"), F_RELIABLE) == SendResult::INVALID_ARGUMENT);
    CHECK(s.engine->sendReliable(known, STREAM_CHAT, CHAT_MSG, std::vector<uint8_t>(MAX_PAYLOAD_SIZE + 1, 1)) == SendResult::PAYLOAD_TOO_LARGE);
    s.engine->stop();
    CHECK(s.engine->sendReliable(known, STREAM_CHAT, CHAT_MSG, bytesOf("x")) == SendResult::ENGINE_STOPPED);
}

TEST(t25_slow_peer_does_not_hold_back_fast_peer) {
    // Node 0 sends 50 messages to node 1 (fast) and node 2 (all its data lost for 300 ms). Expected: node 1 finishes
    // while node 2 is still stuck; later node 2 catches up. Per-peer RTT estimators stay separate.
    SimNet net(3);
    net.filter = [&net](const Meta& m) { Fate f; f.drop = m.isData() && m.to == 2 && net.now_ms < 300; return f; };
    net.chatMany(0, 1, 50); net.chatMany(0, 2, 50);
    net.run(100);
    CHECK_EQ(net.chatFrom(1, 0).size(), 50); CHECK_EQ(net.chatFrom(2, 0).size(), 0);
    net.run(3000);
    CHECK(net.chatFrom(2, 0) == SimNet::numbered(50));
    PeerStatistics s1, s2; net.eng(0).getPeerStatistics(SimNet::idOf(1), s1); net.eng(0).getPeerStatistics(SimNet::idOf(2), s2);
    CHECK_EQ(s1.retransmissions, 0); CHECK(s2.retransmissions > 0);
}

TEST(t26_stress_loss_duplication_reordering_corruption_both_directions) {
    // 400 messages in each direction over a hostile network: 15% loss, 10% duplicates, 3% corruption, random extra
    // delay 0..40 ms (=> heavy reordering). Expected: every message delivered exactly once and in order, both ways.
    SimNet net(2);
    std::mt19937 rng(12345);
    net.filter = [&rng](const Meta&) {
        Fate f;
        std::uniform_int_distribution<int> pct(0, 99), delay(0, 40);
        f.drop = pct(rng) < 15; f.duplicate = pct(rng) < 10; f.corrupt = pct(rng) < 3; f.extra_delay_ms = delay(rng);
        return f;
    };
    net.chatMany(0, 1, 400); net.chatMany(1, 0, 400);
    net.run(60000);
    CHECK(net.chatFrom(1, 0) == SimNet::numbered(400));
    CHECK(net.chatFrom(0, 1) == SimNet::numbered(400));
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), STREAM_CHAT), 0);
    CHECK_EQ(net.eng(1).getPendingPackets(SimNet::idOf(0), STREAM_CHAT), 0);
    PeerStatistics a; net.eng(0).getPeerStatistics(SimNet::idOf(1), a);
    CHECK(!a.unreachable);
    std::printf("      (stress: %d datagrams on the wire, %llu retransmissions by A)\n", static_cast<int>(net.log.size()),
                static_cast<unsigned long long>(a.retransmissions));
}

// ############################################################################ NEW TESTS (audit of the 4 issues)
// All tests below use the production defaults unless they say "legacy": derived initial sequence numbers
// (session binding) and delayed ACKs. See ROADMAP.md section "Issues found and fixed".

static EngineConfig productionConfig() { return EngineConfig(); }
static const std::vector<uint8_t>& testKey() { static const std::vector<uint8_t> k = deriveGroupKey("correct horse battery staple"); return k; }
static EngineConfig authConfig() { EngineConfig c = legacyConfig(); c.group_key = testKey(); return c; }

static std::vector<uint8_t> fixCrc(std::vector<uint8_t> d) {
    uint16_t crc = crc16::computeForDatagram(d.data(), d.size());
    d[6] = static_cast<uint8_t>(crc >> 8); d[7] = static_cast<uint8_t>(crc & 0xFF);
    return d;
}
static std::vector<uint8_t> tamper(std::vector<uint8_t> d, size_t index, uint8_t xor_value, bool recompute_crc) {
    d[index] ^= xor_value;
    return recompute_crc ? fixCrc(d) : d;            // an attacker can always recompute a CRC
}
static std::vector<uint8_t> withAck(std::vector<uint8_t> d, uint32_t ack) {
    d[12] = static_cast<uint8_t>(ack >> 24); d[13] = static_cast<uint8_t>(ack >> 16);
    d[14] = static_cast<uint8_t>(ack >> 8); d[15] = static_cast<uint8_t>(ack);
    return fixCrc(d);
}
static std::vector<uint8_t> authPacket(uint8_t type, uint8_t flags, uint16_t stream, uint32_t seq, uint32_t ack,
                                       const std::vector<uint8_t>& payload, const std::vector<uint8_t>& key) {
    std::vector<uint8_t> d;
    encodeAuthenticatedPacket(type, flags, stream, seq, ack, payload.data(), payload.size(), key, d);
    return d;
}
static std::vector<uint8_t> plainPacket(uint8_t type, uint8_t flags, uint16_t stream, uint32_t seq, uint32_t ack,
                                        const std::vector<uint8_t>& payload) {
    std::vector<uint8_t> d;
    encodePacket(type, flags, stream, seq, ack, payload, d);
    return d;
}
static std::vector<uint8_t> hexBytes(const char* hex) {
    std::vector<uint8_t> v;
    for (size_t i = 0; hex[i] && hex[i + 1]; i += 2) v.push_back(static_cast<uint8_t>(std::stoi(std::string(hex + i, 2), nullptr, 16)));
    return v;
}

// ============================================================================ crypto & authenticated framing (unit)
TEST(unit_crypto_known_answer_vectors) {
    // SHA-256 (FIPS 180-4), HMAC-SHA256 (RFC 4231 case 1 and 2), PBKDF2-HMAC-SHA256 (RFC 7914 style vectors)
    Sha256Digest d = sha256(bytesOf("abc"));
    CHECK(std::vector<uint8_t>(d.begin(), d.end()) == hexBytes("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"));
    Sha256Digest big = sha256(std::vector<uint8_t>(1000000, 'a'));
    CHECK(std::vector<uint8_t>(big.begin(), big.end()) == hexBytes("cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0"));
    Sha256 inc; inc.update(reinterpret_cast<const uint8_t*>("a"), 1); inc.update(reinterpret_cast<const uint8_t*>("bc"), 2);
    CHECK(inc.finish() == d);                                                    // incremental == one-shot
    std::vector<uint8_t> key1(20, 0x0b);
    Sha256Digest h1 = hmacSha256(key1, reinterpret_cast<const uint8_t*>("Hi There"), 8);
    CHECK(std::vector<uint8_t>(h1.begin(), h1.end()) == hexBytes("b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"));
    Sha256Digest h2 = hmacSha256(reinterpret_cast<const uint8_t*>("Jefe"), 4, reinterpret_cast<const uint8_t*>("what do ya want for nothing?"), 28);
    CHECK(std::vector<uint8_t>(h2.begin(), h2.end()) == hexBytes("5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"));
    std::vector<uint8_t> p2 = pbkdf2HmacSha256("password", reinterpret_cast<const uint8_t*>("salt"), 4, 2, 32);
    CHECK(p2 == hexBytes("ae4d0c95af6b46d32d0adff928f06dd02a303f8ef3c251dfd6e2d85a95474c43"));
    std::vector<uint8_t> p4096 = pbkdf2HmacSha256("password", reinterpret_cast<const uint8_t*>("salt"), 4, 4096, 32);
    CHECK(p4096 == hexBytes("c5e478d59288c841aa530db6845c4c8d962893a001ce4e11a4963873aa98134a"));
    CHECK(constantTimeEqual(d.data(), d.data(), 32)); CHECK(!constantTimeEqual(d.data(), big.data(), 32));
    CHECK(deriveGroupKey("a") == deriveGroupKey("a")); CHECK(deriveGroupKey("a") != deriveGroupKey("b"));
    CHECK_EQ(deriveGroupKey("x").size(), 32);
}

TEST(unit_authenticated_packet_framing) {
    std::vector<uint8_t> key = testKey();
    std::vector<uint8_t> d = authPacket(CHAT_MSG, F_RELIABLE, 1, 5, 0, bytesOf("hi"), key);
    CHECK_EQ(d.size(), HEADER_SIZE + 2 + AUTH_TAG_SIZE);
    CHECK((d[0] & F_AUTH) != 0);
    Packet p;
    CHECK(decodePacket(d, p) == DecodeStatus::OK);        // structure + CRC (over the tag too)
    CHECK(p.has_auth_tag); CHECK(decodeText(p.payload) == "hi"); CHECK_EQ(p.header.payload_length, 2);
    CHECK(verifyPacketTag(key, d.data(), d.size()));
    CHECK(!verifyPacketTag(deriveGroupKey("other"), d.data(), d.size()));
    CHECK(!verifyPacketTag(std::vector<uint8_t>(), d.data(), d.size()));
    std::vector<uint8_t> plain = plainPacket(CHAT_MSG, F_RELIABLE, 1, 5, 0, bytesOf("hi"));
    CHECK(!verifyPacketTag(key, plain.data(), plain.size()));          // no AUTH flag => no tag to verify
    std::vector<uint8_t> out;
    CHECK(!encodePacket(CHAT_MSG, F_RELIABLE | F_AUTH, 1, 0, 0, bytesOf("x"), out));   // plain encoder refuses AUTH
    CHECK(!encodeAuthenticatedPacket(CHAT_MSG, F_RELIABLE, 1, 0, 0, nullptr, 0, std::vector<uint8_t>(), out));  // no key
    CHECK_EQ(MAX_DATAGRAM_SIZE, 1432);
    CHECK_EQ(PROTOCOL_VERSION, 2);
}

// ============================================================================ ISSUE 1: peer restart and session identification
TEST(session_derived_initial_sequence_properties) {
    uint32_t a = deriveInitialSequence(1, 2, 1);
    CHECK_EQ(a, deriveInitialSequence(1, 2, 1));            // deterministic: both peers compute the same number
    CHECK(a != deriveInitialSequence(2, 1, 1));             // other direction
    CHECK(a != deriveInitialSequence(1, 2, 2));             // other stream
    CHECK(a != deriveInitialSequence(1, 3, 1));             // other receiver incarnation
    CHECK(a != deriveInitialSequence(9, 2, 1));             // other sender incarnation
    std::mt19937 rng(7);                                     // a restart must not land near the old sequence space
    int close_to_old = 0;
    for (int i = 0; i < 200000; i++) {
        int32_t gap = static_cast<int32_t>(deriveInitialSequence(rng(), 77, 1) - deriveInitialSequence(rng(), 77, 1));
        if (gap > -64 && gap < 64) close_to_old++;
    }
    CHECK_EQ(close_to_old, 0);
}

TEST(session_derived_mode_normal_communication) {
    // Production defaults (derived initial sequence, delayed ACKs). First data seq must be the derived value.
    SimNet net(2, productionConfig());
    net.chatMany(0, 1, 50);
    net.run(300);
    CHECK(net.chatFrom(1, 0) == SimNet::numbered(50));
    int first = net.findWire([](const Meta& m) { return m.isData() && m.from == 0; });
    CHECK(first >= 0);
    if (first >= 0) CHECK_EQ(net.log[first].seq, deriveInitialSequence(net.incarnationOf(0), net.incarnationOf(1), STREAM_CHAT));
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), STREAM_CHAT), 0);
    CHECK_EQ(net.countWire([](const Meta& m) { return m.isRetx(); }), 0);
}

TEST(session_stale_data_from_old_session_is_rejected_after_restart) {
    // B(1) sends old-session data to A(0). B crashes and restarts on the same ip:port with a new incarnation, membership
    // calls A.registerPeer(B, new incarnation). A delayed datagram of the OLD session then arrives.
    // Baseline behaviour (audit): the old packet with seq 2 was delivered into the new session. Now it must be dropped.
    SimNet net(2, productionConfig());
    net.chatMany(1, 0, 3);
    net.run(100);
    CHECK(net.chatFrom(0, 1) == SimNet::numbered(3));
    std::vector<std::vector<uint8_t>> old_packets;
    for (int n = 0; n < 3; n++) old_packets.push_back(net.rawAt(net.findWire([](const Meta& m) { return m.isData() && m.from == 1; }, n)));
    net.restartNode(1);
    CHECK(net.eng(0).registerPeer(SimNet::idOf(1), net.incarnationOf(1)));      // restart detected by membership
    net.nodes[0]->got.clear();
    net.chat(1, 0, "NEW-0");
    net.run(100);
    CHECK_EQ(net.chatFrom(0, 1).size(), 1);
    for (const auto& pkt : old_packets) CHECK(net.inject(0, 1, pkt) == DecodeStatus::OK);   // structurally valid datagrams
    net.run(50);
    CHECK_EQ(net.chatFrom(0, 1).size(), 1);                                      // none of them was delivered
    CHECK(net.chatFrom(0, 1)[0] == "NEW-0");
    PeerStatistics a; CHECK(net.eng(0).getPeerStatistics(SimNet::idOf(1), a));
    CHECK(a.stale_drops + a.out_of_window_drops + a.duplicates_received >= 3);
}

TEST(session_legacy_fixed_sequence_mode_accepts_stale_packet_documented_weakness) {
    // The same scenario in legacy mode (both sessions start at seq 1): the stale packet IS accepted.
    // This test documents WHY protocol v2 derives the initial sequence number from the incarnations.
    SimNet net(2, legacyConfig());
    net.chatMany(1, 0, 3);
    net.run(100);
    std::vector<uint8_t> old2 = net.rawAt(net.findWire([](const Meta& m) { return m.isData() && m.from == 1; }, 1));
    net.restartNode(1);
    net.eng(0).registerPeer(SimNet::idOf(1), net.incarnationOf(1));
    net.nodes[0]->got.clear();
    net.chat(1, 0, "NEW-0");
    net.run(100);
    net.inject(0, 1, old2);
    CHECK_EQ(net.chatFrom(0, 1).size(), 2);                                      // "msg-1" of the old session leaked in
}

TEST(session_delayed_old_ack_is_not_accepted_in_new_session) {
    // B ACKed A's old-session data. B restarts; A registers the new incarnation and sends new data (B's replies are
    // lost, so the packets stay pending). The delayed ACK of the OLD session arrives at A: it must not release anything.
    SimNet net(2, productionConfig());
    net.chatMany(0, 1, 5);
    net.run(100);
    std::vector<std::vector<uint8_t>> old_acks;
    for (int n = 0; n < 3; n++) old_acks.push_back(net.rawAt(net.findWire([](const Meta& m) { return m.isAck() && m.from == 1; }, n)));
    net.restartNode(1);
    net.eng(0).registerPeer(SimNet::idOf(1), net.incarnationOf(1));
    net.filter = [](const Meta& m) { Fate f; f.drop = (m.from == 1); return f; };
    net.chatMany(0, 1, 5);
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), STREAM_CHAT), 5);
    for (const auto& ack : old_acks) net.inject(0, 1, ack);
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), STREAM_CHAT), 5);   // still all pending
    PeerStatistics a; CHECK(net.eng(0).getPeerStatistics(SimNet::idOf(1), a));
    CHECK(a.invalid_acks + a.stale_acks + a.duplicate_acks >= 3);
}

TEST(session_old_retransmission_after_sender_restart_is_dropped) {
    // A(0) sends; its first copy of the 2nd packet is lost, a RETX copy is captured. A restarts with a new incarnation,
    // B registers it and receives new data; then the old RETX copy shows up. It must not be delivered or acknowledged.
    SimNet net(2, productionConfig());
    net.filter = [](const Meta& m) { Fate f; f.drop = m.isData() && !m.isRetx() && m.from == 0 && m.seq != 0 && (m.seq & 1) == 0; return f; };
    net.chatMany(0, 1, 4);
    net.run(1500);
    int retx = net.findWire([](const Meta& m) { return m.isData() && m.isRetx() && m.from == 0; });
    CHECK(retx >= 0);
    std::vector<uint8_t> old_retx = net.rawAt(retx);
    net.filter = nullptr;
    net.restartNode(0);
    net.eng(1).registerPeer(SimNet::idOf(0), net.incarnationOf(0));
    net.nodes[1]->got.clear();
    net.chat(0, 1, "NEW-0");
    net.run(100);
    CHECK_EQ(net.chatFrom(1, 0).size(), 1);
    int acks_before = net.countWire([](const Meta& m) { return m.isAck() && m.from == 1; });
    net.inject(1, 0, old_retx);
    net.run(100);
    CHECK_EQ(net.chatFrom(1, 0).size(), 1);
    CHECK_EQ(net.countWire([](const Meta& m) { return m.isAck() && m.from == 1; }), acks_before);   // not even answered
}

TEST(session_multiple_streams_across_restart) {
    // Streams 1, 16 and 17 are active in both directions. After A restarts, every stream starts in a fresh,
    // different sequence space (derived per stream) and the old datagrams of every stream are rejected.
    SimNet net(2, productionConfig());
    for (uint16_t stream : {static_cast<uint16_t>(1), static_cast<uint16_t>(16), static_cast<uint16_t>(17)}) net.chatMany(0, 1, 5, stream);
    net.run(200);
    std::vector<std::vector<uint8_t>> old;
    for (uint16_t stream : {static_cast<uint16_t>(1), static_cast<uint16_t>(16), static_cast<uint16_t>(17)})
        old.push_back(net.rawAt(net.findWire([stream](const Meta& m) { return m.isData() && m.stream == stream; }, 2)));
    net.restartNode(0);
    net.eng(1).registerPeer(SimNet::idOf(0), net.incarnationOf(0));
    net.nodes[1]->got.clear();
    int mark = static_cast<int>(net.log.size());
    for (uint16_t stream : {static_cast<uint16_t>(1), static_cast<uint16_t>(16), static_cast<uint16_t>(17)}) net.chatMany(0, 1, 3, stream);
    net.run(200);
    for (uint16_t stream : {static_cast<uint16_t>(1), static_cast<uint16_t>(16), static_cast<uint16_t>(17)}) {
        CHECK(net.chatFrom(1, 0, stream) == SimNet::numbered(3));
        int idx = net.findWire([stream, mark](const Meta& m) { return m.isData() && m.stream == stream; }, 0);
        (void)mark;
        CHECK(idx >= 0);
    }
    std::set<uint32_t> first_seqs;
    for (uint16_t stream : {static_cast<uint16_t>(1), static_cast<uint16_t>(16), static_cast<uint16_t>(17)}) {
        int idx = -1;
        for (size_t i = mark; i < net.log.size(); i++) if (net.log[i].isData() && net.log[i].stream == stream) { idx = static_cast<int>(i); break; }
        CHECK(idx >= 0);
        if (idx >= 0) {
            CHECK_EQ(net.log[idx].seq, deriveInitialSequence(net.incarnationOf(0), net.incarnationOf(1), stream));
            first_seqs.insert(net.log[idx].seq);
        }
    }
    CHECK_EQ(first_seqs.size(), 3);                                              // three different sequence spaces
    for (const auto& pkt : old) net.inject(1, 0, pkt);
    net.run(50);
    for (uint16_t stream : {static_cast<uint16_t>(1), static_cast<uint16_t>(16), static_cast<uint16_t>(17)}) CHECK_EQ(net.chatFrom(1, 0, stream).size(), 3);
}

TEST(session_restart_not_yet_known_is_reported_and_recovers) {
    // B restarts but membership has not told A yet. B's new packets do not fit A's session: A drops them, reports
    // SESSION_MISMATCH once, delivers nothing wrong. After A registers the new incarnation, B's retransmissions
    // are accepted and everything arrives in order (no loss).
    SimNet net(2, productionConfig());
    net.chatMany(1, 0, 4);
    net.run(100);
    net.restartNode(1);
    net.nodes[0]->got.clear();
    net.chatMany(1, 0, 20);
    net.run(300);
    CHECK_EQ(net.chatFrom(0, 1).size(), 0);
    CHECK(net.nodes[0]->hasError(ErrorCode::SESSION_MISMATCH));
    int reports = 0; for (const auto& e : net.nodes[0]->errors) if (e.first == ErrorCode::SESSION_MISMATCH) reports++;
    CHECK_EQ(reports, 1);                                                        // reported once, not once per packet
    net.eng(0).registerPeer(SimNet::idOf(1), net.incarnationOf(1));
    net.run(3000);
    CHECK(net.chatFrom(0, 1) == SimNet::numbered(20));
}

// ============================================================================ ISSUE 2: acknowledgement strategy
struct AckRun { int data = 0, acks = 0, retx = 0, done_ms = 0; bool ok = false; };
static AckRun runAckScenario(uint32_t every_n, double delay_ms, int loss_percent, int count) {
    EngineConfig cfg = productionConfig();
    cfg.ack_every_n_packets = every_n; cfg.max_ack_delay_ms = delay_ms;
    SimNet net(2, cfg);
    std::mt19937 rng(99);
    if (loss_percent > 0) net.filter = [&rng, loss_percent](const Meta&) { Fate f; f.drop = static_cast<int>(rng() % 100) < loss_percent; return f; };
    net.chatMany(0, 1, count);
    while (static_cast<int>(net.nodes[1]->got.size()) < count && net.now_ms < 120000) net.run(5);
    AckRun r;
    r.done_ms = net.now_ms;
    net.run(100);
    r.ok = net.chatFrom(1, 0) == SimNet::numbered(count);
    r.data = net.countWire([](const Meta& m) { return m.isData(); });
    r.acks = net.countWire([](const Meta& m) { return m.isAck(); });
    r.retx = net.countWire([](const Meta& m) { return m.isRetx(); });
    return r;
}

TEST(ack_policy_comparison_1000_packets) {
    // 1000 chat messages A->B. Strategies: immediate ACK, ACK every 2 / 4 / 8 packets (+10 ms delayed-ACK timer).
    // Each ACK datagram is 20 bytes + 28 bytes IP/UDP = 48 bytes on the wire.
    const struct { uint32_t n; double delay; const char* name; } policies[] = {
        {1, 0, "immediate"}, {2, 10, "every 2 + 10ms"}, {4, 10, "every 4 + 10ms"}, {8, 10, "every 8 + 10ms"}};
    for (int loss : {0, 5}) {
        std::printf("      loss %d%%   strategy         data  acks  ack bytes(on wire)  retx  completed(ms)\n", loss);
        AckRun runs[4];
        for (int i = 0; i < 4; i++) {
            runs[i] = runAckScenario(policies[i].n, policies[i].delay, loss, 1000);
            std::printf("                 %-15s %5d %5d %10d %20s %4d  %6d\n", policies[i].name, runs[i].data, runs[i].acks,
                        runs[i].acks * 48, "", runs[i].retx, runs[i].done_ms);
            CHECK(runs[i].ok);                                                   // every strategy delivers everything, in order
        }
        if (loss == 0) {
            CHECK(runs[1].acks * 10 <= runs[0].acks * 6);                        // every-2: at most 60% of the ACKs
            CHECK(runs[2].acks * 10 <= runs[0].acks * 4);                        // every-4: at most 40%
            CHECK(runs[3].acks < runs[2].acks);
            for (int i = 0; i < 4; i++) CHECK_EQ(runs[i].retx, 0);               // delaying ACKs causes no spurious retransmission
        } else {
            // With loss, out-of-order / duplicate packets are ACKed at once on purpose, so the saving is smaller.
            for (int i = 1; i < 4; i++) CHECK(runs[i].acks < runs[0].acks);
        }
    }
}

TEST(ack_single_message_is_acknowledged_after_the_delay) {
    // One chat message: delivery is immediate (t=5), the ACK is held for max_ack_delay (10 ms) and sent at t=15.
    SimNet net(2, productionConfig());
    net.chat(0, 1, "msg-0");
    net.run(6);
    CHECK_EQ(net.chatFrom(1, 0).size(), 1);                                      // delivery does not wait for the ACK
    CHECK_EQ(net.countWire([](const Meta& m) { return m.isAck(); }), 0);
    net.run(100);
    int ack = net.findWire([](const Meta& m) { return m.isAck(); });
    CHECK(ack >= 0);
    if (ack >= 0) CHECK(net.log[ack].time_ms >= 14 && net.log[ack].time_ms <= 16);
    CHECK_EQ(net.countWire([](const Meta& m) { return m.isAck(); }), 1);
    CHECK_EQ(net.countWire([](const Meta& m) { return m.isRetx(); }), 0);
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), STREAM_CHAT), 0);
    PeerStatistics b; net.eng(1).getPeerStatistics(SimNet::idOf(0), b); CHECK_EQ(b.delayed_acks_sent, 1);
}

TEST(ack_lost_delayed_ack_is_recovered_by_retransmission) {
    // The only (delayed) ACK is lost. A retransmits after the initial RTO; B recognises the duplicate, does NOT deliver
    // again and answers immediately. No deadlock, nothing delivered twice.
    SimNet net(2, productionConfig());
    bool dropped = false;
    net.filter = [&dropped](const Meta& m) { Fate f; if (m.isAck() && !dropped) { f.drop = true; dropped = true; } return f; };
    net.chat(0, 1, "msg-0");
    net.run(400);
    CHECK(net.chatFrom(1, 0) == SimNet::numbered(1));
    CHECK_EQ(net.countWire([](const Meta& m) { return m.isData() && m.isRetx(); }), 1);
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), STREAM_CHAT), 0);
    PeerStatistics b; net.eng(1).getPeerStatistics(SimNet::idOf(0), b); CHECK_EQ(b.duplicates_received, 1);
}

TEST(ack_immediate_for_out_of_order_duplicate_and_gap_fill) {
    // Delayed policy (every 2 / 10 ms), receiver fed by hand with seq 1,3,1,2,4:
    //  1 -> in order, ACK deferred           3 -> out of order: immediate ACK(1, bit1)
    //  1 -> duplicate: immediate ACK(1,bit1) 2 -> fills the gap, delivers 2,3: immediate ACK(3, 0)
    //  4 -> in order again, deferred until the timer fires at +10 ms
    EngineConfig cfg = legacyConfig(); cfg.ack_every_n_packets = 2; cfg.max_ack_delay_ms = 10;
    Standalone s(cfg);
    PeerIdentity p = SimNet::idOf(1);
    s.engine->registerPeer(p, 1);
    auto data = [&](uint32_t seq) { return plainPacket(CHAT_MSG, F_RELIABLE, STREAM_CHAT, seq, 0, bytesOf("x")); };
    feed(s, p, data(1), 0);  CHECK_EQ(s.sent.size(), 0);
    feed(s, p, data(3), 1);  CHECK_EQ(s.sent.size(), 1); CHECK_EQ(peekSent(s, 0).ack, 1); CHECK_EQ(peekSent(s, 0).sack, 0x2);
    feed(s, p, data(1), 2);  CHECK_EQ(s.sent.size(), 2); CHECK_EQ(peekSent(s, 1).ack, 1);
    feed(s, p, data(2), 3);  CHECK_EQ(s.sent.size(), 3); CHECK_EQ(peekSent(s, 2).ack, 3); CHECK_EQ(peekSent(s, 2).sack, 0);
    CHECK_EQ(s.delivered.size(), 3);
    feed(s, p, data(4), 4);  CHECK_EQ(s.sent.size(), 3);
    s.engine->handleTimeouts(at(13)); CHECK_EQ(s.sent.size(), 3);               // not yet (deadline 14)
    s.engine->handleTimeouts(at(14)); CHECK_EQ(s.sent.size(), 4); CHECK_EQ(peekSent(s, 3).ack, 4);
    PeerStatistics st; s.engine->getPeerStatistics(p, st); CHECK_EQ(st.delayed_acks_sent, 1); CHECK_EQ(st.acks_sent, 4);
}

TEST(ack_every_n_is_clamped_to_half_the_window_and_timer_dependency) {
    // ack_every_n 100 is clamped to 16 (a larger value could stall the 32-packet sender window).
    EngineConfig cfg = legacyConfig(); cfg.ack_every_n_packets = 100;
    Standalone s(cfg);
    PeerIdentity p = SimNet::idOf(1);
    s.engine->registerPeer(p, 1);
    for (uint32_t seq = 1; seq <= 15; seq++) feed(s, p, plainPacket(CHAT_MSG, F_RELIABLE, STREAM_CHAT, seq, 0, bytesOf("x")), 0);
    CHECK_EQ(s.sent.size(), 0);
    feed(s, p, plainPacket(CHAT_MSG, F_RELIABLE, STREAM_CHAT, 16, 0, bytesOf("x")), 0);
    CHECK_EQ(s.sent.size(), 1); CHECK_EQ(peekSent(s, 0).ack, 16);
    // If the networking module never calls handleTimeouts(), a deferred ACK is simply not sent; the sender's
    // retransmission then produces a duplicate, which is ACKed at once: slower, but no deadlock.
    Standalone t(legacyConfig());
    t.engine->registerPeer(p, 1);
    EngineConfig lazy = legacyConfig(); lazy.ack_every_n_packets = 2;
    Standalone u(lazy);
    u.engine->registerPeer(p, 1);
    feed(u, p, plainPacket(CHAT_MSG, F_RELIABLE, STREAM_CHAT, 1, 0, bytesOf("x")), 0);
    CHECK_EQ(u.sent.size(), 0);
    feed(u, p, plainPacket(CHAT_MSG, F_RELIABLE, STREAM_CHAT, 1, 0, bytesOf("x")), 300);   // sender's retransmission
    CHECK_EQ(u.sent.size(), 1); CHECK_EQ(u.delivered.size(), 1);
}

TEST(ack_four_peer_mesh_with_loss_and_delayed_acks) {
    // 4 peers, each sends 60 messages to every other peer at the same time, 5% datagram loss, production defaults.
    SimNet net(4, productionConfig());
    std::mt19937 rng(321);
    net.filter = [&rng](const Meta&) { Fate f; f.drop = static_cast<int>(rng() % 100) < 5; return f; };
    for (int from = 0; from < 4; from++) for (int to = 0; to < 4; to++) if (from != to) net.chatMany(from, to, 60);
    net.run(20000);
    for (int from = 0; from < 4; from++) for (int to = 0; to < 4; to++)
        if (from != to) CHECK(net.chatFrom(to, from) == SimNet::numbered(60));
    int data = net.countWire([](const Meta& m) { return m.isData() && !m.isRetx(); });
    int acks = net.countWire([](const Meta& m) { return m.isAck(); });
    std::printf("      (mesh: %d first-transmission data packets, %d ACK datagrams)\n", data, acks);
    CHECK(acks < data);                                                          // fewer ACKs than data packets
}

// ============================================================================ ISSUE 3: socket send errors
TEST(send_errno_classification) {
    CHECK(sendStatusFromErrno(EAGAIN) == SendStatus::TEMPORARY_FAILURE);
    CHECK(sendStatusFromErrno(ENOBUFS) == SendStatus::TEMPORARY_FAILURE);
    CHECK(sendStatusFromErrno(EINTR) == SendStatus::TEMPORARY_FAILURE);
    CHECK(sendStatusFromErrno(ENETDOWN) == SendStatus::TEMPORARY_FAILURE);
    CHECK(sendStatusFromErrno(ENETUNREACH) == SendStatus::TEMPORARY_FAILURE);
    CHECK(sendStatusFromErrno(9999) == SendStatus::TEMPORARY_FAILURE);           // unknown: retry a bounded number of times
    CHECK(sendStatusFromErrno(EBADF) == SendStatus::PERMANENT_FAILURE);
    CHECK(sendStatusFromErrno(EINVAL) == SendStatus::PERMANENT_FAILURE);
    CHECK(sendStatusFromErrno(EMSGSIZE) == SendStatus::PERMANENT_FAILURE);
    CHECK(sendStatusFromErrno(EDESTADDRREQ) == SendStatus::PERMANENT_FAILURE);
}

TEST(send_callback_may_return_void_or_status) {
    // Old-style void callbacks keep compiling (treated as OK); new-style callbacks return SendStatus.
    int void_calls = 0, status_calls = 0;
    ReliabilityEngine a(legacyConfig(), [&](const PeerIdentity&, const std::vector<uint8_t>&) { void_calls++; },
                        [](const PeerIdentity&, const Packet&, bool) {});
    ReliabilityEngine b(legacyConfig(), [&](const PeerIdentity&, const std::vector<uint8_t>&) { status_calls++; return SendStatus::OK; },
                        [](const PeerIdentity&, const Packet&, bool) {});
    a.registerPeer(SimNet::idOf(1), 1); b.registerPeer(SimNet::idOf(1), 1);
    CHECK(a.sendReliable(SimNet::idOf(1), STREAM_CHAT, CHAT_MSG, bytesOf("x")) == SendResult::OK);
    CHECK(b.sendReliable(SimNet::idOf(1), STREAM_CHAT, CHAT_MSG, bytesOf("x")) == SendResult::OK);
    CHECK_EQ(void_calls, 1); CHECK_EQ(status_calls, 1);
    PeerStatistics st; a.getPeerStatistics(SimNet::idOf(1), st); CHECK_EQ(st.local_send_failures, 0);
}

TEST(send_temporary_failure_is_retried_and_does_not_use_remote_loss_budget) {
    // sendto() fails for the first 5 data datagrams. Expected: the engine re-sends them every 20 ms, they are NOT counted
    // as retransmissions, no PEER_UNREACHABLE / LOCAL_SEND_FAILURE is raised, and all 3 messages arrive in order.
    SimNet net(2);
    int failures_left = 5;
    net.local_send_status = [&](const Meta& m) {
        if (m.from == 0 && m.isData() && failures_left > 0) { failures_left--; return SendStatus::TEMPORARY_FAILURE; }
        return SendStatus::OK;
    };
    net.chatMany(0, 1, 3);
    net.run(300);
    CHECK(net.chatFrom(1, 0) == SimNet::numbered(3));
    PeerStatistics a; CHECK(net.eng(0).getPeerStatistics(SimNet::idOf(1), a));
    CHECK_EQ(a.local_send_failures, 5); CHECK_EQ(a.retransmissions, 0);
    CHECK(!a.unreachable); CHECK(!a.local_failure);
    CHECK(!net.nodes[0]->hasError(ErrorCode::PEER_UNREACHABLE)); CHECK(!net.nodes[0]->hasError(ErrorCode::LOCAL_SEND_FAILURE));
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), STREAM_CHAT), 0);
}

TEST(send_recovery_after_a_failure_streak_and_rtt_measured_from_real_send) {
    // 30 consecutive failures (600 ms) are below the limit of 100: the peer is not given up and the failure streak
    // is cleared by the first success. The RTT sample is taken from the REAL send time (about 10 ms), not from
    // the moment the message was queued (600 ms earlier).
    SimNet net(2);
    int failures_left = 30;
    net.local_send_status = [&](const Meta& m) {
        if (m.from == 0 && m.isData() && failures_left > 0) { failures_left--; return SendStatus::TEMPORARY_FAILURE; }
        return SendStatus::OK;
    };
    net.chat(0, 1, "msg-0");
    net.run(1000);
    CHECK(net.chatFrom(1, 0) == SimNet::numbered(1));
    PeerStatistics a; CHECK(net.eng(0).getPeerStatistics(SimNet::idOf(1), a));
    CHECK_EQ(a.local_send_failures, 30); CHECK(!a.unreachable);
    CHECK_NEAR(a.srtt_ms, 10.0, 1.0);
    CHECK(net.chat(0, 1, "msg-1") == SendResult::OK);                           // the streak counter was reset
    net.run(200);
    CHECK(net.chatFrom(1, 0) == SimNet::numbered(2));
}

TEST(send_persistent_failure_is_reported_as_local_not_remote_and_can_be_reset) {
    // sendto() never succeeds. After max_consecutive_send_failures the engine reports LOCAL_SEND_FAILURE (NOT PEER_UNREACHABLE),
    // DELIVERY_FAILED for the stream, refuses new sends. After the socket works again, resetPeerSession() restores service.
    EngineConfig cfg = legacyConfig(); cfg.max_consecutive_send_failures = 5;
    SimNet net(2, cfg);
    bool blocked = true;
    net.local_send_status = [&](const Meta& m) { return (blocked && m.from == 0) ? SendStatus::TEMPORARY_FAILURE : SendStatus::OK; };
    net.chatMany(0, 1, 3);
    net.run(200);
    CHECK(net.nodes[0]->hasError(ErrorCode::LOCAL_SEND_FAILURE));
    CHECK(net.nodes[0]->hasError(ErrorCode::DELIVERY_FAILED));
    CHECK(!net.nodes[0]->hasError(ErrorCode::PEER_UNREACHABLE));
    PeerStatistics a; net.eng(0).getPeerStatistics(SimNet::idOf(1), a);
    CHECK(a.unreachable); CHECK(a.local_failure);
    CHECK(net.chat(0, 1, "x") == SendResult::PEER_UNREACHABLE);
    blocked = false;
    CHECK(net.eng(0).resetPeerSession(SimNet::idOf(1), net.incarnationOf(1)));
    net.eng(0).getPeerStatistics(SimNet::idOf(1), a); CHECK(!a.unreachable); CHECK(!a.local_failure);
    CHECK(net.chat(0, 1, "again") == SendResult::OK);
    net.run(200);
    CHECK(net.chatFrom(1, 0) == std::vector<std::string>({"again"}));
}

TEST(send_permanent_failure_is_reported_immediately) {
    SimNet net(2);
    net.local_send_status = [](const Meta& m) { return m.from == 0 ? SendStatus::PERMANENT_FAILURE : SendStatus::OK; };
    CHECK(net.chat(0, 1, "x") == SendResult::OK);                                // queued; the failure is reported through the callback
    CHECK(net.nodes[0]->hasError(ErrorCode::LOCAL_SEND_FAILURE));
    PeerStatistics a; net.eng(0).getPeerStatistics(SimNet::idOf(1), a); CHECK(a.local_failure);
    CHECK_EQ(net.countWire([](const Meta& m) { return !m.local_failed; }), 0);   // nothing ever reached the network
}

TEST(send_remote_loss_is_reported_as_peer_unreachable_not_local) {
    EngineConfig cfg = legacyConfig(); cfg.max_retransmissions = 3; cfg.rtt.initial_rto_ms = 40; cfg.rtt.min_rto_ms = 20; cfg.rtt.max_rto_ms = 160;
    SimNet net(2, cfg);
    net.filter = [](const Meta& m) { Fate f; f.drop = m.isData(); return f; };   // the network loses everything
    net.chat(0, 1, "x");
    net.run(3000);
    CHECK(net.nodes[0]->hasError(ErrorCode::PEER_UNREACHABLE));
    CHECK(!net.nodes[0]->hasError(ErrorCode::LOCAL_SEND_FAILURE));
    PeerStatistics a; net.eng(0).getPeerStatistics(SimNet::idOf(1), a);
    CHECK(a.unreachable); CHECK(!a.local_failure); CHECK_EQ(a.local_send_failures, 0);
}

TEST(send_unreliable_reports_failure_and_never_retries) {
    Standalone s;
    PeerIdentity p = SimNet::idOf(2);
    s.status_hook = []() { return SendStatus::TEMPORARY_FAILURE; };
    CHECK(s.engine->sendUnreliable(p, STREAM_CONTROL, HEARTBEAT, std::vector<uint8_t>()) == SendResult::LOCAL_SEND_ERROR);
    for (int ms = 0; ms < 500; ms += 20) s.engine->handleTimeouts(at(ms));
    CHECK_EQ(s.sent.size(), 1);                                                  // fire-and-forget: not retried
    s.status_hook = []() { return SendStatus::OK; };
    CHECK(s.engine->sendUnreliable(p, STREAM_CONTROL, HEARTBEAT, std::vector<uint8_t>()) == SendResult::OK);
}

TEST(send_failed_ack_is_retried_so_the_sender_does_not_need_to_retransmit) {
    SimNet net(2);
    bool failed = false;
    net.local_send_status = [&failed](const Meta& m) {
        if (m.from == 1 && m.isAck() && !failed) { failed = true; return SendStatus::TEMPORARY_FAILURE; }
        return SendStatus::OK;
    };
    net.chat(0, 1, "msg-0");
    net.run(100);
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), STREAM_CHAT), 0);
    PeerStatistics a, b; net.eng(0).getPeerStatistics(SimNet::idOf(1), a); net.eng(1).getPeerStatistics(SimNet::idOf(0), b);
    CHECK_EQ(a.retransmissions, 0); CHECK_EQ(b.local_send_failures, 1); CHECK_EQ(b.acks_sent, 2); CHECK_EQ(b.delayed_acks_sent, 1);
}

TEST(send_failed_retransmission_returns_its_retransmit_budget) {
    // The network loses the first copy; the timer retransmission then fails locally 5 times. With max_retransmissions = 2
    // the packet must still be delivered: local failures must not consume the remote-loss budget.
    EngineConfig cfg = legacyConfig(); cfg.max_retransmissions = 2; cfg.rtt.initial_rto_ms = 100; cfg.rtt.min_rto_ms = 50;
    SimNet net(2, cfg);
    bool first_lost = false;
    net.filter = [&first_lost](const Meta& m) { Fate f; if (m.isData() && !first_lost) { f.drop = true; first_lost = true; } return f; };
    int failures_left = 5;
    net.local_send_status = [&](const Meta& m) {
        if (m.from == 0 && m.isData() && m.isRetx() && failures_left > 0) { failures_left--; return SendStatus::TEMPORARY_FAILURE; }
        return SendStatus::OK;
    };
    net.chat(0, 1, "msg-0");
    net.run(2000);
    CHECK(net.chatFrom(1, 0) == SimNet::numbered(1));
    PeerStatistics a; net.eng(0).getPeerStatistics(SimNet::idOf(1), a);
    CHECK(!a.unreachable); CHECK_EQ(a.local_send_failures, 5);
}

TEST(send_callbacks_run_outside_the_engine_lock) {
    // The send callback queries the engine and the deliver callback sends a reply: both re-enter the engine.
    // With a lock held during callbacks this would deadlock.
    std::unique_ptr<ReliabilityEngine> engine;
    std::vector<std::vector<uint8_t>> sent;
    PeerIdentity peer = SimNet::idOf(1);
    engine.reset(new ReliabilityEngine(
        legacyConfig(),
        [&](const PeerIdentity& to, const std::vector<uint8_t>& d) {
            sent.push_back(d);
            PeerStatistics st; engine->getPeerStatistics(to, st); engine->getPendingPackets(to, STREAM_CHAT);
            return SendStatus::OK;
        },
        [&](const PeerIdentity& from, const Packet&, bool reliable) {
            if (reliable) engine->sendReliable(from, STREAM_CHAT, CHAT_MSG, bytesOf("echo"), 0, at(0));
        }));
    engine->registerPeer(peer, 1);
    std::vector<uint8_t> d = plainPacket(CHAT_MSG, F_RELIABLE, STREAM_CHAT, 1, 0, bytesOf("hello"));
    CHECK(engine->processIncomingDatagram(peer, d.data(), d.size(), at(0)) == DecodeStatus::OK);
    CHECK_EQ(sent.size(), 2);                                                    // the ACK and the echo
    engine->stop();
}

#include <atomic>
#include <condition_variable>
#include <deque>
#include <mutex>
#include <thread>

TEST(threading_two_engines_with_concurrent_calls_smoke) {
    // Real threads and real clock: per engine one receive thread, one timer thread, plus the main thread sending and a
    // monitor thread reading statistics. 10% of the datagrams are lost. All 300 messages must arrive once and in order.
    // (Also run under ThreadSanitizer by hand: see README.)
    struct Link { std::mutex m; std::condition_variable cv; std::deque<std::vector<uint8_t>> q; };
    Link to_a, to_b;
    std::atomic<bool> stop{false};
    std::mutex rng_mutex; std::mt19937 rng(5);
    std::mutex got_mutex; std::vector<std::string> got_b;
    const PeerIdentity id_a = SimNet::idOf(0), id_b = SimNet::idOf(1);
    auto lost = [&]() { std::lock_guard<std::mutex> g(rng_mutex); return rng() % 100 < 10; };
    auto push = [&](Link& l, const std::vector<uint8_t>& d) {
        if (lost()) return;
        std::lock_guard<std::mutex> g(l.m); l.q.push_back(d); l.cv.notify_one();
    };
    EngineConfig ca = productionConfig(); ca.local_incarnation = 11; ca.rtt.initial_rto_ms = 60; ca.rtt.min_rto_ms = 30;
    EngineConfig cb = productionConfig(); cb.local_incarnation = 22; cb.rtt.initial_rto_ms = 60; cb.rtt.min_rto_ms = 30;
    ReliabilityEngine a(ca, [&](const PeerIdentity&, const std::vector<uint8_t>& d) { push(to_b, d); return SendStatus::OK; },
                        [](const PeerIdentity&, const Packet&, bool) {});
    ReliabilityEngine b(cb, [&](const PeerIdentity&, const std::vector<uint8_t>& d) { push(to_a, d); return SendStatus::OK; },
                        [&](const PeerIdentity&, const Packet& p, bool reliable) {
                            if (reliable) { std::lock_guard<std::mutex> g(got_mutex); got_b.push_back(decodeText(p.payload)); }
                        });
    a.registerPeer(id_b, 22); b.registerPeer(id_a, 11);
    auto rx = [&](ReliabilityEngine& e, Link& l, PeerIdentity from) {
        while (!stop) {
            std::vector<uint8_t> d;
            { std::unique_lock<std::mutex> lk(l.m);
              l.cv.wait_for(lk, std::chrono::milliseconds(5), [&] { return !l.q.empty() || stop; });
              if (l.q.empty()) continue;
              d = std::move(l.q.front()); l.q.pop_front(); }
            e.processIncomingDatagram(from, d.data(), d.size());
        }
    };
    auto timer = [&](ReliabilityEngine& e) { while (!stop) { e.handleTimeouts(); std::this_thread::sleep_for(std::chrono::milliseconds(5)); } };
    std::thread rx_a(rx, std::ref(a), std::ref(to_a), id_b), rx_b(rx, std::ref(b), std::ref(to_b), id_a);
    std::thread t_a(timer, std::ref(a)), t_b(timer, std::ref(b));
    std::thread monitor([&]() { PeerStatistics st; while (!stop) { a.getPeerStatistics(id_b, st); a.getPendingPackets(id_b, STREAM_CHAT); b.getPeerStatistics(id_a, st); std::this_thread::sleep_for(std::chrono::milliseconds(1)); } });
    for (int i = 0; i < 300; i++) while (a.sendReliable(id_b, STREAM_CHAT, CHAT_MSG, bytesOf("msg-" + std::to_string(i))) == SendResult::BACKLOG_FULL) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    for (int waited = 0; waited < 20000; waited += 20) {
        { std::lock_guard<std::mutex> g(got_mutex); if (got_b.size() >= 300) break; }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    stop = true;
    rx_a.join(); rx_b.join(); t_a.join(); t_b.join(); monitor.join();
    std::lock_guard<std::mutex> g(got_mutex);
    CHECK(got_b == SimNet::numbered(300));
}

// ============================================================================ ISSUE 4: authentication and forged packets
TEST(auth_normal_communication_and_wire_format) {
    SimNet net(2, authConfig());
    net.chatMany(0, 1, 10);
    net.run(100);
    CHECK(net.chatFrom(1, 0) == SimNet::numbered(10));
    CHECK_EQ(net.eng(1).getEngineStatistics().auth_failures, 0); CHECK_EQ(net.eng(0).getEngineStatistics().auth_failures, 0);
    for (const auto& d : net.captured) {
        CHECK((d[0] & F_AUTH) != 0);
        CHECK_EQ(d.size(), HEADER_SIZE + ((d[4] << 8) | d[5]) + AUTH_TAG_SIZE);     // payload + 8-byte tag
    }
    CHECK(net.eng(0).sendUnreliable(SimNet::idOf(1), STREAM_CONTROL, HEARTBEAT, std::vector<uint8_t>()) == SendResult::OK);
    net.run(20);
    int heartbeats = 0; for (const Received& r : net.nodes[1]->got) if (!r.reliable && r.type == HEARTBEAT) heartbeats++;
    CHECK_EQ(heartbeats, 1);                                                       // control traffic uses the control key
}

TEST(auth_forged_modified_and_wrongkey_acks_are_rejected) {
    // A has 3 unacknowledged packets (everything from B is lost). Attacks against A, all without the group key:
    //  (a) a plain forged ACK(3)  (b) an ACK tagged with a wrong group key  (c) an authentic ACK whose ack field is
    //  changed and whose CRC is recomputed. Then the authentic, untouched ACK is accepted.
    SimNet net(2, authConfig());
    net.filter = [](const Meta& m) { Fate f; f.drop = (m.from == 1); return f; };
    net.chatMany(0, 1, 3);
    net.run(20);
    int ack_index = net.findWire([](const Meta& m) { return m.isAck() && m.from == 1; });
    CHECK(ack_index >= 0);
    std::vector<uint8_t> authentic = net.rawAt(ack_index);                    // ACK(1) really produced by B
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), STREAM_CHAT), 3);
    PeerIdentity b = SimNet::idOf(1);
    CHECK(net.inject(0, 1, plainPacket(DATA_ACK, 0, STREAM_CHAT, 0, 3, SackBitmap(0).encode())) == DecodeStatus::AUTH_REQUIRED);
    std::vector<uint8_t> wrong = deriveSessionKey(deriveGroupKey("wrong passphrase"), net.incarnationOf(1), net.incarnationOf(0));
    CHECK(net.inject(0, 1, authPacket(DATA_ACK, 0, STREAM_CHAT, 0, 3, SackBitmap(0).encode(), wrong)) == DecodeStatus::AUTH_FAILED);
    CHECK(net.inject(0, 1, withAck(authentic, 3)) == DecodeStatus::AUTH_FAILED);
    CHECK_EQ(net.eng(0).getPendingPackets(b, STREAM_CHAT), 3);                     // nothing was released
    CHECK_EQ(net.eng(0).getEngineStatistics().auth_failures, 3);
    CHECK(net.nodes[0]->hasError(ErrorCode::AUTH_FAILED));
    CHECK(net.inject(0, 1, authentic) == DecodeStatus::OK);
    CHECK_EQ(net.eng(0).getPendingPackets(b, STREAM_CHAT), 2);                     // the genuine ACK(1) works
}

TEST(auth_forged_and_modified_data_packets_are_rejected) {
    SimNet net(2, authConfig());
    net.chat(0, 1, "genuine");
    net.run(50);
    std::vector<uint8_t> data = net.rawAt(net.findWire([](const Meta& m) { return m.isData(); }));
    PeerIdentity a = SimNet::idOf(0);
    net.nodes[1]->got.clear();
    // modified payload with recomputed CRC (the attacker can do that)
    CHECK(net.inject(1, 0, tamper(data, HEADER_SIZE, 0x01, true)) == DecodeStatus::AUTH_FAILED);
    // modified header field (seq) with recomputed CRC
    CHECK(net.inject(1, 0, tamper(data, 11, 0x01, true)) == DecodeStatus::AUTH_FAILED);
    // modified payload with the old CRC
    CHECK(net.inject(1, 0, tamper(data, HEADER_SIZE, 0x01, false)) == DecodeStatus::CRC_MISMATCH);
    // forged data without any tag / with the wrong key
    CHECK(net.inject(1, 0, plainPacket(CHAT_MSG, F_RELIABLE, STREAM_CHAT, 2, 0, bytesOf("evil"))) == DecodeStatus::AUTH_REQUIRED);
    CHECK(net.inject(1, 0, authPacket(CHAT_MSG, F_RELIABLE, STREAM_CHAT, 2, 0, bytesOf("evil"), deriveGroupKey("nope"))) == DecodeStatus::AUTH_FAILED);
    CHECK_EQ(net.nodes[1]->got.size(), 0);
    PeerStatistics b; net.eng(1).getPeerStatistics(a, b);
    CHECK_EQ(b.packets_delivered, 1);                                              // only the genuine packet ever counted
}

TEST(auth_not_enabled_crc_alone_does_not_stop_a_forged_ack_documented_limitation) {
    // WITHOUT a group key the same forgery succeeds: CRC-16 only detects accidental corruption.
    // This test documents the limitation and the reason authentication exists.
    SimNet net(2, legacyConfig());
    net.filter = [](const Meta& m) { Fate f; f.drop = (m.from == 1); return f; };
    net.chatMany(0, 1, 3);
    net.run(20);
    std::vector<uint8_t> authentic = net.rawAt(net.findWire([](const Meta& m) { return m.isAck() && m.from == 1; }));
    CHECK(net.inject(0, 1, withAck(authentic, 3)) == DecodeStatus::OK);            // accepted!
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), STREAM_CHAT), 0);        // A believes B received everything
}

TEST(auth_replay_of_authentic_old_session_packets_fails_the_tag_check) {
    // The session key depends on both incarnations, so even a perfectly authentic datagram of an earlier session does
    // not verify after a restart (no probability involved, unlike the sequence-number protection).
    EngineConfig cfg = productionConfig(); cfg.group_key = testKey();
    SimNet net(2, cfg);
    net.chatMany(0, 1, 3);
    net.run(200);
    std::vector<uint8_t> old_data = net.rawAt(net.findWire([](const Meta& m) { return m.isData() && m.from == 0; }));
    std::vector<uint8_t> old_ack = net.rawAt(net.findWire([](const Meta& m) { return m.isAck() && m.from == 1; }));
    net.restartNode(1);
    net.eng(0).registerPeer(SimNet::idOf(1), net.incarnationOf(1));
    net.nodes[1]->got.clear();
    net.chat(0, 1, "NEW-0");
    net.run(200);
    CHECK(net.chatFrom(1, 0) == std::vector<std::string>({"NEW-0"}));
    CHECK(net.inject(1, 0, old_data) == DecodeStatus::AUTH_FAILED);
    CHECK(net.inject(0, 1, old_ack) == DecodeStatus::AUTH_FAILED);
    CHECK_EQ(net.chatFrom(1, 0).size(), 1);
}

TEST(auth_replay_inside_a_session_is_harmless) {
    // Authentic datagrams replayed inside the same session: duplicate data is not delivered again, an old ACK changes nothing.
    SimNet net(2, authConfig());
    net.chatMany(0, 1, 100);
    net.run(400);
    CHECK(net.chatFrom(1, 0) == SimNet::numbered(100));
    std::vector<uint8_t> first_data = net.rawAt(net.findWire([](const Meta& m) { return m.isData(); }));
    std::vector<uint8_t> recent_data = net.rawAt(net.findWire([](const Meta& m) { return m.isData() && m.seq == 95; }));
    std::vector<uint8_t> first_ack = net.rawAt(net.findWire([](const Meta& m) { return m.isAck(); }));
    CHECK(net.inject(1, 0, first_data) == DecodeStatus::OK);                         // authentic, but 99 packets old
    CHECK(net.inject(1, 0, recent_data) == DecodeStatus::OK);                        // authentic duplicate
    CHECK(net.inject(0, 1, first_ack) == DecodeStatus::OK);
    CHECK_EQ(net.chatFrom(1, 0).size(), 100);
    PeerStatistics a, b; net.eng(0).getPeerStatistics(SimNet::idOf(1), a); net.eng(1).getPeerStatistics(SimNet::idOf(0), b);
    CHECK(b.stale_drops >= 1); CHECK(b.duplicates_received >= 1); CHECK(a.stale_acks >= 1);
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), STREAM_CHAT), 0);
}

TEST(auth_unregistered_senders_and_control_traffic) {
    EngineConfig cfg = legacyConfig(); cfg.group_key = testKey();
    Standalone s(cfg);
    PeerIdentity stranger = SimNet::idOf(5);
    std::vector<uint8_t> control = deriveControlKey(testKey());
    // unreliable control packet with the right (control) key from an unknown endpoint: accepted, passed to membership
    CHECK(feed(s, stranger, authPacket(HEARTBEAT, 0, STREAM_CONTROL, 0, 0, std::vector<uint8_t>(), control)) == DecodeStatus::OK);
    CHECK_EQ(s.delivered.size(), 1); CHECK(!s.delivered[0].reliable);
    // wrong group key / no tag: rejected
    CHECK(feed(s, stranger, authPacket(HEARTBEAT, 0, STREAM_CONTROL, 0, 0, std::vector<uint8_t>(), deriveControlKey(deriveGroupKey("x")))) == DecodeStatus::AUTH_FAILED);
    CHECK(feed(s, stranger, plainPacket(HEARTBEAT, 0, STREAM_CONTROL, 0, 0, std::vector<uint8_t>())) == DecodeStatus::AUTH_REQUIRED);
    // reliable data from an unregistered endpoint creates no state and is not delivered, whatever its tag
    CHECK(feed(s, stranger, authPacket(CHAT_MSG, F_RELIABLE, STREAM_CHAT, 1, 0, bytesOf("hi"), control)) == DecodeStatus::OK);
    CHECK_EQ(s.delivered.size(), 1);
    CHECK_EQ(s.engine->getEngineStatistics().unknown_peer_drops, 1);
    CHECK_EQ(s.engine->peerCount(), 0);
    CHECK_EQ(s.sent.size(), 0);
}

TEST(auth_key_mismatch_and_misconfiguration) {
    EngineConfig ca = legacyConfig(); ca.group_key = deriveGroupKey("group one");
    EngineConfig cb = legacyConfig(); cb.group_key = deriveGroupKey("group two");
    Standalone a(ca), b(cb), plain(legacyConfig());
    PeerIdentity pa = SimNet::idOf(0), pb = SimNet::idOf(1);
    a.engine->registerPeer(pb, 1); b.engine->registerPeer(pa, 1);
    CHECK(a.engine->sendReliable(pb, STREAM_CHAT, CHAT_MSG, bytesOf("secret")) == SendResult::OK);
    CHECK_EQ(a.sent.size(), 1);
    CHECK(feed(b, pa, a.sent[0]) == DecodeStatus::AUTH_FAILED);                      // different passphrases: no communication
    CHECK_EQ(b.delivered.size(), 0); CHECK_EQ(b.sent.size(), 0);
    plain.engine->registerPeer(pa, 1);
    CHECK(feed(plain, pa, a.sent[0]) == DecodeStatus::AUTH_FAILED);                  // no key configured: a tag cannot be verified
    CHECK(feed(a, pb, plainPacket(CHAT_MSG, F_RELIABLE, STREAM_CHAT, 1, 0, bytesOf("x"))) == DecodeStatus::AUTH_REQUIRED);
    CHECK_EQ(b.engine->getEngineStatistics().auth_failures, 1);
}

TEST(auth_tag_tampering_and_encryption_flag) {
    EngineConfig cfg = legacyConfig(); cfg.group_key = testKey(); cfg.local_incarnation = 7;
    Standalone s(cfg);
    PeerIdentity p = SimNet::idOf(1);
    s.engine->registerPeer(p, 9);
    std::vector<uint8_t> key = deriveSessionKey(testKey(), 9, 7);                    // peer -> us
    std::vector<uint8_t> good = authPacket(CHAT_MSG, F_RELIABLE, STREAM_CHAT, 1, 0, bytesOf("ok"), key);
    std::vector<uint8_t> truncated(good.begin(), good.end() - 1);
    CHECK(feed(s, p, truncated) == DecodeStatus::LENGTH_MISMATCH);
    CHECK(feed(s, p, tamper(good, good.size() - 1, 0x80, false)) == DecodeStatus::CRC_MISMATCH);   // cheap CRC check first
    CHECK(feed(s, p, tamper(good, good.size() - 1, 0x80, true)) == DecodeStatus::AUTH_FAILED);     // CRC fixed, tag wrong
    std::vector<uint8_t> stripped = good; stripped[0] &= static_cast<uint8_t>(~F_AUTH);            // pretend there is no tag
    CHECK(feed(s, p, fixCrc(stripped)) == DecodeStatus::LENGTH_MISMATCH);
    CHECK(feed(s, p, authPacket(CHAT_MSG, F_RELIABLE | F_ENC, STREAM_CHAT, 1, 0, bytesOf("ok"), key)) == DecodeStatus::INVALID_FLAGS);
    CHECK_EQ(s.delivered.size(), 0);
    CHECK(feed(s, p, good) == DecodeStatus::OK);
    CHECK_EQ(s.delivered.size(), 1);
    CHECK(s.engine->sendReliable(p, STREAM_CHAT, CHAT_MSG, bytesOf("x"), F_ENC) == SendResult::INVALID_ARGUMENT);   // ENC does not exist
    CHECK(s.engine->sendReliable(p, STREAM_CHAT, CHAT_MSG, bytesOf("x"), F_AUTH) == SendResult::INVALID_ARGUMENT);  // set by the engine only
}

TEST(auth_limitation_a_group_member_can_impersonate_another_member) {
    // The group key is shared: someone who knows it (and the public incarnations from JOIN) can forge packets. This test
    // documents that limitation: per-peer public-key signatures would be needed to prevent it.
    SimNet net(2, authConfig());
    net.filter = [](const Meta& m) { Fate f; f.drop = (m.from == 1); return f; };
    net.chatMany(0, 1, 2);
    std::vector<uint8_t> insider_key = deriveSessionKey(testKey(), net.incarnationOf(1), net.incarnationOf(0));
    CHECK(net.inject(0, 1, authPacket(DATA_ACK, 0, STREAM_CHAT, 0, 2, SackBitmap(0).encode(), insider_key)) == DecodeStatus::OK);
    CHECK_EQ(net.eng(0).getPendingPackets(SimNet::idOf(1), STREAM_CHAT), 0);
}


static std::string toHex(const std::vector<uint8_t>& v) {
    static const char* digits = "0123456789abcdef";
    std::string out;
    for (uint8_t b : v) { out += digits[b >> 4]; out += digits[b & 15]; }
    return out;
}

TEST(spec_test_vectors_in_protocol_spec_md_match_the_implementation) {
    // These exact values are printed in protocol_spec.md section 9 so every member can check an independent implementation.
    CHECK_EQ(deriveInitialSequence(1, 2, 1), 0x0072a247u);
    CHECK_EQ(deriveInitialSequence(2, 1, 1), 0x47c937ccu);
    CHECK_EQ(deriveInitialSequence(0xAABBCCDDu, 0x11223344u, 16), 0x41ede55du);
    std::vector<uint8_t> d;
    CHECK(encodePacket(CHAT_MSG, F_RELIABLE, 1, 5, 0, bytesOf("hello"), d));
    CHECK(toHex(d) == "a007000100055d42000000050000000068656c6c6f");
    std::vector<uint8_t> key(32);
    for (int i = 0; i < 32; i++) key[i] = static_cast<uint8_t>(i);
    d = authPacket(CHAT_MSG, F_RELIABLE, 1, 5, 0, bytesOf("hello"), key);
    CHECK(toHex(d) == "a10700010005ad27000000050000000068656c6c6f2a6100ffa1ca8460");
    CHECK(toHex(deriveSessionKey(key, 1, 2)) == "e04bc45b4148040c76ab3ef5adfdd0392c9adfb1b193c32940cdb4528412a52c");
    CHECK(toHex(deriveControlKey(key)) == "9f3c2e94717024d0af162f2c08b6acfc4e4b4c374d84059512bd5d5d9234941c");
    CHECK(encodePacket(DATA_ACK, 0, 1, 0, 100, SackBitmap(0xA).encode(), d));
    CHECK(toHex(d) == "800800010004b6bd00000000000000640000000a");
    CHECK(encodePacket(HEARTBEAT, 0, 0, 0, 0, nullptr, 0, d));
    CHECK(toHex(d) == "800600000000b4100000000000000000");
}

// ============================================================================ runner
int main() {
    int failed_tests = 0;
    for (const TestCase& t : registry()) {
        int before = g_failures;
        std::printf("[ RUN  ] %s\n", t.name);
        t.fn();
        if (g_failures == before) std::printf("[  OK  ] %s\n", t.name);
        else { std::printf("[ FAIL ] %s\n", t.name); failed_tests++; }
    }
    std::printf("\n%d tests, %d checks, %d failed checks, %d failed tests\n", static_cast<int>(registry().size()),
                g_checks, g_failures, failed_tests);
    return failed_tests == 0 ? 0 : 1;
}
