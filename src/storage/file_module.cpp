#include "file_module.hpp"

#include "console.hpp"

#include <algorithm>
#include <array>
#include <charconv>
#include <fstream>
#include <iomanip>
#include <sstream>

namespace p2p::files {
using namespace p2p::storage;

namespace {
// 44 bytes of chunk identity/hash + protocol header + optional HMAC fit under 1024 bytes.
constexpr size_t kSlice = 950;
constexpr size_t kMaxSources = 4;

void put32(std::vector<uint8_t>& out, uint32_t v) {
    out.push_back(static_cast<uint8_t>(v >> 24)); out.push_back(static_cast<uint8_t>(v >> 16));
    out.push_back(static_cast<uint8_t>(v >> 8)); out.push_back(static_cast<uint8_t>(v));
}
uint32_t get32(const uint8_t* p) {
    return (static_cast<uint32_t>(p[0]) << 24) | (static_cast<uint32_t>(p[1]) << 16) |
           (static_cast<uint32_t>(p[2]) << 8) | p[3];
}
std::string hex_id(uint32_t id) { std::ostringstream s; s << std::hex << std::setw(8) << std::setfill('0') << id; return s.str(); }
}

FileModule::FileModule(FileCatalog& catalog, uint16_t local_id, chat::PeerListFn peers,
                       SendFn send, CancelFn cancel, PrintFn print, std::filesystem::path chunk_root)
    : catalog_(catalog), local_id_(local_id), peers_(std::move(peers)), send_(std::move(send)),
      cancel_(std::move(cancel)), print_(std::move(print)), chunk_root_(std::move(chunk_root)) {
    std::filesystem::create_directories(chunk_root_);
    for (const auto& meta : catalog_.get_all_files()) metadata_[compactId(meta.file_id)] = meta;
}

uint32_t FileModule::compactId(const Sha256Hash& hash) const {
    return (static_cast<uint32_t>(hash[0]) << 24) | (static_cast<uint32_t>(hash[1]) << 16) |
           (static_cast<uint32_t>(hash[2]) << 8) | hash[3];
}
FileMetadata* FileModule::findMeta(uint32_t id) {
    auto it = metadata_.find(id); return it == metadata_.end() ? nullptr : &it->second;
}
const FileMetadata* FileModule::findMeta(uint32_t id) const {
    auto it = metadata_.find(id); return it == metadata_.end() ? nullptr : &it->second;
}
std::filesystem::path FileModule::chunkPath(const Sha256Hash& hash, uint32_t index) const {
    return chunk_root_ / (FileChunker::hash_to_hex(hash) + "_chunk_" + std::to_string(index) + ".bin");
}

std::vector<chat::PeerView> FileModule::activePeers() const { return peers_ ? peers_() : std::vector<chat::PeerView>{}; }

void FileModule::setFileKey(const std::string& key) {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    cipher_ = key.empty() || key == "off" ? nullptr : std::make_shared<chat::crypto::ChatCipher>("FILE:" + key);
}

std::string FileModule::share(const std::string& path) {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    try {
        FileMetadata meta = catalog_.share_file(path);
        const uint32_t id = compactId(meta.file_id);
        {
            std::lock_guard<std::recursive_mutex> lock(mutex_);
            auto it = metadata_.find(id);
            if (it != metadata_.end() && it->second.file_id != meta.file_id) return "file id collision; refusing to advertise";
            metadata_[id] = meta;
        }
        for (const auto& peer : activePeers()) if (peer.peer_id != local_id_) sendManifest(peer.endpoint, meta);
        for (uint32_t i = 0; i < meta.total_chunks; ++i) {
            ChunkHave have{id, i, {1}};
            for (const auto& peer : activePeers()) if (peer.peer_id != local_id_)
                send_(peer.endpoint, STREAM_FILE_META, CHUNK_HAVE, encode(have), 0);
        }
        tick();
        return "shared " + meta.filename + " id=" + hex_id(id) + " chunks=" + std::to_string(meta.total_chunks);
    } catch (const std::exception& e) { return std::string("share failed: ") + e.what(); }
}

void FileModule::sendManifest(const PeerIdentity& peer, const FileMetadata& meta) {
    FileManifest wire;
    wire.file_id = compactId(meta.file_id); wire.file_size = meta.file_size; wire.chunk_size = 0;
    wire.name = meta.filename; std::copy(meta.file_id.begin(), meta.file_id.end(), wire.sha256);
    send_(peer, STREAM_FILE_META, FILE_MANIFEST, encode(wire), 0);
    const auto bits = catalog_.build_local_bitfield(meta.file_id);
    for (uint32_t i=0;i<meta.total_chunks;++i) {
        if (i/8 >= bits.size() || (bits[i/8] & (1u << (i%8))) == 0) continue;
        send_(peer, STREAM_FILE_META, CHUNK_HAVE, encode(ChunkHave{compactId(meta.file_id),i,{1}}), 0);
    }
}

std::string FileModule::listFiles() const {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    std::ostringstream out;
    for (const auto& meta : catalog_.get_all_files()) {
        out << hex_id(compactId(meta.file_id)) << "  " << meta.filename << "  " << meta.file_size
            << " bytes  chunks=" << meta.total_chunks << " holders=" << catalog_.get_file_holders(meta.file_id).size() << '\n';
    }
    return out.str().empty() ? "no known shared files" : out.str();
}

std::string FileModule::startDownload(const std::string& args) {
    std::istringstream in(args); std::string id_text, output;
    in >> id_text; in >> output;
    if (id_text.empty()) return "usage: /download <file_id> [out_path]";
    uint32_t id = 0;
    try { id = static_cast<uint32_t>(std::stoul(id_text, nullptr, 16)); }
    catch (...) { return "invalid file id"; }
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    FileMetadata* meta = findMeta(id);
    if (!meta) return "unknown file id; request /files again";
    auto holders = catalog_.get_file_holders(meta->file_id);
    size_t added_sources = 0;
    for (uint16_t peer_id : holders) {
        if (peer_id == local_id_) continue;
        auto p = activePeers(); auto it = std::find_if(p.begin(), p.end(), [&](const chat::PeerView& v){return v.peer_id == peer_id;});
        if (it == p.end()) continue;
        Download d; d.file_id = id; d.stream = next_stream_++; if (next_stream_ < STREAM_FILE_BASE) next_stream_ = STREAM_FILE_BASE;
        d.peer_id = peer_id; d.peer = it->endpoint; d.output_path = output.empty() ? meta->filename : output;
        d.last_progress = std::chrono::steady_clock::now();
        downloads_.push_back(std::move(d));
        ++added_sources;
        size_t active_for_file = 0; for (const auto& d : downloads_) if (d.file_id == id && d.active && !d.replication) ++active_for_file;
        if (active_for_file >= kMaxSources) break;
    }
    if (added_sources == 0) return "no live holders are available";
    scheduleAll(id);
    return "download started: " + meta->filename + " from " + std::to_string(added_sources) + " source(s)";
}

void FileModule::answerChunkRequest(const PeerIdentity& peer, uint16_t stream, uint32_t id, uint32_t index) {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    FileMetadata* meta = findMeta(id);
    if (!meta || index >= meta->total_chunks) {
        send_(peer, stream, CHUNK_NAK, encode(ChunkNak{id, index, NAK_NO_CHUNK}), 0); return;
    }
    std::ifstream in(chunkPath(meta->file_id, index), std::ios::binary);
    if (!in) { send_(peer, stream, CHUNK_NAK, encode(ChunkNak{id, index, NAK_NO_CHUNK}), 0); return; }
    std::vector<uint8_t> bytes((std::istreambuf_iterator<char>(in)), {});
    if (index >= meta->chunks.size()) return;
    const auto& expected = meta->chunks[index].sha256;
    std::shared_ptr<const chat::crypto::ChatCipher> cipher;
    { std::lock_guard<std::recursive_mutex> lock(mutex_); cipher = cipher_; }
    if (cipher) {
        const std::string encrypted = cipher->seal(std::string(bytes.begin(), bytes.end()), false);
        bytes.assign(encrypted.begin(), encrypted.end());
    }
    for (size_t offset = 0; offset < bytes.size(); offset += kSlice) {
        const size_t count = std::min(kSlice, bytes.size() - offset);
        std::vector<uint8_t> payload; payload.reserve(44 + count);
        put32(payload, id); put32(payload, index); put32(payload, static_cast<uint32_t>(offset));
        payload.insert(payload.end(), expected.begin(), expected.end());
        payload.insert(payload.end(), bytes.begin() + static_cast<std::ptrdiff_t>(offset), bytes.begin() + static_cast<std::ptrdiff_t>(offset + count));
        send_(peer, stream, CHUNK_DATA, payload, offset + count == bytes.size() ? F_FIN : 0);
    }
    ++chunks_sent_;
}

void FileModule::onPacket(const PeerIdentity& from, const Packet& packet) {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    const uint8_t type = packet.header.msg_type;
    if (type == FILE_LIST_REQ) {
        for (const auto& meta : catalog_.get_all_files()) sendManifest(from, meta);
        return;
    }
    if (type == FILE_MANIFEST) {
        FileManifest wire; if (!decode(packet.payload, wire)) return;
        FileMetadata meta; meta.file_size = wire.file_size; meta.chunk_size = wire.chunk_size == 0 ? 65536u : wire.chunk_size;
        meta.total_chunks = wire.chunkCount(); meta.filename = wire.name; std::copy(wire.sha256, wire.sha256 + 32, meta.file_id.begin());
        auto peers = activePeers(); auto owner = std::find_if(peers.begin(), peers.end(), [&](const chat::PeerView& p){ return p.endpoint == from; });
        if (owner == peers.end()) return;
        catalog_.upsert_metadata(meta);
        { std::lock_guard<std::recursive_mutex> lock(mutex_); metadata_[wire.file_id] = std::move(meta); }
        return;
    }
    if (type == CHUNK_HAVE) {
        ChunkHave have; if (!decode(packet.payload, have)) return;
        FileMetadata* meta = findMeta(have.file_id); if (!meta) return;
        auto peers = activePeers(); auto owner = std::find_if(peers.begin(), peers.end(), [&](const chat::PeerView& p){ return p.endpoint == from; });
        if (owner == peers.end()) return;
        std::vector<uint8_t> bits((meta->total_chunks + 7) / 8, 0);
        for (uint32_t i = 0; i < have.bitmap.size() * 8 && have.first_chunk + i < meta->total_chunks; ++i)
            if (have.get(i)) bits[(have.first_chunk + i) / 8] |= static_cast<uint8_t>(1u << ((have.first_chunk + i) % 8));
        catalog_.update_peer_bitfield(meta->file_id, owner->peer_id, bits);
        tick();
        return;
    }
    if (type == CHUNK_STORE || type == CHUNK_REQ) {
        ChunkRef ref; if (!decode(packet.payload, ref)) return;
        if (type == CHUNK_REQ) answerChunkRequest(from, packet.header.stream_id, ref.file_id, ref.chunk_index);
        else {
            Download d; d.file_id = ref.file_id; d.stream = next_stream_++; d.peer = from;
            auto peers = activePeers(); auto source = std::find_if(peers.begin(), peers.end(), [&](const chat::PeerView& p){return p.endpoint == from;});
            d.peer_id = source == peers.end() ? 0 : source->peer_id;
            d.last_progress = std::chrono::steady_clock::now(); d.in_flight.insert(ref.chunk_index); d.replication = true;
            downloads_.push_back(std::move(d));
            send_(from, downloads_.back().stream, CHUNK_REQ, encode(ref), 0);
        }
        return;
    }
    if (type == CHUNK_NAK) {
        ChunkNak nak; if (!decode(packet.payload, nak)) return;
        std::set<uint32_t> affected;
        for (auto& d : downloads_) if (d.peer == from && d.stream == packet.header.stream_id) {affected.insert(d.file_id);cancelSource(d, from, "peer rejected chunk");}
        for(uint32_t id:affected) scheduleAll(id);
        return;
    }
    if (type != CHUNK_DATA || packet.payload.size() < 45) return;
    const auto& p = packet.payload; const uint32_t id = get32(p.data()), index = get32(p.data()+4), offset = get32(p.data()+8);
    Sha256Hash hash{}; std::copy_n(p.begin()+12, 32, hash.begin());
    auto it = std::find_if(incoming_.begin(), incoming_.end(), [&](const IncomingChunk& c){return c.peer == from && c.stream == packet.header.stream_id && c.index == index;});
    if (it == incoming_.end()) { incoming_.push_back(IncomingChunk{from, packet.header.stream_id, id, index, 0, hash, {}}); it = incoming_.end()-1; }
    if (offset != it->next_offset || hash != it->expected_hash) {
        const uint16_t bad_stream = it->stream; incoming_.erase(it); ++hash_failures_;
        for (auto& d:downloads_) if(d.peer==from && d.stream==bad_stream) cancelSource(d, from, "chunk frame integrity failure");
        scheduleAll(id); return;
    }
    it->wire_bytes.insert(it->wire_bytes.end(), p.begin()+44, p.end()); it->next_offset += static_cast<uint32_t>(p.size()-44);
    if ((packet.header.flags & F_FIN) == 0) return;
    auto wire = std::move(it->wire_bytes); incoming_.erase(it);
    std::shared_ptr<const chat::crypto::ChatCipher> cipher; { std::lock_guard<std::recursive_mutex> lock(mutex_); cipher = cipher_; }
    std::vector<uint8_t> plain;
    if (cipher) {
        std::string decrypted; const auto status = cipher->open(std::string(wire.begin(), wire.end()), false, decrypted);
        if (status != chat::crypto::OpenStatus::OK) { ++hash_failures_; return; }
        plain.assign(decrypted.begin(), decrypted.end());
    } else plain = std::move(wire);
    if (!FileChunker::verify_chunk(plain, hash)) {
        ++hash_failures_;
        for (auto& d:downloads_) if(d.peer==from && d.stream==packet.header.stream_id) cancelSource(d,from,"chunk SHA-256 mismatch");
        scheduleAll(id); return;
    }
    FileMetadata* meta = findMeta(id); if (!meta) return;
    std::filesystem::create_directories(chunk_root_);
    { std::ofstream out(chunkPath(meta->file_id, index), std::ios::binary | std::ios::trunc); out.write(reinterpret_cast<const char*>(plain.data()), static_cast<std::streamsize>(plain.size())); if (!out) return; }
    if (meta->chunks.size() < meta->total_chunks) meta->chunks.resize(meta->total_chunks);
    meta->chunks[index] = ChunkInfo{index, static_cast<uint32_t>(plain.size()), hash};
    if (meta->chunk_hashes.size() < meta->total_chunks) meta->chunk_hashes.resize(meta->total_chunks);
    meta->chunk_hashes[index] = hash;
    std::vector<uint8_t> bits((meta->total_chunks+7)/8, 0); bits[index/8] |= static_cast<uint8_t>(1u << (index%8));
    catalog_.upsert_metadata(*meta); catalog_.update_peer_bitfield(meta->file_id, local_id_, bits);
    ++chunks_received_;
    ChunkHave have{id, index, {1}};
    for (const auto& peer : activePeers()) if (peer.peer_id != local_id_) send_(peer.endpoint, STREAM_FILE_META, CHUNK_HAVE, encode(have), 0);
    for (auto& d : downloads_) if (d.file_id == id && d.peer == from && d.stream == packet.header.stream_id) {
        d.in_flight.erase(index); d.last_progress = std::chrono::steady_clock::now();
        if (d.replication && d.in_flight.empty()) d.active = false;
    }
    bool complete = true; for (uint32_t i=0;i<meta->total_chunks;++i) if (meta->chunks.size()<=i || meta->chunks[i].size==0) complete=false;
    if (complete) for (auto& d : downloads_) if (d.file_id == id && !d.replication) d.active = false;
    scheduleAll(id);
    const bool requested_download = std::any_of(downloads_.begin(), downloads_.end(), [&](const Download& d) { return d.file_id == id && !d.replication && !d.output_path.empty(); });
    bool output_verified = false;
    if (requested_download) {
        for (const auto& d : downloads_) if (d.file_id == id && !d.replication && !d.output_path.empty()) {
            std::error_code ec;
            if (std::filesystem::exists(d.output_path, ec) && !ec) {
                try { output_verified = FileChunker::compute_file_sha256(d.output_path) == meta->file_id; }
                catch (...) { output_verified = false; }
            }
            break;
        }
    }
    if (complete && requested_download && !output_verified) {
        const std::string output = [&] { for (const auto& d:downloads_) if(d.file_id==id && !d.replication && !d.output_path.empty()) return d.output_path; return meta->filename; }();
        FileChunker chunker(meta->chunk_size); if (chunker.reassemble_file(*meta, chunk_root_, output) && print_) print_("download complete: " + output);
        else if (print_) print_("whole-file SHA-256 check failed for " + output);
    }
}

std::string FileModule::stats() const {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    return "files=" + std::to_string(catalog_.get_all_files().size()) + " chunks_sent=" + std::to_string(chunks_sent_) +
           " chunks_received=" + std::to_string(chunks_received_) + " failovers=" + std::to_string(failovers_) +
           " hash_failures=" + std::to_string(hash_failures_);
}

void FileModule::schedule(Download& download) { scheduleAll(download.file_id); }

void FileModule::scheduleAll(uint32_t id) {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    FileMetadata* meta = findMeta(id); if (!meta) return;
    std::set<uint32_t> local_chunks;
    for (uint32_t i=0;i<meta->total_chunks;++i) {
        if (std::filesystem::exists(chunkPath(meta->file_id,i))) local_chunks.insert(i);
    }
    for (auto& d:downloads_) {
        if (d.file_id != id || !d.active) continue;
        while (d.in_flight.size() < 4) {
            uint32_t best = UINT32_MAX; size_t best_rarity = SIZE_MAX;
            for(uint32_t i=0;i<meta->total_chunks;++i) {
                if(local_chunks.count(i)) continue;
                bool already=false;
                for(const auto& other:downloads_) if(other.active && other.file_id==id && other.in_flight.count(i)) { already=true; break; }
                if(already) continue;
                auto owners=catalog_.get_chunk_holders(meta->file_id,i);
                if(!owners.count(d.peer_id)) continue;
                size_t rarity=0;
                for(uint16_t owner:owners) if(owner!=local_id_) {
                    auto peers=activePeers();
                    if(std::any_of(peers.begin(),peers.end(),[&](const chat::PeerView& p){return p.peer_id==owner;})) ++rarity;
                }
                if(rarity && rarity<best_rarity) {best=i;best_rarity=rarity;}
            }
            if(best==UINT32_MAX) break;
            ChunkRef req{id,best};
            if(send_(d.peer,d.stream,CHUNK_REQ,encode(req),0)!=SendResult::OK) { cancelSource(d,d.peer,"request queue rejected"); break; }
            d.in_flight.insert(best); d.last_progress=std::chrono::steady_clock::now();
        }
    }
}
void FileModule::cancelSource(Download& d, const PeerIdentity& peer, const std::string& reason) {
    if (!d.active) return;
    d.active = false;
    d.in_flight.clear();
    if (cancel_) cancel_(peer, d.stream);
    ++failovers_;
    if (print_) print_("file transfer failover: " + reason);
}
void FileModule::onPeerGone(uint16_t peer_id) {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    std::set<uint32_t> affected;
    for (auto& d : downloads_) {
        if (d.peer_id == peer_id) { affected.insert(d.file_id); cancelSource(d, d.peer, "peer left"); }
    }
    catalog_.on_peer_disconnected(peer_id);
    for(uint32_t id:affected) scheduleAll(id);
}
void FileModule::onPeerJoined(const PeerIdentity& peer) {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    send_(peer, STREAM_FILE_META, FILE_LIST_REQ, {}, 0);
    for (const auto& meta : catalog_.get_all_files()) sendManifest(peer, meta);
}
void FileModule::onPeerReset(const PeerIdentity& peer) {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    std::set<uint32_t> affected;
    for (auto& d:downloads_) if(d.peer==peer) {affected.insert(d.file_id);cancelSource(d, peer, "peer restarted");}
    for(uint32_t id:affected) scheduleAll(id);
}
void FileModule::onEngineError(const PeerIdentity& peer, uint16_t stream, ErrorCode code) {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    if (code != ErrorCode::DELIVERY_FAILED) return;
    std::set<uint32_t> affected;
    for (auto& d:downloads_) if(d.peer==peer && d.stream==stream) {affected.insert(d.file_id);cancelSource(d, peer, "reliable stream failed");}
    for(uint32_t id:affected) scheduleAll(id);
}
void FileModule::tick() {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    const auto now = std::chrono::steady_clock::now();
    std::set<uint32_t> failed_files;
    for (auto& d:downloads_) if (d.active && !d.in_flight.empty() && now-d.last_progress>std::chrono::seconds(4)) {
        cancelSource(d,d.peer,"source stalled"); failed_files.insert(d.file_id);
    }
    for(uint32_t id:failed_files) scheduleAll(id);
    for (const auto& meta:catalog_.get_all_files()) {
        std::vector<PeerCandidate> candidates;
        auto peers=activePeers();
        for (const auto& p:peers) candidates.push_back({p.peer_id,p.endpoint.toString(),p.endpoint.port});
        candidates.push_back({local_id_,"",0});
        for(uint32_t i=0;i<meta.total_chunks;++i) {
            auto holders=catalog_.get_chunk_holders(meta.file_id,i);
            if (!holders.count(local_id_) || !std::filesystem::exists(chunkPath(meta.file_id,i))) continue;
            auto targets=ReplicaPlacer::select_targets(FileChunker::hash_to_hex(meta.file_id),i,local_id_,candidates,2);
            size_t live_targets=0;
            for(const auto& t:targets) if(holders.count(t.peer_id)) ++live_targets;
            for(const auto& t:targets) if(!holders.count(t.peer_id) && t.peer_id!=local_id_ && live_targets<2) {
                auto peer=std::find_if(peers.begin(),peers.end(),[&](const chat::PeerView& p){return p.peer_id==t.peer_id;});
                if(peer==peers.end()) continue;
                const auto pending=std::make_tuple(compactId(meta.file_id),i,t.peer_id);
                if(!placement_pending_.insert(pending).second) continue;
                send_(peer->endpoint,STREAM_FILE_META,CHUNK_STORE,encode(ChunkRef{compactId(meta.file_id),i}),0);
                ++live_targets;
            }
            // Once two remote replicas are live, avoid retaining every chunk at the origin.
            size_t remote_holders=0; for(uint16_t h:holders) if(h!=local_id_) ++remote_holders;
            if(peers.size()>=2 && remote_holders>=2 && holders.count(local_id_)) {
                std::error_code ec; std::filesystem::remove(chunkPath(meta.file_id,i),ec);
                catalog_.remove_local_chunk(meta.file_id,i);
            }
        }
    }
}

} // namespace p2p::files
