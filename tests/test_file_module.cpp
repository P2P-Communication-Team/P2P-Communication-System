#include "storage/file_module.hpp"

#include <algorithm>
#include <cassert>
#include <fstream>
#include <iostream>

int main() {
    using namespace p2p;
    using namespace p2p::storage;
    const auto root=std::filesystem::temp_directory_path()/"p2p-file-module-test";
    std::filesystem::remove_all(root); std::filesystem::create_directories(root);
    const auto source=root/"source.bin";
    {
        std::ofstream out(source,std::ios::binary);
        for(size_t i=0;i<2*1024*1024;++i) out.put(static_cast<char>((i*31u+7u)&255u));
    }
    FileCatalog catalog(1,root/"chunks");
    std::vector<chat::PeerView> peers{{2,{0x7f000001u,32002}},{3,{0x7f000001u,32003}}};
    struct Sent { PeerIdentity peer; uint16_t stream; uint8_t type,flags; std::vector<uint8_t> payload; };
    std::vector<Sent> sent;
    files::FileModule module(catalog,1,[&]{return peers;},
        [&](const PeerIdentity& peer,uint16_t stream,uint8_t type,const std::vector<uint8_t>& payload,uint8_t flags){sent.push_back({peer,stream,type,flags,payload});return SendResult::OK;},
        [](const PeerIdentity&,uint16_t){},[](const std::string&){},root/"chunks");
    const std::string result=module.share(source.string());
    assert(result.find("shared source.bin")!=std::string::npos);
    auto metas=catalog.get_all_files(); assert(metas.size()==1);
    const auto& meta=metas.front();
    assert(meta.chunk_size==65536 && meta.total_chunks==32 && meta.chunk_hashes.size()==32);
    uint32_t id=(uint32_t(meta.file_id[0])<<24)|(uint32_t(meta.file_id[1])<<16)|(uint32_t(meta.file_id[2])<<8)|meta.file_id[3];
    std::vector<PeerCandidate> placement{{1,"",0},{2,"",0},{3,"",0},{4,"",0}};
    const auto targets_a=ReplicaPlacer::select_targets("same-file",7,1,placement,2);
    const auto targets_b=ReplicaPlacer::select_targets("same-file",7,4,placement,2);
    assert(targets_a.size()==2 && targets_b.size()==2);
    assert(targets_a[0].peer_id==targets_b[0].peer_id && targets_a[1].peer_id==targets_b[1].peer_id);
    ChunkHave withdraw{id,7,{0}}, decoded_withdraw{};
    assert(decode(encode(withdraw),decoded_withdraw));
    assert(decoded_withdraw.file_id==id && decoded_withdraw.first_chunk==7 && !decoded_withdraw.get(0));
    size_t stores=0;
    for(const auto& frame:sent) if(frame.type==CHUNK_STORE && frame.stream==STREAM_FILE_META) ++stores;
    assert(stores>=meta.total_chunks);

    sent.clear();
    Packet req{}; req.header.msg_type=CHUNK_REQ; req.header.stream_id=STREAM_FILE_BASE;
    req.payload=encode(ChunkRef{id,0});
    module.onPacket(peers[0].endpoint,req);
    size_t data_frames=0; uint32_t expected_offset=0; bool saw_fin=false;
    for(const auto& frame:sent) if(frame.type==CHUNK_DATA) {
        ++data_frames; assert(frame.stream==STREAM_FILE_BASE);
        assert(frame.payload.size()<=44+948);
        const uint32_t offset=(uint32_t(frame.payload[8])<<24)|(uint32_t(frame.payload[9])<<16)|(uint32_t(frame.payload[10])<<8)|frame.payload[11];
        assert(offset==expected_offset); expected_offset+=static_cast<uint32_t>(frame.payload.size()-44);
        assert(HEADER_SIZE+frame.payload.size()+AUTH_TAG_SIZE<=1024);
        saw_fin=(frame.flags&F_FIN)!=0;
    }
    assert(data_frames>1 && expected_offset==65536 && saw_fin);

    module.setFileKey("file-test-key");
    sent.clear(); module.onPacket(peers[0].endpoint,req);
    FileCatalog receiver_catalog(2,root/"receiver");
    files::FileModule receiver(receiver_catalog,2,[&]{return std::vector<chat::PeerView>{{1,{0x7f000001u,32002}}};},
        [](const PeerIdentity&,uint16_t,uint8_t,const std::vector<uint8_t>&,uint8_t){return SendResult::OK;},
        [](const PeerIdentity&,uint16_t){},[](const std::string&){},root/"receiver");
    receiver.setFileKey("file-test-key");
    FileManifest manifest; manifest.file_id=id; manifest.file_size=meta.file_size; manifest.chunk_size=0;
    manifest.name=meta.filename; std::copy(meta.file_id.begin(),meta.file_id.end(),manifest.sha256);
    Packet announce; announce.header.msg_type=FILE_MANIFEST; announce.payload=encode(manifest);
    receiver.onPacket(peers[0].endpoint,announce);
    for(const auto& frame:sent) if(frame.type==CHUNK_DATA) {
        Packet data; data.header.msg_type=frame.type; data.header.flags=frame.flags; data.header.stream_id=frame.stream; data.payload=frame.payload;
        receiver.onPacket(peers[0].endpoint,data);
    }
    assert(receiver.stats().find("chunks_received=1")!=std::string::npos);
    std::filesystem::remove_all(root);
    std::cout<<"file module tests: 64 KiB chunks, hashes, HRW placements, <=1024-byte reliable slices passed\n";
}
