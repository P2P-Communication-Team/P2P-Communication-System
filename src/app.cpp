#include "chat/chat.hpp"
#include "chat/console.hpp"
#include "membership/membership.hpp"
#include "storage/file_catalog.hpp"
#include "storage/file_module.hpp"
#include "transport/net/include/udp_wrapper.h"
#include "transport/reliability/include/reliability_engine.hpp"

#include <arpa/inet.h>
#include <atomic>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <sstream>
#include <thread>

namespace {
std::atomic<bool> running{true};
void stop_signal(int) { running.store(false); }

p2p::PeerIdentity identity(uint32_t ip, uint16_t port) { return {ip, port}; }
}

int main(int argc, char** argv) {
    uint16_t port = p2p::DEFAULT_UDP_PORT;
    std::string bootstrap_ip, key;
    uint16_t bootstrap_port = 0;
    for (int i=1;i<argc;++i) {
        const std::string arg=argv[i];
        if(arg=="--port" && i+1<argc) port=static_cast<uint16_t>(std::stoi(argv[++i]));
        else if(arg=="--bootstrap" && i+1<argc) {
            std::string value=argv[++i]; auto colon=value.rfind(':');
            if(colon==std::string::npos) { std::cerr<<"--bootstrap requires ip:port\n"; return 2; }
            bootstrap_ip=value.substr(0,colon); bootstrap_port=static_cast<uint16_t>(std::stoi(value.substr(colon+1)));
        } else if(arg=="--key" && i+1<argc) key=argv[++i];
        else if(arg=="--help") { std::cout<<"usage: p2p_node [--port PORT] [--bootstrap IP:PORT] [--key PASSPHRASE]\n"; return 0; }
    }
    if(key.empty()) { const char* env=std::getenv("P2P_CHAT_KEY"); if(env) key=env; }
    std::signal(SIGINT,stop_signal); std::signal(SIGTERM,stop_signal);

    if(udp_startup()!=UDP_OK) { std::cerr<<"UDP startup failed\n"; return 1; }
    udp_socket_t* socket=nullptr;
    if(udp_socket_create(&socket,UDP_IPV4)!=UDP_OK) { udp_cleanup(); std::cerr<<"UDP socket creation failed\n"; return 1; }
    udp_endpoint_t local{}; udp_endpoint_any(&local,UDP_IPV4,port);
    if(udp_set_reuse_address(socket,1)!=UDP_OK || udp_set_broadcast(socket,1)!=UDP_OK || udp_socket_bind(socket,&local)!=UDP_OK) {
        std::cerr<<"could not bind UDP port "<<port<<"\n"; udp_socket_destroy(socket); udp_cleanup(); return 1;
    }

    p2p::membership::MembershipManager membership(port, [socket](uint32_t ip,uint16_t dst_port,const std::vector<uint8_t>& bytes) {
        udp_endpoint_t dst{}; if(udp_endpoint_from_ipv4(&dst,ip,dst_port)!=UDP_OK) return false;
        return udp_send_to(socket,bytes.data(),bytes.size(),&dst,nullptr)==UDP_OK;
    });
    p2p::EngineConfig config; config.local_incarnation=membership.local_incarnation();
    p2p::chat::ChatManager* chat_ptr=nullptr;
    p2p::files::FileModule* files_ptr=nullptr;

    auto send_datagram=[socket](const p2p::PeerIdentity& peer,const std::vector<uint8_t>& bytes) {
        udp_endpoint_t dst{}; if(udp_endpoint_from_ipv4(&dst,peer.ip,peer.port)!=UDP_OK) return p2p::SendStatus::PERMANENT_FAILURE;
        const udp_status_t status=udp_send_to(socket,bytes.data(),bytes.size(),&dst,nullptr);
        if(status==UDP_OK) return p2p::SendStatus::OK;
        return udp_status_is_retryable(status) ? p2p::SendStatus::TEMPORARY_FAILURE : p2p::SendStatus::PERMANENT_FAILURE;
    };

    p2p::ReliabilityEngine engine(config,send_datagram,
        [&](const p2p::PeerIdentity& from,const p2p::Packet& packet,bool reliable) {
            if(!reliable) {
                membership.handle_control_packet(packet.header.msg_type,packet.payload.data(),packet.payload.size(),from.ip,from.port);
                return;
            }
            if(packet.header.msg_type==p2p::CHAT_MSG && chat_ptr) chat_ptr->onPacket(from,packet);
            else if(files_ptr) files_ptr->onPacket(from,packet);
        },
        [&](const p2p::PeerIdentity& peer,uint16_t stream,p2p::ErrorCode code,const std::string& message) {
            if(chat_ptr) chat_ptr->onEngineError(peer,stream,code,message);
            if(files_ptr) files_ptr->onEngineError(peer,stream,code);
        });

    const uint16_t self=membership.local_peer_id();
    auto peer_view=[&membership] {
        std::vector<p2p::chat::PeerView> out;
        for(const auto& p:membership.get_active_peers()) out.push_back({p.peer_id,{p.ipv4,p.port}});
        return out;
    };
    p2p::ui::Console console;
    p2p::chat::ChatManager chat(engine,peer_view,[&membership]{return membership.local_peer_id();},[&console](const std::string& s){console.print(s);});
    chat_ptr=&chat;
    if(!key.empty()) chat.setCipher(std::make_shared<p2p::chat::crypto::ChatCipher>(key));

    const std::filesystem::path chunk_root=".p2p_chunks_"+std::to_string(self);
    p2p::storage::FileCatalog catalog(self,chunk_root);
    p2p::files::FileModule files(catalog,self,peer_view,
        [&engine](const p2p::PeerIdentity& p,uint16_t stream,uint8_t type,const std::vector<uint8_t>& payload,uint8_t flags){return engine.sendReliable(p,stream,type,payload,flags);},
        [&engine](const p2p::PeerIdentity& p,uint16_t stream){engine.cancelStream(p,stream);},
        [&console](const std::string& s){console.print(s);},chunk_root);
    files_ptr=&files;
    if(const char* env=std::getenv("P2P_FILE_KEY")) files.setFileKey(env);

    membership.on_peer_joined([&](const p2p::membership::ActivePeer& p) {
        const p2p::PeerIdentity peer{p.ipv4,p.port}; engine.registerPeer(peer,p.incarnation);
        files.onPeerJoined(peer);
    });
    membership.on_peer_failed([&](uint16_t id) {
        for(const auto& p:membership.get_all_peers()) if(p.peer_id==id) {
            const p2p::PeerIdentity peer{p.ipv4,p.port}; engine.removePeer(peer); chat.onPeerGone(peer,id); files.onPeerGone(id);
        }
    });
    membership.on_peer_restarted([&](uint16_t id) {
        for(const auto& p:membership.get_active_peers()) if(p.peer_id==id) {
            const p2p::PeerIdentity peer{p.ipv4,p.port}; engine.resetPeerSession(peer,p.incarnation); chat.onPeerReset(peer); files.onPeerReset(peer);
        }
    });
    membership.on_peer_leaving([&](uint16_t,const std::vector<p2p::membership::ActivePeer>&){});

    console.registerCommand("/chat","/chat <text>",[&](const std::string& a){console.print(chat.formatReport(chat.sendToAll(a)));});
    console.registerCommand("/msg","/msg <peer_id> <text>",[&](const std::string& a){std::istringstream in(a);unsigned id=0;in>>std::hex>>id;std::string text;std::getline(in,text);if(!text.empty()&&text[0]==' ')text.erase(0,1);console.print(chat.formatReport(chat.sendPrivate(static_cast<uint16_t>(id),text)));});
    console.registerCommand("/peers","show active peers",[&](const std::string&){for(const auto& p:membership.get_active_peers()) console.print("peer="+std::to_string(p.peer_id)+" "+std::to_string(p.ipv4)+":"+std::to_string(p.port));});
    console.registerCommand("/selftest","/selftest [n]",[&](const std::string& a){uint32_t n=a.empty()?100:static_cast<uint32_t>(std::stoul(a));console.print(chat.formatReport(chat.runSelfTest(n)));});
    console.registerCommand("/history","show recent chat",[&](const std::string&){for(const auto& e:chat.history(20))console.print(e.who+": "+e.text);});
    console.registerCommand("/stats","show chat statistics",[&](const std::string&){auto s=chat.stats();console.print("sent="+std::to_string(s.messages_sent)+" received="+std::to_string(s.messages_received)+" delivery_failures="+std::to_string(s.delivery_failures));});
    console.registerCommand("/share","/share <path>",[&](const std::string& a){console.print(files.share(a));});
    console.registerCommand("/files","list known files",[&](const std::string&){console.print(files.listFiles());});
    console.registerCommand("/download","/download <file_id> [out_path]",[&](const std::string& a){console.print(files.startDownload(a));});
    console.registerCommand("/filekey","/filekey <passphrase|off>",[&](const std::string& a){files.setFileKey(a);console.print("file encryption updated");});
    console.registerCommand("/filestats","show transfer statistics",[&](const std::string&){console.print(files.stats());});
    console.registerCommand("/quit","leave and stop",[&](const std::string&){running.store(false);console.quit();});
    console.setDefaultHandler([&](const std::string& line){console.print(chat.formatReport(chat.sendToAll(line)));});

    std::thread network([&] {
        uint8_t buffer[UDP_WRAPPER_MAX_DATAGRAM];
        while(running.load()) {
            size_t n=0; udp_endpoint_t src{};
            const auto status=udp_recv_timeout(socket,buffer,sizeof(buffer),&n,&src,20);
            if(status==UDP_OK) {
                uint32_t ip=0; uint16_t src_port=0;
                if(udp_endpoint_to_ipv4(&src,&ip,&src_port)==UDP_OK) engine.processIncomingDatagram(identity(ip,src_port),buffer,n);
            }
            engine.handleTimeouts(); chat.tick(); files.tick();
        }
    });
    std::cout<<"P2P node starting peer="<<self<<" port="<<port<<std::endl;
    membership.start(bootstrap_ip,bootstrap_port);
    console.run();
    running.store(false); membership.stop(); if(network.joinable()) network.join();
    engine.stop(); udp_socket_destroy(socket); udp_cleanup();
    return 0;
}
