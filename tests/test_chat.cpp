#include "chat/chat.hpp"
#include "chat/console.hpp"

#include <cassert>
#include <iostream>

int main() {
    using namespace p2p;
    using namespace p2p::chat;
    const PeerIdentity a{0x7f000001u, 31001}, b{0x7f000001u, 31002};
    ReliabilityEngine* a_engine = nullptr;
    ReliabilityEngine* b_engine = nullptr;
    ChatManager* a_chat = nullptr;
    ChatManager* b_chat = nullptr;
    std::vector<std::string> a_log, b_log;
    EngineConfig ca; ca.local_incarnation = 101;
    EngineConfig cb; cb.local_incarnation = 202;
    ReliabilityEngine ea(ca, [&](const PeerIdentity&, const std::vector<uint8_t>& packet) {
        return b_engine->processIncomingDatagram(a, packet.data(), packet.size()) == DecodeStatus::OK ? SendStatus::OK : SendStatus::PERMANENT_FAILURE;
    }, [&](const PeerIdentity& from,const Packet& packet,bool reliable){if(reliable&&a_chat)a_chat->onPacket(from,packet);});
    a_engine=&ea;
    ReliabilityEngine eb(cb, [&](const PeerIdentity&, const std::vector<uint8_t>& packet) {
        return a_engine->processIncomingDatagram(b, packet.data(), packet.size()) == DecodeStatus::OK ? SendStatus::OK : SendStatus::PERMANENT_FAILURE;
    }, [&](const PeerIdentity& from,const Packet& packet,bool reliable){if(reliable&&b_chat)b_chat->onPacket(from,packet);});
    b_engine=&eb;
    ea.registerPeer(b,202); eb.registerPeer(a,101);
    auto peers_a=[&]{return std::vector<PeerView>{{2,b}};};
    auto peers_b=[&]{return std::vector<PeerView>{{1,a}};};
    ChatManager chat_a(ea,peers_a,[]{return uint16_t{1};},[&](const std::string& s){a_log.push_back(s);});
    ChatManager chat_b(eb,peers_b,[]{return uint16_t{2};},[&](const std::string& s){b_log.push_back(s);});
    a_chat=&chat_a; b_chat=&chat_b;
    auto cipher_a=std::make_shared<crypto::ChatCipher>("chat-test-key");
    auto cipher_b=std::make_shared<crypto::ChatCipher>("chat-test-key");
    chat_a.setCipher(cipher_a); chat_b.setCipher(cipher_b);
    assert(ui::utf8PopBack("peer🙂") == "peer");
    bool changed=false;
    assert(sanitizeText("hello\033[31m",&changed)=="hello[31m" && changed);
    auto sent=chat_a.sendToAll("ordered hello");
    assert(sent.accepted==1 && !sent.error.size());
    assert(!b_log.empty() && b_log.back().find("ordered hello")!=std::string::npos);
    sent=chat_a.sendPrivate(2,"private hello");
    assert(sent.accepted==1 && b_log.back().find("private hello")!=std::string::npos);
    assert(chat_a.encryptionEnabled() && chat_b.encryptionEnabled());
    assert(chat_a.stats().encrypted_sent==2 && chat_b.stats().messages_received==2);
    std::cout << "chat tests: sanitize, UTF-8, encrypted group/private delivery passed\n";
}
