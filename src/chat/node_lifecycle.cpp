// node_lifecycle.cpp
// Jira Story: Build C++ Node Lifecycle CLI, Config Loader & Thread-Safe Event/Socket Loop Skeleton
// Compile: g++ -std=c++17 -O2 -Wall -Wextra -pthread -fsanitize=thread node_lifecycle.cpp -o p2p_node

#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstring>
#include <fstream>
#include <functional>
#include <iostream>
#include <mutex>
#include <netinet/in.h>
#include <poll.h>
#include <queue>
#include <sstream>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

namespace p2p {

enum class MsgType : uint8_t {
    DISCOVER      = 1,
    JOIN          = 2,
    JOIN_ACK      = 3,
    LEAVE         = 4,
    PEER_LIST     = 5,
    HEARTBEAT     = 6,
    CHAT_MSG      = 7,
    DATA_ACK      = 8,
    FILE_LIST_REQ = 9,
    FILE_MANIFEST = 10,
    CHUNK_HAVE    = 11,
    CHUNK_REQ     = 12,
    CHUNK_DATA    = 13,
    CHUNK_STORE   = 14,
    CHUNK_NAK     = 15
};

struct NodeConfig {
    uint16_t node_id = 0;
    std::string bind_ip = "0.0.0.0";
    uint16_t port = 9000;
    std::string bootstrap_addr;
    std::string shared_dir = "./shared";
    std::string config_file;
};

struct Endpoint {
    std::string ip;
    uint16_t port = 0;
};

struct RawDatagram {
    Endpoint sender;
    uint8_t version = 2;
    uint8_t flags = 0;
    MsgType msg_type = MsgType::HEARTBEAT;
    uint16_t stream_id = 0;
    std::vector<uint8_t> payload;
};

template <typename T>
class ThreadSafeQueue {
public:
    void push(T item) {
        std::lock_guard<std::mutex> lock(mu_);
        queue_.push(std::move(item));
    }

    bool tryPop(T& out) {
        std::lock_guard<std::mutex> lock(mu_);
        if (queue_.empty()) return false;
        out = std::move(queue_.front());
        queue_.pop();
        return true;
    }

    size_t size() const {
        std::lock_guard<std::mutex> lock(mu_);
        return queue_.size();
    }

private:
    mutable std::mutex mu_;
    std::queue<T> queue_;
};

class ConfigLoader {
public:
    static bool loadFromFile(const std::string& path, NodeConfig& cfg) {
        std::ifstream in(path);
        if (!in.is_open()) return false;
        std::string line;
        while (std::getline(in, line)) {
            if (line.empty() || line[0] == '#') continue;
            auto eq = line.find('=');
            if (eq == std::string::npos) continue;
            std::string key = line.substr(0, eq);
            std::string val = line.substr(eq + 1);
            if (key == "node_id") cfg.node_id = static_cast<uint16_t>(std::stoi(val));
            else if (key == "bind_ip") cfg.bind_ip = val;
            else if (key == "port") cfg.port = static_cast<uint16_t>(std::stoi(val));
            else if (key == "bootstrap") cfg.bootstrap_addr = val;
            else if (key == "shared_dir") cfg.shared_dir = val;
        }
        return true;
    }

    static bool parseCli(int argc, char* argv[], NodeConfig& cfg) {
        // First pass: check if --config is passed so CLI flags can override config file values
        for (int i = 1; i < argc; ++i) {
            if (std::string(argv[i]) == "--config" && i + 1 < argc) {
                cfg.config_file = argv[++i];
                if (!loadFromFile(cfg.config_file, cfg)) {
                    std::cerr << "[CONFIG] Failed to open config file: " << cfg.config_file << "\n";
                    return false;
                }
            }
        }
        // Second pass: parse CLI flags
        for (int i = 1; i < argc; ++i) {
            std::string arg = argv[i];
            if (arg == "--port" && i + 1 < argc) {
                cfg.port = static_cast<uint16_t>(std::stoi(argv[++i]));
            } else if (arg == "--bind-ip" && i + 1 < argc) {
                cfg.bind_ip = argv[++i];
            } else if (arg == "--node-id" && i + 1 < argc) {
                cfg.node_id = static_cast<uint16_t>(std::stoi(argv[++i]));
            } else if (arg == "--bootstrap" && i + 1 < argc) {
                cfg.bootstrap_addr = argv[++i];
            } else if (arg == "--shared-dir" && i + 1 < argc) {
                cfg.shared_dir = argv[++i];
            } else if (arg == "--config" && i + 1 < argc) {
                ++i; // already handled
            } else if (arg == "--help" || arg == "-h") {
                std::cout << "Usage: ./p2p_node --port <port> [--bind-ip <ip>] [--node-id <id>] "
                          << "[--bootstrap <ip:port>] [--shared-dir <dir>] [--config <file>]\n";
                return false;
            }
        }
        if (cfg.node_id == 0) {
            cfg.node_id = cfg.port;
        }
        return true;
    }
};

class NodeRuntime {
public:
    using PacketHandler = std::function<void(const RawDatagram&)>;

    explicit NodeRuntime(NodeConfig cfg) : cfg_(std::move(cfg)) {}

    ~NodeRuntime() {
        stop();
    }

    void setReliabilityHandler(PacketHandler cb) { std::lock_guard<std::mutex> lk(cb_mu_); on_reliability_ = std::move(cb); }
    void setDiscoveryHandler(PacketHandler cb)   { std::lock_guard<std::mutex> lk(cb_mu_); on_discovery_   = std::move(cb); }
    void setChatHandler(PacketHandler cb)        { std::lock_guard<std::mutex> lk(cb_mu_); on_chat_        = std::move(cb); }
    void setFileHandler(PacketHandler cb)        { std::lock_guard<std::mutex> lk(cb_mu_); on_file_        = std::move(cb); }

    bool start() {
        sock_fd_ = ::socket(AF_INET, SOCK_DGRAM, 0);
        if (sock_fd_ < 0) {
            std::perror("socket");
            return false;
        }

        int reuse = 1;
        ::setsockopt(sock_fd_, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(cfg_.port);
        if (::inet_pton(AF_INET, cfg_.bind_ip.c_str(), &addr.sin_addr) <= 0) {
            std::cerr << "[NET] Invalid bind IP: " << cfg_.bind_ip << "\n";
            ::close(sock_fd_);
            sock_fd_ = -1;
            return false;
        }

        if (::bind(sock_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
            std::perror("bind");
            ::close(sock_fd_);
            sock_fd_ = -1;
            return false;
        }

        running_.store(true);
        recv_thread_ = std::thread(&NodeRuntime::receiverLoop, this);
        worker_thread_ = std::thread(&NodeRuntime::eventDispatchLoop, this);
        return true;
    }

    void stop() {
        bool expected = true;
        if (!running_.compare_exchange_strong(expected, false)) {
            return;
        }
        if (sock_fd_ >= 0) {
            ::shutdown(sock_fd_, SHUT_RDWR);
            ::close(sock_fd_);
            sock_fd_ = -1;
        }
        if (recv_thread_.joinable()) recv_thread_.join();
        if (worker_thread_.joinable()) worker_thread_.join();
    }

    bool isRunning() const { return running_.load(); }
    const NodeConfig& config() const { return cfg_; }

    void printSafely(const std::string& line) {
        std::lock_guard<std::mutex> lk(io_mu_);
        std::cout << "\r\x1b[K" << line << "\n> " << std::flush;
    }

private:
    void receiverLoop() {
        std::vector<uint8_t> buf(2048);
        pollfd pfd{};
        pfd.fd = sock_fd_;
        pfd.events = POLLIN;

        while (running_.load()) {
            int ret = ::poll(&pfd, 1, 100);
            if (ret <= 0) continue;

            sockaddr_in src{};
            socklen_t srclen = sizeof(src);
            ssize_t n = ::recvfrom(sock_fd_, buf.data(), buf.size(), 0,
                                   reinterpret_cast<sockaddr*>(&src), &srclen);
            if (n < 16) continue; // Minimum 16-byte protocol v2 header

            RawDatagram pkt;
            char ip_str[INET_ADDRSTRLEN]{};
            ::inet_ntop(AF_INET, &src.sin_addr, ip_str, sizeof(ip_str));
            pkt.sender = Endpoint{ip_str, ntohs(src.sin_port)};

            pkt.version   = (buf[0] >> 6) & 0x03;
            pkt.flags     = buf[0] & 0x3F;
            pkt.msg_type  = static_cast<MsgType>(buf[1]);
            pkt.stream_id = (static_cast<uint16_t>(buf[2]) << 8) | buf[3];
            uint16_t len  = (static_cast<uint16_t>(buf[4]) << 8) | buf[5];

            if (pkt.version != 2 || static_cast<size_t>(16 + len) > static_cast<size_t>(n)) {
                continue;
            }
            pkt.payload.assign(buf.begin() + 16, buf.begin() + 16 + len);
            inbound_queue_.push(std::move(pkt));
        }
    }

    void eventDispatchLoop() {
        while (running_.load()) {
            RawDatagram pkt;
            if (!inbound_queue_.tryPop(pkt)) {
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
                continue;
            }
            demultiplexPacket(pkt);
        }
    }

    void demultiplexPacket(const RawDatagram& pkt) {
        PacketHandler rdt_cb, disc_cb, chat_cb, file_cb;
        {
            std::lock_guard<std::mutex> lk(cb_mu_);
            rdt_cb  = on_reliability_;
            disc_cb = on_discovery_;
            chat_cb = on_chat_;
            file_cb = on_file_;
        }

        // Route by Message Type and Stream/Flow ID
        if (pkt.msg_type == MsgType::DATA_ACK || (pkt.flags & 0x20)) {
            if (rdt_cb) rdt_cb(pkt);
        }

        switch (pkt.msg_type) {
            case MsgType::DISCOVER:
            case MsgType::JOIN:
            case MsgType::JOIN_ACK:
            case MsgType::LEAVE:
            case MsgType::PEER_LIST:
            case MsgType::HEARTBEAT:
                if (pkt.stream_id == 0 && disc_cb) disc_cb(pkt);
                break;

            case MsgType::CHAT_MSG:
                if (pkt.stream_id == 1 && chat_cb) chat_cb(pkt);
                break;

            case MsgType::FILE_LIST_REQ:
            case MsgType::FILE_MANIFEST:
            case MsgType::CHUNK_HAVE:
            case MsgType::CHUNK_REQ:
            case MsgType::CHUNK_DATA:
            case MsgType::CHUNK_STORE:
            case MsgType::CHUNK_NAK:
                if ((pkt.stream_id == 2 || pkt.stream_id >= 16) && file_cb) file_cb(pkt);
                break;

            default:
                break;
        }
    }

    NodeConfig cfg_;
    int sock_fd_ = -1;
    std::atomic<bool> running_{false};
    std::thread recv_thread_;
    std::thread worker_thread_;
    ThreadSafeQueue<RawDatagram> inbound_queue_;

    std::mutex cb_mu_;
    PacketHandler on_reliability_;
    PacketHandler on_discovery_;
    PacketHandler on_chat_;
    PacketHandler on_file_;

    std::mutex io_mu_;
};

} // namespace p2p

static std::atomic<bool> g_sig_exit{false};
static void handleSignal(int) { g_sig_exit.store(true); }

int main(int argc, char* argv[]) {
    std::signal(SIGINT, handleSignal);
    std::signal(SIGTERM, handleSignal);

    p2p::NodeConfig cfg;
    if (!p2p::ConfigLoader::parseCli(argc, argv, cfg)) {
        return 1;
    }

    p2p::NodeRuntime node(cfg);

    // Register module routing hooks (Reliability, Discovery, Chat, File)
    node.setReliabilityHandler([](const p2p::RawDatagram&) { /* RDT engine hook */ });
    node.setDiscoveryHandler([&node](const p2p::RawDatagram& pkt) {
        node.printSafely("[DISCOVERY] Control packet from " + pkt.sender.ip + ":" + std::to_string(pkt.sender.port));
    });
    node.setChatHandler([&node](const p2p::RawDatagram& pkt) {
        std::string msg(pkt.payload.begin(), pkt.payload.end());
        node.printSafely("[CHAT] <" + pkt.sender.ip + ":" + std::to_string(pkt.sender.port) + "> " + msg);
    });
    node.setFileHandler([&node](const p2p::RawDatagram& pkt) {
        node.printSafely("[FILE] Stream " + std::to_string(pkt.stream_id) + " packet received");
    });

    if (!node.start()) {
        return 1;
    }

    std::cout << "[NODE] Started node_id=" << cfg.node_id
              << " on " << cfg.bind_ip << ":" << cfg.port
              << " (shared_dir=" << cfg.shared_dir << ")\n";
    std::cout << "Type /help or /quit to exit.\n> " << std::flush;

    std::string line;
    while (!g_sig_exit.load() && node.isRunning()) {
        if (!std::getline(std::cin, line)) break;
        if (line == "/quit" || line == "/exit") {
            break;
        } else if (line == "/help") {
            node.printSafely("Commands: /status, /help, /quit");
        } else if (line == "/status") {
            node.printSafely("[STATUS] Node " + std::to_string(cfg.node_id) + " active on port " + std::to_string(cfg.port));
        } else if (!line.empty()) {
            node.printSafely("[CLI] Queued command/message: " + line);
        } else {
            std::cout << "> " << std::flush;
        }
    }

    std::cout << "\n[NODE] Shutting down cleanly...\n";
    node.stop();
    std::cout << "[NODE] All worker threads joined. Exit 0.\n";
    return 0;
}
