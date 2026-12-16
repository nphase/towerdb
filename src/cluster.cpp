// SPDX-License-Identifier: BUSL-1.1
// Experimental three-voter cluster with loopback clients. The Raft log is authoritative.
#include "resp.hpp"
#include "consensus.h"
#include <arpa/inet.h>
#include <fcntl.h>
#include <poll.h>
#include <sys/file.h>
#include <unistd.h>
#include <cerrno>
#include <chrono>
#include <system_error>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <map>
#include <array>
#include <csignal>
using namespace tower;

namespace {
uint64_t time_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}
void append64(std::string& data, uint64_t n) {
    for (int i = 0; i < 8; ++i)
        data.push_back(char(n >> (i * 8)));
}
uint64_t take(View& data) {
    if (data.size() < 8)
        throw std::runtime_error("short u64");
    uint64_t n = 0;
    for (int i = 0; i < 8; ++i)
        n |= uint64_t((unsigned char)data[i]) << (8 * i);
    data.remove_prefix(8);
    return n;
}
struct Shard {
    std::unique_ptr<Device> io;
    std::unique_ptr<Engine> db;
    void reset() {
        // Rebuild local data from the consensus snapshot/log on each start.
        char dir[] = "/tmp/tower-raft-XXXXXX";
        if (!mkdtemp(dir))
            throw std::runtime_error("scratch directory");
        auto path = std::string(dir) + "/cache";
        db.reset();
        io = open_file(path, 131072, false);
        unlink(path.c_str());
        rmdir(dir);
        db = std::make_unique<Engine>(*io, 8192, true);
    }
};
struct State {
    std::array<Shard, 2> shards;
    std::string owners = std::string(65536, 0);
    std::string reply;
    State() {
        for (size_t i = 0; i < owners.size(); ++i)
            owners[i] = i % 2;
        for (auto& shard : shards)
            shard.reset();
    }
    static size_t partition(View key) { return hash_key(key) >> 48; }
    size_t owner(View key) const { return owners.at(partition(key)); }
    std::string apply(const Args& a, uint64_t now) {
        auto op = upper(a[0]);
        if (a.size() < 2)
            return "-ERR expected key\r\n";
        size_t src = owner(a[1]);
        auto& db = *shards[src].db;
        if (op == "TOWER.OWNER")
            return integer(src);
        if (op == "TOWER.MOVE" && a.size() == 3 && (a[2] == "0" || a[2] == "1")) {
            size_t target = a[2][0] - '0';
            auto part = partition(a[1]);
            if (src == target)
                return integer(0);
            auto& dst = *shards[target].db;
            std::vector<Record> move, remove;
            for (auto& r : db.records())
                if (partition(r.key) == part) {
                    move.push_back(r);
                    remove.push_back({r.key, "", 0, true});
                }
            if (move.size() + dst.size() > 8192)
                return "-OOM target full\r\n";
            dst.batch(std::move(move));
            db.batch(std::move(remove));
            owners[part] = target;
            return integer(1);
        }
        if (op.starts_with("TOWER.") || op == "INFO" || op == "DBSIZE")
            return "-ERR unsupported\r\n";
        if (op == "MGET" || op == "DEL" || op == "UNLINK" || op == "EXISTS" || op == "MSET")
            for (size_t i = 1; i < a.size(); i += (op == "MSET" ? 2 : 1))
                if (owner(a[i]) != src)
                    return "-CROSSSLOT shard boundary\r\n";
        return execute(db, a, now, false);
    }
    void compact() {
        for (auto& s : shards)
            if (s.db->pages() > s.db->bank_pages() / 2) {
                s.db->checkpoint();
                while (s.db->copying())
                    s.db->maintain(0, 1024);
            }
    }
    std::string snapshot() {
        std::string image = "TWRRAFT1" + owners;
        for (auto& shard : shards)
            for (auto& r : shard.db->records()) {
                append64(image, r.expires);
                append64(image, r.key.size());
                append64(image, r.value.size());
                image += r.key;
                image += r.value;
            }
        append64(image, hash_key(image));
        return image;
    }
    void restore(View image) {
        if (!image.starts_with("TWRRAFT1") || image.size() < 65552)
            throw std::runtime_error("invalid cluster snapshot");
        auto end = image.substr(image.size() - 8);
        image.remove_suffix(8);
        if (take(end) != hash_key(image))
            throw std::runtime_error("cluster checksum");
        owners = image.substr(8, 65536);
        for (unsigned char c : owners)
            if (c > 1)
                throw std::runtime_error("invalid owner");
        image.remove_prefix(65544);
        for (auto& s : shards)
            s.reset();
        while (!image.empty()) {
            auto expires = take(image), k = take(image), v = take(image);
            if (k > 256 || v > 8192 || k + v > image.size())
                throw std::runtime_error("bad record");
            auto key = image.substr(0, k);
            shards[owner(key)].db->put(
                {std::string(key), std::string(image.substr(k, v)), expires});
            image.remove_prefix(k + v);
        }
    }
};
int apply(void* ctx, const char* bytes, size_t n, void** result) {
    auto& state = *static_cast<State*>(ctx);
    View data(bytes, n);
    auto now = take(data);
    Args args;
    if (!parse(data, args))
        return 1;
    state.compact();
    try {
        state.reply = state.apply(args, now);
    } catch (const Full&) {
        state.reply = "-OOM shard full\r\n";
    }
    *result = &state.reply;
    return 0;
}
int snapshot(void* ctx, void** out, size_t* n) {
    auto image = static_cast<State*>(ctx)->snapshot();
    *out = consensus_alloc(image.size());
    if (!*out)
        return 1;
    std::memcpy(*out, image.data(), image.size());
    *n = image.size();
    return 0;
}
int restore(void* ctx, const char* data, size_t n) {
    static_cast<State*>(ctx)->restore({data, n});
    return 0;
}

struct Peer {
    std::string in, out;
    bool pending = false;
};
void applied(void* ctx, int status, const void* result) {
    std::unique_ptr<std::shared_ptr<Peer>> ptr(static_cast<std::shared_ptr<Peer>*>(ctx));
    auto peer = *ptr;
    peer->pending = false;
    peer->out = status || !result ? "-TRYAGAIN quorum unavailable\r\n"
                                  : *static_cast<const std::string*>(result);
}
void handle(std::shared_ptr<Peer> c) {
    Args args;
    auto n = parse(c->in, args);
    if (!n)
        return;
    auto frame = c->in.substr(0, n);
    c->in.erase(0, n);
    if (upper(args[0]) == "ROLE") {
        c->out = consensus_leader() ? "+leader\r\n" : "+follower\r\n";
        return;
    }
    if (!consensus_leader()) {
        c->out = "-TRYAGAIN contact elected leader\r\n";
        return;
    }
    std::string payload;
    append64(payload, time_ms());
    payload += frame;
    payload.resize((payload.size() + 7) / 8 * 8, 0);
    auto p = new std::shared_ptr<Peer>(c);
    c->pending = true;
    int rc = consensus_submit(payload.data(), payload.size(), p, applied);
    if (rc) {
        c->pending = false;
        c->out = "-TRYAGAIN command rejected\r\n";
        delete p;
    }
}
void verify_identity(int dir, int id, int base, const char* const hosts[]) {
    std::string expected = "tower-raft-1 " + std::to_string(id) + " " + std::to_string(base);
    for (int i = 0; i < 3; ++i)
        expected += " " + std::string(hosts[i]);
    expected += "\n";
    int fd = openat(dir, "tower.identity", O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW, 0600);
    if (fd >= 0) {
        if (write(fd, expected.data(), expected.size()) != ssize_t(expected.size()) || fsync(fd) ||
            fsync(dir))
            throw std::runtime_error("persist voter identity");
    } else {
        fd = openat(dir, "tower.identity", O_RDONLY | O_NOFOLLOW);
        if (fd < 0)
            throw std::runtime_error("open voter identity");
        char bytes[256];
        auto n = read(fd, bytes, sizeof(bytes));
        if (n < 0 || View(bytes, n) != expected)
            throw std::runtime_error("voter identity or peer configuration changed");
    }
    close(fd);
}

void serve(int port) {
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0), one = 1;
    if (fd < 0 || setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one)))
        throw std::system_error(errno, std::generic_category(), "create client listener");
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = htons(port);
    if (bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)))
        throw std::system_error(errno, std::generic_category(),
                                "bind client port " + std::to_string(port));
    if (listen(fd, 64))
        throw std::system_error(errno, std::generic_category(),
                                "listen on client port " + std::to_string(port));
    std::map<int, std::shared_ptr<Peer>> peers;
    while (true) {
        consensus_poll();
        std::vector<pollfd> pollset{{fd, POLLIN, 0}};
        for (auto& [sock, p] : peers)
            pollset.push_back({sock, short(p->pending ? 0 : p->out.empty() ? POLLIN : POLLOUT), 0});
        poll(pollset.data(), pollset.size(), 1);
        if (pollset[0].revents & POLLIN) {
            int client = accept4(fd, nullptr, nullptr, SOCK_NONBLOCK);
            if (client >= 0) {
                if (peers.size() < 128)
                    peers.emplace(client, std::make_shared<Peer>());
                else
                    close(client);
            }
        }
        for (size_t i = 1; i < pollset.size(); ++i) {
            auto [sock, mask, events] = pollset[i];
            auto p = peers.at(sock);
            bool drop = events & (POLLHUP | POLLERR | POLLNVAL);
            if (events & POLLIN) {
                char data[16384];
                auto n = recv(sock, data, sizeof(data), 0);
                if (n <= 0)
                    drop = true;
                else
                    p->in.append(data, n);
            }
            if (events & POLLOUT) {
                auto n = send(sock, p->out.data(), p->out.size(), MSG_NOSIGNAL);
                if (n <= 0)
                    drop = true;
                else
                    p->out.erase(0, n);
            }
            if (p->in.size() > 65536)
                drop = true;
            if (!drop && !p->pending && p->out.empty() && !p->in.empty()) {
                try {
                    handle(p);
                } catch (const ProtocolError&) {
                    drop = true;
                }
            }
            if (drop) {
                close(sock);
                peers.erase(sock);
            }
        }
    }
}
} // namespace
int main(int argc, char** argv) try {
    if (argc != 4 && argc != 7)
        throw std::runtime_error("tower_cluster ID BASE_PORT RAFT_DIRECTORY [IP1 IP2 IP3]");
    int id = std::stoi(argv[1]), base = std::stoi(argv[2]);
    if (id < 1 || id > 3 || base < 1024 || base > 65520)
        throw std::runtime_error("id or port");
    std::filesystem::create_directories(argv[3]);
    int lock = open(argv[3], O_DIRECTORY | O_RDONLY);
    if (lock < 0 || flock(lock, LOCK_EX | LOCK_NB))
        throw std::runtime_error("directory lock");
    signal(SIGPIPE, SIG_IGN);
    State state;
    const char* hosts[] = {"127.0.0.1", "127.0.0.1", "127.0.0.1"};
    if (argc == 7)
        for (unsigned i = 0; i < 3; ++i) {
            in_addr ip{};
            if (inet_pton(AF_INET, argv[i + 4], &ip) != 1)
                throw std::invalid_argument("IPv4 peer address");
            auto a = ntohl(ip.s_addr);
            if ((a >> 24) != 10 && (a >> 20) != 0xac1 && (a >> 16) != 0xc0a8 && (a >> 24) != 127)
                throw std::invalid_argument("use an isolated private network");
            hosts[i] = argv[i + 4];
        }
    verify_identity(lock, id, base, hosts);
    consensus_init(id, base, hosts, argv[3], &state, apply, snapshot, restore);
    serve(base + 10 + id);
} catch (const std::exception& e) {
    std::cerr << e.what() << std::endl;
    return 1;
}
