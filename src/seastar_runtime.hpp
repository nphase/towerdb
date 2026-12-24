// SPDX-License-Identifier: BUSL-1.1
#pragma once
// The optional Linux experiment shares Server::dispatch and the storage
// reactor with towerd. Only socket handling and the outer event loop differ.
#include <pthread.h>
#include <seastar/core/app-template.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/internal/poll.hh>
#include <seastar/core/iostream.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/signal.hh>
#include <seastar/core/timer.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/net/api.hh>

namespace {
namespace ss = seastar;

[[noreturn]] void fence_shard(const std::exception& e) {
    std::cerr << "Seastar shard fenced: " << e.what() << std::endl;
    std::_Exit(2);
}

class SeastarShard {
    Server db;
    ss::server_socket listener;
    ss::gate connections;
    std::map<int, ss::connected_socket> sockets;
    int next_id = 0;
    bool stopping = false;

    // Each suspended connection retains its Client and this promise until
    // the owning reactor finishes the command, even after a socket reset.
    struct Pending {
        Client& client;
        ss::promise<> reply;
    };
    std::vector<Pending*> waiting;

    // Seastar 25.05's internal poller is confined to this experiment. Keep
    // polling while the queue pair has work, then allow epoll to sleep until
    // the next maintenance/flush deadline or a socket event.
    struct StoragePoller final : ss::pollfn {
        SeastarShard& shard;
        ss::timer<> wake{[] {}};
        explicit StoragePoller(SeastarShard& s) : shard(s) {}
        bool pure_poll() override {
            return !shard.waiting.empty() || !shard.db.reactor->timeout_ms();
        }
        bool poll() override {
            try {
                if (!pure_poll())
                    return false;
                shard.db.reactor->advance();
                if (shard.db.cfg.poll_gets_before_service)
                    shard.db.reactor->poll_gets_before_service();
                auto& work = shard.waiting;
                for (size_t i = 0; i < work.size();) {
                    auto* p = work[i];
                    if (p->client.busy()) {
                        ++i;
                        continue;
                    }
                    work[i] = work.back();
                    work.pop_back();
                    p->reply.set_value();
                }
                return true;
            } catch (const std::exception& e) {
                fence_shard(e);
            }
        }
        bool try_enter_interrupt_mode() override {
            int delay = shard.db.reactor->timeout_ms();
            if (!delay || !shard.waiting.empty())
                return false;
            wake.arm(milliseconds(delay));
            return true;
        }
        void exit_interrupt_mode() override { wake.cancel(); }
    };

    ss::future<> serve(int id, ss::gate::holder hold) {
        auto& socket = sockets.at(id);
        auto& c = db.clients.at(id);
        socket.set_nodelay(true);
        auto in = socket.input({16384, 16384, 16384});
        auto out = socket.output(16384);
        try {
            while (!stopping && !c.quit) {
                Args args;
                size_t used = 0;
                try {
                    if (!c.input.empty())
                        used = parse(c.input, args);
                    if (!used && c.input.size() >= 65536)
                        throw ProtocolError("frame too large");
                } catch (const ProtocolError&) {
                    c.output = "-ERR protocol error\r\n";
                    c.quit = true;
                }
                if (!used && !c.quit) {
                    auto buf = co_await in.read_up_to(std::min<size_t>(16384, 65536 - c.input.size()));
                    if (buf.empty())
                        break;
                    c.input.append(buf.get(), buf.size());
                    continue;
                }
                if (used) {
                    c.input.erase(0, used);
                    try {
                        db.dispatch(c, std::move(args));
                    } catch (const std::exception& e) {
                        fence_shard(e);
                    }
                    if (c.busy()) {
                        Pending p{c};
                        waiting.push_back(&p);
                        co_await p.reply.get_future();
                    }
                }
                if (stopping)
                    break;
                co_await out.write(c.output.data(), c.output.size());
                co_await out.flush();
                c.output.clear();
                if (c.request) {
                    c.request->sent = steady_clock::now();
                    c.request = nullptr;
                }
                co_await ss::coroutine::maybe_yield();
            }
        } catch (const std::system_error&) {
            // Disconnected peers do not cancel an accepted write.
        }
        db.reactor->disconnect(c);
        try {
            co_await out.close();
        } catch (const std::exception&) {
        }
        try {
            co_await in.close();
        } catch (const std::exception&) {
        }
        sockets.erase(id);
        db.clients.erase(id);
    }

  public:
    explicit SeastarShard(const Config& cfg) : db{cfg} {}
    void stop() {
        if (stopping)
            return;
        stopping = true;
        listener.abort_accept();
        for (auto& [id, socket] : sockets) {
            socket.shutdown_input();
            socket.shutdown_output();
        }
    }
    void prepare() {
        if (auto* password = std::getenv("TOWER_PASSWORD"))
            db.password = password;
        if (db.cfg.trace_requests)
            db.requests = std::make_unique<RequestLog>(1, false, false, db.cfg.trace_capacity,
                                                        db.cfg.async_reclaim);
        waiting.reserve(512);
        ss::listen_options options;
        options.reuse_address = true;
        options.listen_backlog = 128;
        listener = ss::listen(ss::make_ipv4_address({"127.0.0.1", uint16_t(db.cfg.port)}), options);
        db.start_reactor();
    }
    ss::future<> run() {
        ss::internal::poller poller(std::make_unique<StoragePoller>(*this));
        std::cout << "TowerDB ready 127.0.0.1:" << db.cfg.port << " shards=1 seastar=1" << std::endl;
        while (!stopping) {
            try {
                auto peer = co_await listener.accept();
                if (stopping || sockets.size() == 512)
                    continue;
                do {
                    next_id = (next_id + 1) % 512;
                } while (sockets.contains(next_id));
                sockets.emplace(next_id, std::move(peer.connection));
                db.clients.try_emplace(next_id);
                (void)serve(next_id, connections.hold()).or_terminate();
            } catch (const std::system_error& e) {
                if (!stopping && e.code().value() != ECONNABORTED)
                    fence_shard(e);
            }
        }
        co_await connections.close();
        db.reactor->shutdown();
        if (db.cfg.trace_progress)
            db.device->progress_trace->dump(std::cout, 0);
        if (db.requests)
            db.requests->dump(std::cout);
    }
};

int run_seastar(const Config& cfg) {
    if (!cfg.reactor || cfg.shards != 1 || cfg.poll_us || cfg.profile_get)
        throw std::invalid_argument("Seastar requires one --reactor without --poll-us or --profile-get");
    // Seastar's signal trampoline needs the reactor in thread-local
    // storage. All helper threads, including DPDK's interrupt thread, must
    // inherit blocked termination signals. Only the owner unmasks them.
    sigset_t signals;
    sigemptyset(&signals);
    sigaddset(&signals, SIGINT);
    sigaddset(&signals, SIGTERM);
    if (int rc = pthread_sigmask(SIG_BLOCK, &signals, nullptr))
        throw std::system_error(rc, std::generic_category(), "block termination signals");
    pin(0);
    ss::app_template::config opts;
    opts.name = "towerd_seastar";
    opts.auto_handle_sigint_sigterm = false;
    opts.default_task_quota = microseconds(100);
    ss::app_template app(opts);
    std::vector<std::string> flags{"towerd_seastar", "--smp=1", "--cpuset=" + std::to_string(sched_getcpu()),
                                   "--reactor-backend=epoll", "--idle-poll-time-us=0"};
    std::vector<char*> argv;
    for (auto& s : flags)
        argv.push_back(s.data());
    argv.push_back(nullptr);
    return app.run(int(flags.size()), argv.data(), [&]() -> ss::future<int> {
        try {
            auto shard = std::make_shared<SeastarShard>(cfg);
            shard->prepare();
            auto stop = [weak = std::weak_ptr(shard)] {
                if (auto p = weak.lock())
                    p->stop();
            };
            ss::handle_signal(SIGINT, stop);
            ss::handle_signal(SIGTERM, stop);
            co_await shard->run();
            co_return 0;
        } catch (const std::exception& e) {
            std::cerr << e.what() << std::endl;
            co_return 1;
        }
    });
}
} // namespace
