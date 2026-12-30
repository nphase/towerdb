// SPDX-License-Identifier: BUSL-1.1
#pragma once
// Shard thread pinning, Worker pool (file backend), and Client connection state.
// Included inside the anonymous namespace of src/server.cpp.
void pin(size_t id) {
#ifdef __linux__
    cpu_set_t allowed;
    if (sched_getaffinity(0, sizeof(allowed), &allowed))
        throw std::runtime_error("get affinity");
    auto nth = id % CPU_COUNT(&allowed);
    for (int i = 0; i < CPU_SETSIZE; ++i)
        if (CPU_ISSET(i, &allowed) && nth-- == 0) {
            cpu_set_t cpu;
            CPU_ZERO(&cpu);
            CPU_SET(i, &cpu);
            if (sched_setaffinity(0, sizeof(cpu), &cpu))
                throw std::runtime_error("pin worker");
            break;
        }
#else
    (void)id;
#endif
}
std::unique_ptr<Device> open_shard(const Config& cfg, size_t id) {
    if (!cfg.file.empty()) {
        auto path = cfg.file + "." + std::to_string(cfg.shards) + "." + std::to_string(id);
        return open_file(path, cfg.pages, cfg.direct,
                         cfg.read_only() ? OpenMode::existing : OpenMode::regular, cfg.prefill);
    }
#ifdef TOWER_SPDK
    return open_nvme(cfg.tcp.empty() ? cfg.pci : cfg.tcp, 1, !cfg.tcp.empty());
#else
    throw std::invalid_argument("SPDK unavailable");
#endif
}
struct Worker : JobQueue {
    std::promise<void> ready;
    std::atomic<size_t> count = 0, reads = 0, writes = 0, commits = 0, gc = 0, logical = 0;
    std::atomic<size_t> hits = 0, misses = 0, storage_refusals = 0, key_limit_refusals = 0;
    std::jthread thread;
    Worker(const Config& cfg, size_t id, int wake) {
        thread = std::jthread([&, id, wake](std::stop_token token) {
            try {
                pin(id);
                auto io = open_shard(cfg, id);
                if (cfg.read_only())
                    io->prohibit_writes();
                Engine db(*io, cfg.keys, io->created || (cfg.file.empty() && cfg.initialize));
                db.checkpoint_step(cfg.checkpoint_step_pct);
                if (cfg.reserve_checkpoint)
                    db.reserve_checkpoint();
                io->profile_reads = cfg.profile_get;
                io->configure_cache(cfg.cache_mib * (1048576 / page));
                std::unique_ptr<OverlapPublisher> helper;
                if (cfg.overlap && !cfg.read_only())
                    helper = std::make_unique<OverlapPublisher>(db, *this, *io, wake);
                count = db.size();
                reads = io->reads;
                writes = io->writes;
                ready.set_value();
                auto tick = steady_clock::now() + milliseconds(10);
                auto next_flush = cfg.mode == "periodic"
                                      ? steady_clock::now() + milliseconds(cfg.flush_ms)
                                      : steady_clock::time_point::max();
                for (;;) {
                    std::deque<Job> batch;
                    {
                        std::unique_lock lock(mutex);
                        if (!db.copying())
                            cv.wait_until(lock, std::min(tick, next_flush),
                                          [&] { return token.stop_requested() || !jobs.empty(); });
                        if (token.stop_requested() && jobs.empty())
                            break;
                        while (!jobs.empty() && batch.size() < 64) {
                            batch.push_back(std::move(jobs.front()));
                            jobs.pop_front();
                        }
                        waiting.store(!jobs.empty(), std::memory_order_relaxed);
                    }
                    std::vector<std::string> replies;
                    for (auto& job : batch) {
                        try {
                            replies.push_back(job.run(db, now_ms()));
                        } catch (const Full& failure) {
                            ++storage_refusals;
                            if (failure.limit == Full::Limit::keys)
                                ++key_limit_refusals;
                            replies.push_back("-OOM storage capacity reached\r\n");
                        }
                    }
                    bool due = steady_clock::now() >= tick;
                    if (cfg.mode == "durable")
                        db.commit(helper.get());
                    else if (steady_clock::now() >= next_flush) {
                        db.periodic();
                        next_flush = steady_clock::now() + milliseconds(cfg.flush_ms);
                    }
                    count = db.size();
                    reads = io->reads;
                    writes = io->writes;
                    commits = db.epoch();
                    gc = db.cleaned;
                    logical = db.logical_bytes;
                    hits = io->cache_hits;
                    misses = io->cache_misses;
                    for (size_t j = 0; j < batch.size(); ++j)
                        batch[j].complete(std::move(replies[j]));
                    if (!batch.empty()) {
                        char c = 0;
                        (void)!write(wake, &c, 1);
                    }
                    if (due || db.copying() || db.needs_cleaning()) {
                        if (due)
                            tick = steady_clock::now() + milliseconds(10);
                        db.maintain(now_ms(), db.copying() ? 128 : 32, &waiting);
                    }
                    // Spin only after useful work, outside the queue lock.
                    // Deadline checks keep periodic publication and TTL work live.
                    if (cfg.poll_us && !batch.empty() && !db.copying()) {
                        const auto until = std::min(
                            {steady_clock::now() + microseconds(cfg.poll_us), tick, next_flush});
                        while (!waiting.load(std::memory_order_relaxed) &&
                               !token.stop_requested() && steady_clock::now() < until) {
#if defined(__x86_64__)
                            __builtin_ia32_pause();
#elif defined(__aarch64__)
                            asm volatile("yield");
#endif
                        }
                    }
                }
                db.commit();
            } catch (const std::exception& e) {
                std::cerr << "storage worker fenced: " << e.what() << std::endl;
                std::_Exit(2);
            }
        });
        ready.get_future().get();
    }
};
#ifdef TOWER_SCRATCH
// Sample only the measured socket. The next positive TLS read bounds the
// previous response, including retransmissions after SSL_write returned.
uint32_t sample_replies(int fd, uint64_t& start, uint64_t& end) {
    tcp_info info{};
    socklen_t size = sizeof(info);
    start = scratch::stamp();
    if (getsockopt(fd, IPPROTO_TCP, TCP_INFO, &info, &size) ||
        size < offsetof(tcp_info, tcpi_total_retrans) + sizeof(info.tcpi_total_retrans))
        throw std::runtime_error("missing server TCP_INFO retransmission counter");
    end = scratch::stamp();
    return info.tcpi_total_retrans;
}
#endif
struct Client : ReplyTarget {
#ifdef TOWER_SCRATCH
    scratch::ReplyTcp tcp;
#endif
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK)
    scratch::ServerSocket timing;
#endif
    size_t lane = 0, sequence = 0;
    bool early_candidate = false;
    SharedReplySlot slot;
    bool remote_pending() const { return slot ? slot->busy() : pending.valid(); }
    bool busy() const { return awaiting_reply || remote_pending(); }
    std::string input;
    bool resp3 = false, auth = false, quit = false, eof = false, needs_parse = false;
    std::future<std::string> pending;
    std::shared_ptr<ReadTrace> trace;
#ifdef TOWER_SERVER_TLS
    std::unique_ptr<NativeTls> tls;
#endif
    bool parse_ready() const {
        // Never append to or move a buffer retained by SSL_write. As with
        // traced lanes, finish this reply before admitting the next command.
#ifdef TOWER_SERVER_TLS
        if (tls && !output.empty())
            return false;
#endif
        return !busy() && !quit && needs_parse && output.size() < 65536 && (!lane || output.empty());
    }
};
void nonblocking(int fd) {
    if (fd < 0 || fcntl(fd, F_SETFL, O_NONBLOCK) < 0)
        throw std::runtime_error("nonblocking socket");
}
