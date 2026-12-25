// SPDX-License-Identifier: BUSL-1.1
#include "histogram.hpp"
#include "mixed_records.hpp"
#include "live_schedule.hpp"
#include "live_payloads.hpp"
#include "due_sends.hpp"
#include "live_capture.hpp"
#include "reply_poll.hpp"
#include "store.hpp"
#include "request_trace.hpp"
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK) || defined(TOWER_PACKED_CLOCK)
#include "socket_trace.hpp"
#endif
#ifdef TOWER_SCRATCH
#include "response_control.hpp"
#endif
#if defined(TOWER_SCRATCH) || defined(TOWER_POLL_STEPS)
#include "worker_progress.hpp"
#endif
#include "latency_connection.hpp"
#ifdef TOWER_SEGMENTS
#include "segment_trace.hpp"
#endif
#include "request_pipeline.hpp"
#include "value_batch.hpp"
#include "owner_sockets.hpp"
#include "owner_window.hpp"
#include "poll_gaps.hpp"
#include "queue_origins.hpp"
#include "sample_queue.hpp"
#include "sparse_acks.hpp"
#include "continuous.hpp"
#include "poll_watch.hpp"
#include <csignal>
#include <cstring>
#include <cstdlib>
#include <future>
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <iostream>
#include <optional>
#include <random>
#include <thread>
#include <sys/resource.h>
#include <vector>
#ifdef __linux__
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

using namespace std::chrono;
using Clock = steady_clock;
namespace mix = bench::mixed;
// Every aligned group of 128 IDs has the same value histogram. Rotate
// the large records between sockets on successive groups.
static constexpr std::array<size_t, 3> version_sizes{128, 512, 8192};
static uint8_t version_class(uint64_t id) {
    const auto bucket = (id ^ (id >> 7)) & 127;
    return !bucket ? 2 : bucket < 16 ? 1 : 0;
}
struct Samples {
    tower::Histogram schedule, elapsed, roundtrip;
    void merge(const Samples& other) {
        schedule.merge(other.schedule);
        elapsed.merge(other.elapsed);
        roundtrip.merge(other.roundtrip);
    }
};
struct LateGets {
    uint64_t dispatch_only = 0, rtt_only = 0, both = 0, combined = 0;
    uint64_t dispatch_ns = 0, rtt_ns = 0;
    void add(uint64_t dispatch, uint64_t rtt) {
        constexpr uint64_t budget = 250000;
        if (dispatch + rtt < budget)
            return;
        dispatch_ns += dispatch;
        rtt_ns += rtt;
        if (dispatch >= budget && rtt >= budget)
            ++both;
        else if (dispatch >= budget)
            ++dispatch_only;
        else if (rtt >= budget)
            ++rtt_only;
        else
            ++combined;
    }
    void merge(const LateGets& other) {
        dispatch_only += other.dispatch_only;
        rtt_only += other.rtt_only;
        both += other.both;
        combined += other.combined;
        dispatch_ns += other.dispatch_ns;
        rtt_ns += other.rtt_ns;
    }
};
// After the timed run, count every command due on this socket whose
// reply was still unverified at GET arrival. Each cursor advances once
// per completion, including requests that waited for a pipeline slot.
static void report_arrival_depth(const auto& samples) {
    constexpr size_t stride = mix::clients;
    std::vector<uint32_t> bins(samples.size() / stride + 1);
    uint64_t gets = 0, free = 0;
    size_t peak = 0;
    LateGets late;
    for (size_t lane = 0; lane < stride; ++lane) {
        size_t head = lane;
        for (size_t j = lane; j < samples.size(); j += stride) {
            const auto& s = samples[j];
            if (!s.get)
                continue;
            while (head < j && samples[head].finish <= s.scheduled)
                head += stride;
            const auto ahead = (j - head) / stride;
            ++bins[ahead];
            ++gets;
            peak = std::max(peak, ahead);
            if (!ahead) {
                ++free;
                late.add(s.sent - s.scheduled, s.finish - s.sent);
            }
        }
    }
    auto quantile = [&](uint64_t denominator) {
        uint64_t rank = gets - gets / denominator;
        for (size_t i = 0; i < bins.size(); ++i) {
            if (bins[i] >= rank)
                return i;
            rank -= bins[i];
        }
        throw std::logic_error("incomplete arrival counts");
    };
    std::cout << "GET_AHEAD samples=" << gets << " p99=" << quantile(100)
              << " p999=" << quantile(1000) << " p9999=" << quantile(10000)
              << " max=" << peak << " free=" << free
              << " free_dispatch_only=" << late.dispatch_only << " free_rtt_only=" << late.rtt_only
              << " free_both=" << late.both << " free_combined=" << late.combined << '\n';
}
struct Histograms {
    Samples gets, puts;
};
struct alignas(64) SocketStats {
    LateGets late;
    uint64_t gets = 0, puts = 0, refused = 0;
    uint64_t in_window = 0, refused_in_window = 0, live_sets_in_window = 0;
    Clock::time_point last{};
    uint64_t after_get = 0, after_set = 0, blocked_ns = 0, other_ns = 0;
};
static std::string bulk(const std::string& s) {
    return "$" + std::to_string(s.size()) + "\r\n" + s + "\r\n";
}
static auto ns(Clock::duration d) {
    return duration_cast<nanoseconds>(d).count();
}
// Group only the untimed load or verification. Each worker buffers one partial command
// per owner. All connections finish before the first scheduled operation.
static uint64_t grouped_preload(const bench::Endpoint& endpoint, bench::Connection& control,
                                size_t owners, uint64_t keys, auto raw_key, auto value, bool verify, bool paired,
                                bool variable) {
    auto config = [&](const std::string& field, const std::string& expected) {
        control.request("*3\r\n$6\r\nCONFIG\r\n$3\r\nGET\r\n" + bulk(field),
                        "*2\r\n" + bulk(field) + bulk(expected));
    };
    config("tower-shards", std::to_string(owners));
    config("tower-durability", "durable");
    constexpr auto size = "*1\r\n$6\r\nDBSIZE\r\n";
    control.request(size, ":" + std::to_string(verify ? keys : 0) + "\r\n");
    constexpr size_t workers = 8;
    std::atomic<bool> stop{false};
    std::vector<std::future<uint64_t>> jobs;
    for (size_t worker = 0; worker < workers; ++worker) {
        jobs.push_back(std::async(std::launch::async, [&, worker]() -> uint64_t {
            try {
                bench::Connection socket(endpoint);
                uint64_t commands = 0;
                if (verify) {
                    std::vector<bench::ValueBatch> batches(owners, bench::ValueBatch(paired));
                    for (uint64_t id = worker; id < keys && !stop.load(); id += workers) {
                        auto key = raw_key(id);
                        auto& b = batches[tower::owner_for(key, owners)];
                        if (b.add(id, key, value(id)))
                            commands += b.flush(socket);
                    }
                    for (auto& b : batches)
                        if (!stop.load())
                            commands += b.flush(socket);
                    return commands;
                }
                struct Batch {
                    size_t count = 0;
                    std::string pairs;
                };
                std::vector<Batch> batches(owners);
                auto flush = [&](Batch& b) {
                    if (!b.count || stop.load())
                        return;
                    auto request = "*" + std::to_string(2 * b.count + 1) + "\r\n$6\r\nMSETNX\r\n";
                    socket.request(request + b.pairs, ":1\r\n");
                    b.count = 0;
                    b.pairs.clear();
                    ++commands;
                };
                for (uint64_t id = worker; id < keys && !stop.load(); id += workers) {
                    auto key = raw_key(id);
                    auto& b = batches[tower::owner_for(key, owners)];
                    if (variable) {
                        auto encoded = bulk(key) + value(id);
                        // Reserve room for the RESP array header and MSETNX.
                        // A run of large values can reach 64 KiB before 32 pairs.
                        if (b.pairs.size() + encoded.size() > 65536 - 32)
                            flush(b);
                        b.pairs += encoded;
                    } else {
                        b.pairs += bulk(key);
                        b.pairs += value(id);
                    }
                    if (++b.count == (variable ? 32u : 7u))
                        flush(b);
                }
                for (auto& b : batches)
                    flush(b);
                return commands;
            } catch (...) {
                stop.store(true);
                throw;
            }
        }));
    }
    uint64_t commands = 0;
    for (auto& job : jobs)
        commands += job.get();
    control.request(size, ":" + std::to_string(keys) + "\r\n");
    return commands;
}
int main(int argc, char** argv) try {
    std::signal(SIGPIPE, SIG_IGN);
#ifdef TOWER_SCRATCH
    const bool calibrate = argc > 1 && std::string_view(argv[1]) == "--response-control";
    if (calibrate) {
        --argc;
        ++argv;
    }
#endif
    const bool owners = argc > 1 && std::string_view(argv[1]) == "--trace-owners";
    const bool client_only = argc > 1 && std::string_view(argv[1]) == "--trace-client";
    const bool trace_capacity = argc > 1 && std::string_view(argv[1]) == "--trace-capacity";
    const bool loopback = owners || client_only || trace_capacity ||
                          (argc > 1 && std::string_view(argv[1]) == "--trace-loopback");
    const bool relative_trace = argc > 1 && std::string_view(argv[1]) == "--trace-requests";
    bool trace = loopback || relative_trace;
    // Arrival logs reuse the bounded window samples. They need no server
    // instrumentation, absolute clock origin or TOWER.TRACE handshake.
    const bool arrivals = argc > 1 && std::string_view(argv[1]) == "--trace-arrivals";
    if (trace || arrivals) {
        --argc;
        ++argv;
    }
    int pause_us = 0;
    if (argc > 2 && std::string_view(argv[1]) == "--pause-us") {
        size_t used = 0;
        pause_us = std::stoi(argv[2], &used);
        if (!loopback || argv[2][used] || pause_us < 1 || pause_us > 1000000)
            return 2;
        argc -= 2;
        argv += 2;
    }
    bool probe = argc > 2 && std::string_view(argv[1]) == "--probe";
    bool ping = probe && std::string_view(argv[2]) == "ping";
    if (probe) {
        if (trace || (!ping && std::string_view(argv[2]) != "get"))
            return 2;
        argc -= 2;
        argv += 2;
    }
    bool capacity = trace_capacity;
    const bool churn = argc > 2 && std::string_view(argv[1]) == "--churn-ms";
    int ttl_ms = 0;
    if (churn) {
        size_t used = 0;
        ttl_ms = std::stoi(argv[2], &used);
        if (argv[2][used] || ttl_ms < 0 || ttl_ms > 60000)
            return 2;
        --argc;
        ++argv;
    }
    const bool mixed = churn || (argc > 1 && std::string_view(argv[1]) == "--mixed-records");
    const bool variable = argc > 1 && std::string_view(argv[1]) == "--versioned-mix";
    const bool versioned = variable || (argc > 1 && std::string_view(argv[1]) == "--versioned-capacity");
    if (mixed || versioned || (argc > 1 && std::string_view(argv[1]) == "--capacity")) {
        capacity = true;
        if ((trace && !(versioned && relative_trace) &&
             !((trace_capacity || relative_trace || client_only) && churn)) || probe)
            return 2;
        --argc;
        ++argv;
    }
    const bool sparse = variable && argc > 1 && std::string_view(argv[1]) == "--sparse-acks";
    if (sparse) {
        --argc;
        ++argv;
    }
    std::optional<uint64_t> live_first;
    if (argc > 2 && std::string_view(argv[1]) == "--live-range") {
        std::string_view first(argv[2]);
        auto end = first.data() + first.size();
        auto [p, ec] = std::from_chars(first.data(), end, live_first.emplace());
        if (!churn || ec != std::errc{} || p != end)
            return 2;
        argc -= 2;
        argv += 2;
    }
    int read_seconds = 0;
    if (argc > 2 && std::string_view(argv[1]) == "--read-seconds") {
        std::string_view arg(argv[2]);
        auto end = arg.data() + arg.size();
        auto [p, ec] = std::from_chars(arg.data(), end, read_seconds);
        if (!live_first || ec != std::errc{} || p != end || read_seconds < 1)
            return 2;
        argc -= 2;
        argv += 2;
    }
    char** capture_args = nullptr;
    if (argc > 4 && std::string_view(argv[1]) == "--capture-window") {
        if (!read_seconds)
            return 2;
        capture_args = argv + 2;
        argc -= 4;
        argv += 4;
    }
    const bool capture_attempts = argc > 1 && std::string_view(argv[1]) == "--capture-attempts";
    const bool capture_cpu = capture_attempts || (argc > 1 && std::string_view(argv[1]) == "--capture-cpu");
    if (capture_cpu) {
        if (!capture_args)
            return 2;
        --argc;
        ++argv;
    }
    int timing_fd = -1;
    bool cycle_timing = false;
#ifdef TOWER_SCRATCH
    cycle_timing = argc > 2 && std::string_view(argv[1]) == "--cycle-timing-fd";
#endif
    if (cycle_timing || (argc > 2 && std::string_view(argv[1]) == "--live-timing-fd")) {
        std::string_view fd(argv[2]);
        auto end = fd.data() + fd.size();
        auto [p, ec] = std::from_chars(fd.data(), end, timing_fd);
        if ((!live_first && !cycle_timing) || ec != std::errc{} || p != end || timing_fd < 3)
            return 2;
        argc -= 2;
        argv += 2;
    }
    const bool live_stages = argc > 1 && std::string_view(argv[1]) == "--live-stages";
    if (live_stages) {
        if (timing_fd < 0 && !capture_args)
            return 2;
        --argc;
        ++argv;
    }
    int preload_owners = 0;
    bench::SparseEpoch epoch;
    const bool continuous = sparse && argc > 3 && std::string_view(argv[1]) == "--sparse-continuous";
    const bool series = continuous || (sparse && argc > 3 && std::string_view(argv[1]) == "--sparse-epoch");
    uint64_t epoch_seconds = 0;
    if (series) {
        std::string_view number(argv[2]);
        auto end = number.data()+number.size();
        auto [p,ec] = std::from_chars(number.data(), end, continuous ? epoch_seconds : epoch.index);
        if (ec != std::errc{} || p != end || epoch.index >= bench::SparseEpoch::limit ||
            (continuous && (!epoch_seconds || epoch_seconds > 604800)))
            return 2;
        --argc;
        ++argv;
    }
    const bool prepare_only = argc > 2 && std::string_view(argv[1]) == "--prepare-msetnx";
    const bool paired = argc > 2 && std::string_view(argv[1]) == "--verify-paired";
    if (paired && !live_first)
        return 2;
    const bool verify = paired || (argc > 2 && std::string_view(argv[1]) == "--verify-mget");
    if (series || prepare_only || verify || (argc > 2 && std::string_view(argv[1]) == "--preload-msetnx")) {
        size_t used = 0;
        preload_owners = std::stoi(argv[2], &used);
        if ((!churn && !variable) || argv[2][used] || preload_owners < 1 || preload_owners > 64)
            return 2;
        argc -= 2;
        argv += 2;
    }
    bool dispatch_trace = argc > 1 && std::string_view(argv[1]) == "--trace-dispatch";
    if (dispatch_trace) {
        if (trace)
            return 2;
        --argc;
        ++argv;
    }
    bool local_windows = argc > 1 && std::string_view(argv[1]) == "--windows-local";
    const bool poll_gaps = argc > 1 && std::string_view(argv[1]) == "--windows-gaps";
    const bool streaming = argc > 1 && std::string_view(argv[1]) == "--windows-stream";
    const bool transfers = versioned && relative_trace && poll_gaps;
    const bool version_stream = versioned && streaming;
    if (variable && (!version_stream || !preload_owners || prepare_only || verify))
        return 2;
    if ((poll_gaps || streaming) && !transfers && !version_stream &&
        (!churn || (trace && !(poll_gaps && relative_trace))))
        return 2;
    bool windows = local_windows || poll_gaps || streaming || (argc > 1 && std::string_view(argv[1]) == "--windows");
    if (windows) {
        --argc;
        ++argv;
    }
    if (mixed && (!windows || dispatch_trace))
        return 2;
    if (probe && (windows || dispatch_trace))
        return 2;
    auto route_mode = bench::OwnerSockets::off;
    if (argc > 2 && std::string_view(argv[1]) == "--owner-sockets") {
        route_mode = bench::OwnerSockets::parse(argv[2]);
        argc -= 2;
        argv += 2;
    }
    const char* queue_path = nullptr;
    if (argc > 2 && std::string_view(argv[1]) == "--queue-origins") {
        if (!churn || prepare_only || !*argv[2])
            return 2;
        queue_path = argv[2];
        argc -= 2;
        argv += 2;
    }
    unsigned owner_window = 0;
    if (argc > 2 && std::string_view(argv[1]) == "--owner-window") {
        std::string_view value = argv[2];
        auto end = value.data() + value.size();
        auto [p, ec] = std::from_chars(value.data(), end, owner_window);
        if (ec != std::errc{} || p != end || !owner_window || owner_window > 256 ||
            !live_first || route_mode || read_seconds || queue_path)
            return 2;
        argc -= 2;
        argv += 2;
    }
    const bool owner_lanes = argc > 1 && std::string_view(argv[1]) == "--owner-lanes";
    if (owner_lanes) {
        --argc;
        ++argv;
    }
    const bool prepare_values = argc > 1 && std::string_view(argv[1]) == "--prepare-values";
    if (prepare_values) {
        if (!live_first || !streaming)
            return 2;
        --argc;
        ++argv;
    }
    const bool due_sends = argc > 1 && std::string_view(argv[1]) == "--due-sends";
    if (due_sends) {
        --argc;
        ++argv;
    }
    using bench::live::ReplyPoll;
    auto policy = ReplyPoll::disabled;
    if (argc > 2 && std::string_view(argv[1]) == "--poll-policy") {
#ifdef __linux__
        const std::string_view name(argv[2]);
        if (name == "spin")
            policy = ReplyPoll::spin;
        else if (name == "replies")
            policy = ReplyPoll::replies;
        else if (name == "idle")
            policy = ReplyPoll::idle;
        else if (name == "both")
            policy = ReplyPoll::both;
        else
            return 2;
        argc -= 2;
        argv += 2;
#else
        return 2;
#endif
    }
    const bool ordered_windows = churn && windows && !local_windows && !poll_gaps && !streaming &&
                                 !live_first && !route_mode && !queue_path && !prepare_only &&
                                 !preload_owners && (!trace || client_only || relative_trace);
    const bool arrival_depth = argc > 1 && std::string_view(argv[1]) == "--arrival-depth";
    if (arrival_depth) {
        if (!ordered_windows)
            return 2;
        --argc;
        ++argv;
    }
    unsigned pipeline_depth = 0;
    if (argc > 2 && std::string_view(argv[1]) == "--pipeline-depth") {
        std::string_view input(argv[2]);
        auto end = input.data()+input.size();
        auto [p,ec] = std::from_chars(input.data(), end, pipeline_depth);
        if (ec != std::errc{} || p != end || !pipeline_depth || pipeline_depth > 16 ||
            !(ordered_windows || (continuous && version_stream)))
            return 2;
        argc -= 2;
        argv += 2;
    }
    int poll_workers = 0;
    if (argc > 2 && std::string_view(argv[1]) == "--poll-workers") {
        size_t used = 0;
        poll_workers = std::stoi(argv[2], &used);
        if (argv[2][used] || poll_workers < 1 || pause_us)
            return 2;
        argc -= 2;
        argv += 2;
    }
    const bool pin_workers = argc > 1 && std::string_view(argv[1]) == "--pin-workers";
    if (pin_workers) {
        if (!live_first || !poll_workers)
            return 2;
        --argc;
        ++argv;
    }
    int watch_cpu = -1;
    if (argc > 2 && std::string_view(argv[1]) == "--watch-cpu") {
        size_t used = 0;
        watch_cpu = std::stoi(argv[2], &used);
        if (argv[2][used] || watch_cpu < 0 || (!streaming && !versioned) || !poll_workers)
            return 2;
        argc -= 2;
        argv += 2;
    }
    const bool watch_origin = argc > 1 && std::string_view(argv[1]) == "--watch-origin";
    if (watch_origin) {
        if (watch_cpu < 0)
            return 2;
        --argc;
        ++argv;
    }
    int report_cpu = -1;
    if (argc > 2 && std::string_view(argv[1]) == "--report-cpu") {
        size_t used = 0;
        report_cpu = std::stoi(argv[2], &used);
        if (argv[2][used] || report_cpu < 0 || watch_cpu < 0 || !streaming)
            return 2;
        argc -= 2;
        argv += 2;
    }
    const bool announce = argc > 1 && std::string_view(argv[1]) == "--announce-start";
    if (announce) {
        if (!churn || !poll_workers)
            return 2;
        --argc;
        ++argv;
    }
    int spin_us = 60;
    if (argc > 2 && std::string_view(argv[1]) == "--spin-us") {
        size_t used = 0;
        spin_us = std::stoi(argv[2], &used);
        if (poll_workers || argv[2][used] || spin_us < 0 || spin_us > 10000)
            return 2;
        argc -= 2;
        argv += 2;
    }
    const auto flag = argc > 1 ? std::string_view(argv[1]) : std::string_view{};
    bool tls = flag == "--tls", auth = tls || flag == "--auth";
    if (arrivals && ((!churn && !versioned) || !windows || local_windows || streaming || announce ||
                     prepare_only || timing_fd >= 0 || dispatch_trace))
        return 2;
    if (churn && !poll_workers)
        return 2;
    auto options = argv;
    int skip = tls ? 5 : auth ? 1 : 0;
    if (argc <= skip)
        return 2;
    argc -= skip;
    argv += skip;
    if (argc < 5 || (argc > 7 && argc != 9)) {
        std::cerr
            << "latency [--trace-requests | --trace-loopback | --trace-owners | --trace-client | "
               "--probe get|ping | --capacity | --versioned-capacity | --trace-capacity] [--pause-us N] "
               "[--trace-dispatch] [--windows | --windows-local] [--spin-us N | --poll-workers N] "
               "[--auth | --tls HOST CA CERT KEY] "
               "PORT CLIENTS RATE SECONDS [KEYS [VALUE_BYTES [HOT_KEYS HOT_PERCENT]]]\n"
               "latency [--trace-arrivals] --versioned-capacity --windows --poll-workers N [--watch-cpu N] "
               "[--tls HOST CA CERT KEY] PORT SOCKETS RATE SECONDS KEYS 8192 [HOT_KEYS HOT_PCT]\n"
               "latency {--versioned-capacity | --versioned-mix [--sparse-acks] --preload-msetnx OWNERS} --windows-stream --poll-workers N [--watch-cpu N] "
               "[--auth | --tls HOST CA CERT KEY] PORT SOCKETS RATE SECONDS KEYS 8192 [HOT_KEYS HOT_PCT]\n"
               "latency --versioned-mix --sparse-acks {--sparse-epoch INDEX OWNERS --windows-stream | "
               "--sparse-continuous INTERVAL_SECONDS OWNERS --windows-stream [--pipeline-depth 1..16]} --poll-workers N "
               "{--auth | --tls HOST CA CERT KEY} PORT SOCKETS RATE SECONDS KEYS 8192 [HOT_KEYS HOT_PCT]\n"
               "latency --trace-requests --versioned-capacity --windows-gaps --poll-workers N "
               "[--tls HOST CA CERT KEY] PORT SOCKETS RATE SECONDS KEYS 8192 [HOT_KEYS HOT_PCT]\n"
               "latency [--trace-arrivals] --churn-ms N --windows [--arrival-depth] [--pipeline-depth 1..16] --poll-workers N "
               "[--auth | --tls HOST CA CERT KEY] PORT 20 RATE SECONDS KEYS\n"
               "latency --mixed-records --windows [--spin-us N | --poll-workers N] "
               "[--auth | --tls HOST CA CERT KEY] PORT 20 RATE SECONDS KEYS\n"
               "latency [--trace-capacity | --trace-requests | --trace-arrivals | --trace-client] --churn-ms N [--preload-msetnx OWNERS | --prepare-msetnx OWNERS | --verify-mget OWNERS] {--windows | --windows-local | --windows-gaps | --windows-stream} [--owner-sockets single|mixed|local|next | --queue-origins FILE] --poll-workers N [--watch-cpu N [--watch-origin] [--report-cpu N]] [--announce-start] "
               "[--auth | --tls HOST CA CERT KEY] PORT 20|40|60 RATE SECONDS KEYS\n"
               "latency --churn-ms N --live-range FIRST [--read-seconds N [--capture-window FIRST LAST FILE [--capture-cpu | --capture-attempts] [--live-stages]]] [--live-timing-fd FD [--live-stages]] {--verify-mget | --verify-paired} OWNERS --windows-stream "
               "[--owner-sockets single|mixed|local|next | --queue-origins FILE | --owner-window N [--owner-lanes]] [--prepare-values [--due-sends | --poll-policy spin|replies|idle|both]] --poll-workers N [--pin-workers] --tls HOST CA CERT KEY PORT SOCKETS RATE SECONDS KEYS\n"
               "live SOCKETS must be a multiple of 20 from 20 to 500\n"
               "additional connections require --windows-stream without a clock observer\n";
        return 2;
    }
    int port = std::stoi(argv[1]), clients = std::stoi(argv[2]), rate = std::stoi(argv[3]),
        seconds = std::stoi(argv[4]);
    const auto keys = argc > 5 ? std::stoll(argv[5]) : 1000;
    // Keep the 20-lane arrival stream fixed. Additional sockets split each
    // lane by key, never by request, so independent workers cannot race a key.
    // Allow the largest complete set of 20 lanes below the server's
    // 512-client limit, leaving space for the independent control session.
    const bool split = streaming && !versioned && clients > mix::clients && clients % mix::clients == 0 &&
                       clients <= (live_first ? 500 : 60);
    const bool inbox_trace = live_first && split && timing_fd >= 0 && live_stages;
    if (timing_fd >= 0 && (owner_window || split) && !inbox_trace)
        return 2;
    using bench::live::DueSends;
    if (policy && (!live_first || !tls || !prepare_values || clients != 20 || poll_workers != 2 ||
                   route_mode || owner_window || due_sends || capture_args || watch_cpu >= 0))
        return 2;
    if (owner_window && (due_sends || owner_window > unsigned(clients)))
        return 2;
    if (owner_lanes && (!owner_window || !split || preload_owners < 2 ||
                        clients % (mix::clients * preload_owners)))
        return 2;
    if (due_sends && (!prepare_values || route_mode || clients != DueSends::workers * DueSends::width ||
                      poll_workers != DueSends::workers))
        return 2;
    if (route_mode && (!churn || !streaming || prepare_only || preload_owners < 2 || clients != mix::clients ||
                       trace || timing_fd >= 0 || watch_cpu >= 0 || queue_path || !auth))
        return 2;
    bench::OwnerSockets routes(route_mode, preload_owners);
    if (split && (watch_cpu >= 0 || prepare_only || keys < clients || poll_workers > mix::clients))
        return 2;
    if (mixed && (argc != 6 || (!split && clients != mix::clients) || rate % mix::clients ||
                  keys < mix::mutable_keys + 3))
        return 2;
    if (churn && (keys % mix::clients || (!live_first && keys > 4194304)))
        return 2;
#ifdef TOWER_SCRATCH
    tower::scratch::SocketTrace<tower::scratch::ClientSocket> socket_trace;
    const auto sockets = socket_trace.samples();
    tower::scratch::SocketTrace<tower::scratch::WorkerLog, 1> worker_trace("TOWER_SCRATCH_WORKER_FD");
    auto* worker_log = worker_trace.samples().empty() ? nullptr : worker_trace.samples().data();
    if (worker_log && sockets.empty())
        return 2;
    const bool poll_readiness = std::getenv("TOWER_SCRATCH_POLL") != nullptr;
    if ((poll_readiness && sockets.empty()) ||
        (!sockets.empty() && (!calibrate || !relative_trace || !poll_gaps || clients != 20)))
        return 2;
    if (calibrate && (!tls || !churn || live_first || local_windows || streaming ||
                      poll_workers != 2 || keys != 58000 || rate != 16000 || seconds != 60))
        return 2;
#endif
    const auto bytes = mixed ? 8192 : argc > 6 ? std::stoi(argv[6]) : 128;
    const auto hot_keys = argc == 9 ? std::stoll(argv[7]) : 0;
    const auto hot_pct = argc == 9 ? std::stoi(argv[8]) : 0;
    if (capacity && bytes != 8192)
        return 2;
    if (probe && (argc == 9 || (ping && argc != 5)))
        return 2;
    if (argc == 9 && (hot_keys < 1 || hot_keys >= keys || hot_pct < 1 || hot_pct > 99))
        return 2;
    if (keys < 1 || keys > 100000000000LL || bytes < 0 || bytes > 8192 || port < 1 ||
        port > 65535 || clients < 1 || (!split && clients > 64) || poll_workers > clients || rate < 1 || rate > 10000000 || seconds < 1 ||
        seconds > 604800)
        return 2;
    // A single socket owns every version of its keys. Only continuous
    // schedules can predict an earlier, still outstanding SET's value.
    // The streamed mixed-width run uses at most 64 MiB of ACKs. Keep
    // the existing 32 MiB ceiling for fixed-width and traced workloads.
    if (versioned && ((sparse ? !continuous && uint64_t(rate)*seconds > bench::SparseAcks::max_operations
                             : keys > (variable ? 8388608 : 4194304)) || keys % clients || hot_keys % clients ||
                      !windows || (pipeline_depth && !continuous) || trace_capacity ||
                      (version_stream && (!poll_workers || trace || dispatch_trace || watch_origin ||
                                          report_cpu >= 0 || (watch_cpu >= 0 && rate % clients))) ||
                      (relative_trace && (!transfers || !poll_workers))))
        return 2;
    if (series && (watch_cpu >= 0 || !auth))
        return 2;
    if (epoch.index)
        epoch.load(std::cin, preload_owners, keys, clients, rate, seconds, hot_keys, hot_pct);
    std::vector<uint64_t> acknowledged(versioned && !sparse ? keys : 0);
    std::optional<bench::SparseAcks> changes;
    std::optional<bench::Continuous> flow;
    if (continuous)
        flow.emplace(seconds, epoch_seconds, preload_owners, keys, clients, rate, hot_keys, hot_pct);
    else if (sparse)
        changes.emplace(clients, uint64_t(rate) * seconds);
    const auto version_at = [&](int lane, uint64_t key, size_t slot) {
        if (!sparse)
            return acknowledged[key];
        auto local = changes->get(lane, key);
        return local ? epoch.base() + local : epoch.index ? epoch.prior[slot] : uint64_t{0};
    };
#ifdef TOWER_WRITE_CLOCK
    if (!version_stream || !tls || std::string_view(options[2]) != "127.0.0.1" ||
        clients != 16 || rate != 16000 || seconds > 270 || keys != 8192 || watch_cpu != 7)
        return 2;
#endif
    std::vector<uint64_t> updated_reads(versioned ? clients : 0);
    std::optional<bench::live::Schedule> live;
    std::optional<bench::live::Values> values;
    bench::live::ReadInterval interval;
    if (read_seconds) {
        if (seconds <= read_seconds || (seconds - read_seconds) % 2 || split || timing_fd >= 0 ||
            queue_path || route_mode)
            return 2;
        interval.begin = uint64_t((seconds - read_seconds) / 2) * rate;
        interval.end = interval.begin + uint64_t(read_seconds) * rate;
    }
    if (live_first) {
        if (!verify || !tls || !streaming || watch_cpu >= 0 || announce || pause_us ||
            (split && queue_path))
            return 2;
        for (int i = 1; i < argc; ++i)
            if (std::string_view(argv[i]).find_first_not_of("0123456789") != std::string_view::npos)
                return 2;
        live.emplace(*live_first, keys, owner_lanes ? preload_owners : 0);
    }
    if (watch_cpu >= 0)
        bench::PollWatch::validate(poll_workers, watch_cpu, report_cpu);
    const auto cpus = pin_workers ? bench::PollWatch::worker_cpus(poll_workers) : std::vector<int>{};
    auto operations = int64_t(rate) * seconds;
#ifdef TOWER_PACKED_CLOCK
    if (!variable || !tls || std::string_view(options[2]) != "127.0.0.1" || preload_owners != 4 ||
        rate != 16000 || clients != 16 || poll_workers != 2 || watch_cpu != 7 || hot_keys ||
        !((seconds == 60 && keys == 4194304) || (seconds == 5 && keys == 65536)))
        return 2;
    struct Exchange {
        uint64_t due, sent, finish, id, op, owner;
    };
    tower::scratch::SocketTrace<Exchange, 960000> packed_clock("TOWER_PACKED_FD");
    auto exchanges = packed_clock.samples();
    if (exchanges.empty())
        return 2;
#endif
#ifdef TOWER_POLL_STEPS
    if (!relative_trace || !tls || !poll_gaps || !announce || poll_workers != 2 ||
        clients != 20 || operations > int64_t(tower::RequestTrace::group_limit))
        return 2;
    auto worker_log = std::make_unique<tower::scratch::WorkerLog>();
#endif
#ifdef TOWER_ADMISSION_CLOCK
    tower::scratch::SocketTrace<tower::scratch::ClientSocket, tower::scratch::arrival_limit>
        socket_trace("TOWER_TEST_SOCKET_FD");
    const auto sockets = socket_trace.samples();
    constexpr bool poll_readiness = false;
    if (sockets.size() != size_t(operations))
        return 2;
#endif
    // A bounded, same-host diagnostic. Publish the timing rows only after
    // all responses have been checked. The public stream format is unchanged.
    struct Timing {
        int64_t sent, finish, gap_end, gap;
    };
    static_assert(sizeof(Timing) == 32);
    // The split trace is indexed by original schedule slot. A worker
    // owns its slots exclusively, even if the ordered reporter stops
    // behind an exchange whose reply never arrives.
    struct InboxTiming {
        int64_t eligible, sent, finish, gap_end, gap, state;
    };
    static_assert(sizeof(InboxTiming) == 48);
    if (cycle_timing && (!local_windows || !churn || live_first || live_stages || tls ||
                         clients != 20 || poll_workers != 2 || rate != 16000 || seconds != 12))
        return 2;
    if (timing_fd >= 0) {
#ifdef __linux__
        struct stat st{};
        constexpr int seals = F_SEAL_GROW | F_SEAL_SHRINK | F_SEAL_SEAL;
        if ((!cycle_timing && std::string_view(options[2]) != "127.0.0.1") || operations > 262144 ||
            fcntl(timing_fd, F_GET_SEALS) != seals || fstat(timing_fd, &st) ||
            !S_ISREG(st.st_mode) || st.st_nlink ||
            st.st_size != off_t(8 + operations * (inbox_trace ? sizeof(InboxTiming) : sizeof(Timing))))
            return 2;
#else
        return 2;
#endif
    }
    if (live) {
        auto seed = std::getenv("TOWER_CAPACITY_SEED");
        values.emplace(seed ? seed : "");
    }
    std::vector<Timing> timings(timing_fd >= 0 && !inbox_trace ? operations : 0);
    std::vector<InboxTiming> inbox_timings(inbox_trace ? operations : 0);
    auto limit = owners || client_only || trace_capacity || dispatch_trace || (relative_trace && churn)
                     ? tower::RequestTrace::group_limit
                     : tower::RequestTrace::limit;
    // Matches the full-minute Linux request recorder in towerd_expiry.
    if (transfers)
        limit = 60 * 16000;
#ifdef TOWER_SCRATCH
    if (relative_trace && churn)
        limit = tower::scratch::trace_limit;
#endif
    // Pause just lane one at its first scheduled arrival at or after halfway.
    const auto pause_slot = ((operations + 2 * clients - 1) / (2 * clients)) * clients;
    if (pause_us && pause_slot + clients >= operations)
        return 2;
    int64_t pause_begin = 0, pause_end = 0;
    // Bound full arrival histories. Streaming instead uses one fixed queue per lane.
    if ((windows && !streaming && (operations > 4194304 || seconds > 3600)) ||
        (dispatch_trace && operations > int64_t(limit)))
        return 2;
    if (trace && operations > int64_t(limit))
        throw std::invalid_argument("trace limited to " + std::to_string(limit) + " timed operations");
    struct Sample {
        int64_t scheduled, sent, finish;
        bool get, accepted;
        uint8_t width;
        bool updated = false, expiring = false, missed = false, uncertain = false;
    };
    struct Pacing {
        int64_t prepared, awake;
    };
    using Queue = bench::SampleQueue<Sample>;
    auto queues = streaming ? std::make_unique<Queue[]>(clients) : nullptr;
    std::vector<Sample> samples(trace || dispatch_trace || (windows && !streaming) ? operations : 0);
    std::vector<Pacing> pacing(dispatch_trace ? operations : 0);
    // For gap diagnostics retain the largest interval between
    // attempts to progress this exchange, including the final socket call.
    struct CheckGap {
        int64_t ns = 0, end = 0;
    };
    std::vector<CheckGap> gaps((local_windows || poll_gaps || timing_fd >= 0) && poll_workers ? operations : 0);
    struct Transfer {
        int64_t written = 0, first = 0, checks = 0;
    };
    std::vector<Transfer> wire(transfers ? operations : 0);
#ifdef TOWER_SCRATCH
    // Reuse the measurements already needed for --windows-gaps. The
    // optional client-only copy is made after both workers have stopped.
    static_assert(sizeof(CheckGap) == 16);
    tower::scratch::SocketTrace<CheckGap> gap_trace("TOWER_SCRATCH_GAPS_FD");
    const auto recorded_gaps = gap_trace.samples();
    if (!recorded_gaps.empty() && (!relative_trace || !tls || !poll_gaps || poll_workers != 2 ||
                                   clients != 20 || rate != 16000 || gaps.size() > recorded_gaps.size()))
        return 2;
    // Each connection has one owner and at most one outstanding request.
    // Keep the second TCP_INFO probe outside the verified reply time.
    struct TcpSample {
        int64_t dispatch, sampled, written, finish, checked;
        uint32_t before, after;
    };
    static_assert(sizeof(TcpSample) == 48);
    tower::scratch::SocketTrace<TcpSample> tcp_trace("TOWER_SCRATCH_TCP_FD");
    const auto tcp = tcp_trace.samples();
    if (!tcp.empty() && (recorded_gaps.empty() || !sockets.empty()))
        return 2;
#endif
    bench::live::Capture capture;
    if (capture_args)
        capture.open(capture_args, rate, seconds, capture_cpu, capture_attempts);
    auto flush_stream = [&] {
        if (streaming && !std::cout.flush())
            throw std::runtime_error("incomplete streaming output");
    };
    if (probe)
        std::cout << (ping ? "ping_only=1 " : "get_only=1 ");
    std::cout << "keys=" << (ping ? 0 : keys)
              << (mixed || variable ? " max_value_bytes=" : " value_bytes=") << (ping ? 0 : bytes)
              << " clients=" << clients
              << " rate=" << rate << " seconds=" << seconds;
    if (live)
        std::cout << " capacity=1 live_format=" << (read_seconds ? 4 : owner_lanes ? 5 : split ? 3 : 2)
                  << " live_first=" << live->first
                  << " max_key_bytes=8 write_keys=" << keys << " churn_ms=" << ttl_ms;
    else if (churn)
        std::cout << " capacity=1 mixed_records=1 max_key_bytes=256 write_keys=" << keys
                  << " churn_ms=" << ttl_ms;
    else if (mixed)
        std::cout << " capacity=1 mixed_records=1 max_key_bytes=256 write_keys=" << mix::mutable_keys;
    else if (capacity)
        std::cout << " capacity=1 key_bytes=256";
    if (versioned)
        std::cout << " versioned=1";
    if (variable)
        std::cout << " version_mix=1";
    if (sparse)
        std::cout << " sparse_acks=1";
    if (continuous)
        std::cout << " epoch_seconds=" << epoch_seconds;
    else if (series)
        std::cout << " sparse_epoch=" << epoch.index;
    if (read_seconds)
        std::cout << " read_seconds=" << read_seconds;
    if (capture_cpu)
        std::cout << " capture_cpu=" << (capture_attempts ? 2 : 1);
    if (capture_args && live_stages)
        std::cout << " capture_stages=1";
    if (capture_args)
        std::cout << " capture_first=" << capture.first << " capture_last=" << capture.last;
    if (owner_window)
        std::cout << " owner_window=" << owner_window;
    if (owner_lanes)
        std::cout << " owner_lanes=1";
    if (pin_workers)
        std::cout << " pin_workers=1";
    if (due_sends)
        std::cout << " due_sends=" << DueSends::limit;
    if (policy)
        std::cout << " poll_policy=" << policy;
    if (prepare_values)
        std::cout << " prepare_depth=" << bench::live::PayloadQueue::depth;
    if (split)
        std::cout << " key_lanes=" << mix::clients;
    if (route_mode)
        std::cout << " owner_sockets=" << int(route_mode) << " sockets=" << clients * routes.width();
    if (preload_owners)
        std::cout << " preload_owners=" << preload_owners;
    if (prepare_only)
        std::cout << " prepare_only=1";
    if (verify)
        std::cout << " verify_preload=1";
    if (paired)
        std::cout << " paired_pttl=1";
    if (dispatch_trace)
        std::cout << " trace_dispatch=1";
    if (windows)
        std::cout << " windows=1";
    if (arrival_depth)
        std::cout << " arrival_depth=1";
    if (pipeline_depth)
        std::cout << " pipeline_depth=" << pipeline_depth;
    if (streaming)
        std::cout << " stream_slots=" << Queue::capacity;
    if (watch_cpu >= 0)
        std::cout << " watch_cpu=" << watch_cpu;
    if (report_cpu >= 0)
        std::cout << " report_cpu=" << report_cpu;
    if (poll_gaps)
        std::cout << " poll_gaps=1";
    if (transfers)
        std::cout << " transfers=1";
    if (poll_workers)
        std::cout << " poll_workers=" << poll_workers;
    if (spin_us != 60)
        std::cout << " spin_us=" << spin_us;
    if (hot_keys)
        std::cout << " hot_keys=" << hot_keys << " hot_percent=" << hot_pct;
    std::cout << std::endl;
    flush_stream();
    const std::string get = "*2\r\n$3\r\nGET\r\n", set = "*3\r\n$3\r\nSET\r\n", ok = "+OK\r\n";
    const auto raw_key = [capacity, mixed, &live](uint64_t id) {
        if (live)
            return bench::live::little(live->first + id);
        if (!capacity)
            return "bench:" + std::to_string(id);
        std::string bytes(mixed ? mix::key_sizes[mix::width(id)] : 256, '\0');
        for (size_t j = 0; j < 8; ++j)
            bytes[j] = static_cast<char>(id >> (8 * j));
        for (size_t j = 8; j < bytes.size(); ++j)
            bytes[j] = static_cast<char>(j - 8);
        return bytes;
    };
    const auto key = [&](uint64_t id) { return bulk(raw_key(id)); };
    const auto value = [bytes, mixed, versioned, variable, &live, &values](uint64_t id, uint64_t version = 0) {
        if (live)
            return bulk(values->payload(live->first + id, version));
        if (versioned) {
            auto payload = bench::live::little(id) + bench::live::little(version);
            payload.resize(variable ? version_sizes[version_class(id)] : 8192);
            for (size_t n = 16; n < payload.size(); n *= 2)
                std::memcpy(payload.data() + n, payload.data(), n);
            return bulk(payload);
        }
        std::string payload(mixed ? mix::value_sizes[mix::width(id)] : bytes, 'x');
        if (mixed)
            for (size_t j = 0; j < sizeof(version); ++j)
                payload[sizeof(id) + j] = static_cast<char>(version >> (8 * j));
        for (size_t j = 0; j < std::min(payload.size(), sizeof(id)); ++j)
            payload[j] = static_cast<char>(id >> (8 * j));
        return bulk(payload);
    };
    bench::Endpoint endpoint(port);
    if (tls)
        endpoint.tls(options[2], options[3], options[4], options[5]);
#ifdef TOWER_PUBLICATION_CUT
    if (!tls || !relative_trace || !poll_gaps || poll_workers != 2 || clients != 20 ||
        rate != 16000 || keys != 58000 || seconds != 60 || ttl_ms != 100 || live || split ||
        route_mode || preload_owners || endpoint.address.sin_addr.s_addr != htonl(INADDR_LOOPBACK))
        throw std::invalid_argument("publication witness requires the local mixed workload");
#endif
    std::atomic<bool> unexpected_failure{false};
    if ((loopback || local_windows) && endpoint.address.sin_addr.s_addr != htonl(INADDR_LOOPBACK))
        throw std::invalid_argument("local timing requires the 127.0.0.1 fixture");
    if (auth) {
        auto password = std::getenv("TOWER_PASSWORD");
        if (!password || !*password)
            throw std::invalid_argument("set TOWER_PASSWORD for authenticated benchmarks");
        endpoint.auth = "*2\r\n$4\r\nAUTH\r\n" + bulk(password);
    }
    std::optional<bench::QueueOrigins> origins;
    if (queue_path)
        origins.emplace(queue_path, clients);
    bench::Connection preload(endpoint);
    if (route_mode && !verify)
        routes.socket_owner(preload); // Reject incompatible servers before the first MSETNX.
    if (epoch.index) {
        std::cout << "RESUME base=" << epoch.base() << std::endl;
    } else if (preload_owners) {
        auto begin = Clock::now();
        auto groups = grouped_preload(endpoint, preload, preload_owners, keys, raw_key, value, verify, paired, variable);
        std::cout << "PRELOAD groups=" << groups << " elapsed_ns=" << ns(Clock::now() - begin)
                  << std::endl;
        if (prepare_only)
            return std::cout.flush() ? 0 : 1;
    } else {
        for (int64_t i = 0; !ping && i < keys; ++i)
            preload.request(set + key(i) + value(i), ok);
    }
    std::vector<mix::State> states(churn && !live ? keys : 0);
    std::vector<bench::live::History> history(live ? clients : 0);
    const auto px = bulk("PX") + bulk(std::to_string(ttl_ms));
    // A worker exclusively owns each of its sockets. Share the large
    // histograms within that worker, never the socket's ACK history.
    const int workers = poll_workers ? poll_workers : clients;
    using bench::live::OwnerWindow;
    auto gates = owner_window ? std::make_unique<OwnerWindow[]>(preload_owners) : nullptr;
    std::vector<SocketStats> stats(clients);
    std::vector<Histograms> histograms(workers);
    std::vector<Samples> refused(capacity ? workers : 0);
    std::vector<Samples> hot(hot_keys ? workers : 0), cold(hot_keys ? workers : 0);
    // Finish handshakes and AUTH before starting the arrival schedule.
    std::vector<std::unique_ptr<bench::Connection>> connections;
#ifdef TOWER_SEGMENTS
    if (!tls || !arrival_depth || !(arrivals || relative_trace) || !churn || pipeline_depth ||
        clients != 20 || poll_workers != 2 || policy || due_sends || route_mode || live_first)
        throw std::invalid_argument("segment test requires serial mixed TLS connections");
    endpoint.segment_size = bench::segments::requested();
    std::vector<bench::segments::Visit> receives(relative_trace ? operations : 0);
    std::vector<tcp_info> initial_segments;
#endif
    for (int i = 0; i < clients; ++i) {
        const size_t count = route_mode ? routes.width() : 1;
        for (size_t j = 0; j < count; ++j) {
            auto& socket = *connections.emplace_back(std::make_unique<bench::Connection>(endpoint));
            if (route_mode)
                routes.attach(i, socket);
#if defined(TOWER_WRITE_CLOCK) || defined(TOWER_PACKED_CLOCK)
            if (version_stream)
#else
            if ((trace && !client_only) || live_stages)
#endif
                socket.request("*2\r\n" + bulk("TOWER.TRACE") + bulk(std::to_string(i + 1)), ok);
            if (poll_workers)
                socket.enable_polling();
#ifdef TOWER_SEGMENTS
            if (relative_trace)
                socket.receive_stamps();
            initial_segments.push_back(socket.segment_info());
#endif
        }
    }
    if (route_mode)
        routes.begin(preload);
#ifdef TOWER_SCRATCH
    auto calibration = calibrate ? bench::response_control(connections, key, value) : std::string{};
#endif
    std::atomic<bool> failed{false};
    std::string first_error;
    auto start = Clock::now() + milliseconds(300);
    // Allow a local companion to schedule an independent connection stream.
    if (announce || read_seconds)
        std::cout << "SCHEDULE_NS " << ns(start.time_since_epoch()) << std::endl;
#ifdef TOWER_SCRATCH
    std::cout << calibration;
#endif
    const auto deadline = start + std::chrono::seconds(seconds);
    // One command per lane object. The optional pipeline keeps a bounded
    // ring of these objects on the thread that owns its socket and ledger.
    struct Lane {
        int64_t slot;
        bench::Connection* socket = nullptr;
        bench::live::CaptureRow* record = nullptr;
        std::mt19937 rng, cohort;
        size_t version_key = 0;
        uint64_t predicted = 0;
        bool read = false, popular = false, previous_read = false;
        bool waiting_value = false, due_without_value = false;
        unsigned refusal = 0;
        size_t destination = 0;
        OwnerWindow::Ticket ticket;
        uint64_t deferred = 0, overdue = 0;
        uint8_t width = 0;
        mix::State* state = nullptr;
        int ttl = 0;
        uint32_t wall_sent_ms = 0;
        Clock::time_point target, sent, last_check, released{};
        std::string command, data;
        std::optional<bench::Connection::Exchange> pending;
        explicit Lane(int i) : slot(i), rng(42 + i), cohort(1042 + i) {}
    };
    auto connection = [&](int64_t slot) -> int {
        if (live && split)
            return int(live->socket(slot, clients / mix::clients));
        return split ? int(mix::churn_key(slot, keys) % clients) : int(slot % clients);
    };
    auto seek = [&](int i, int64_t slot) {
        // A key ID is congruent to its original lane modulo 20.
        if (owner_lanes) {
            const auto groups = clients / mix::clients, bucket = i / mix::clients / preload_owners;
            // There may be no key for this socket. In any seven rounds
            // each lane writes at least once. A full rotation visits every key.
            const auto end = std::min<int64_t>(operations, slot + 7 * keys);
            for (; slot < end; slot += mix::clients) {
                const auto pos = live->position(slot);
                if (int(pos % (groups / preload_owners)) == bucket &&
                    int(live->group(i % mix::clients, pos, groups)) == i / mix::clients)
                    return slot;
            }
            return operations;
        }
        while (split && slot < operations && connection(slot) != i)
            slot += mix::clients;
        return slot;
    };
    std::vector<Lane> lanes;
    lanes.reserve(clients);
    for (int i = 0; i < clients; ++i) {
        lanes.emplace_back(i);
        if (epoch.index) {
            lanes.back().rng.seed(epoch.seed() + 42 + i);
            lanes.back().cohort.seed(epoch.seed() + 1042 + i);
        }
        if (!route_mode)
            lanes.back().socket = connections[i].get();
        if (split)
            lanes.back().slot = seek(i, i % mix::clients);
    }
    // Keep value generation off socket workers without changing which
    // version is expected. A backed-up lane cannot block other lanes.
    using PayloadQueue = bench::live::PayloadQueue;
    auto payloads = prepare_values ? std::make_unique<PayloadQueue[]>(clients) : nullptr;
    std::jthread producer;
    if (payloads) {
        producer = std::jthread([&](std::stop_token stop) {
            try {
                if (pin_workers)
                    bench::PollWatch::pin_thread(cpus.back());
                std::vector<int64_t> next(clients);
                for (int i = 0; i < clients; ++i)
                    next[i] = split ? seek(i, i % mix::clients) : i;
                for (int64_t remaining = operations; remaining && !stop.stop_requested() && !failed;) {
                    bool advanced = false;
                    for (int i = 0; i < clients; ++i) {
                        auto& slot = next[i];
                        if (slot >= operations)
                            continue;
                        if (payloads[i].offer(slot, [&] {
                                auto target = interval.target(*live, slot);
                                auto logical = interval.mixed_slot(slot);
                                auto read = interval.contains(slot) || !mix::churn_write(logical);
                                auto data = value(target.offset, read ? target.version : logical + 1);
                                // Publish this timestamp through the same release/acquire as the bytes.
                                if (capture_args)
                                    if (auto* row = capture.at(slot))
                                        row->generated = ns(Clock::now() - start);
                                return data;
                            })) {
                            slot = split ? seek(i, slot + mix::clients) : slot + clients;
                            --remaining;
                            advanced = true;
                        }
                    }
                    if (!advanced)
                        std::this_thread::sleep_for(microseconds(25));
                }
                if (pin_workers)
                    bench::PollWatch::verify_cpu(cpus.back());
            } catch (const std::exception& e) {
                unexpected_failure = true;
                if (!failed.exchange(true))
                    first_error = std::string("preparing live values: ") + e.what();
            }
        });
    }
    auto prepare = [&](int i, Lane& l) {
        auto j = l.slot;
        if (capture_args)
            l.record = capture.at(j);
        l.target = start + nanoseconds((j / rate) * 1000000000LL + (j % rate) * 1000000000LL / rate);
        if (payloads) {
            if (!payloads[i].take(j, l.data)) {
                if (!l.waiting_value)
                    ++l.deferred;
                l.waiting_value = true;
                if (!l.due_without_value && Clock::now() >= l.target) {
                    l.due_without_value = true;
                    ++l.overdue;
                }
                return;
            }
            if (l.record)
                l.record->empty = l.due_without_value ? 2 : int(l.waiting_value);
            l.waiting_value = l.due_without_value = false;
        }
        // All pipeline slots on a connection share one random sequence.
        // Only predictions and wire buffers are specific to each slot.
        auto& draws = flow ? lanes[i] : l;
        if (flow)
            flow->reseed(j, i, draws.rng, draws.cohort);
        uint64_t k = bench::draw_key(draws.rng, keys);
        if (churn) {
            const auto logical = interval.mixed_slot(j);
            l.read = interval.contains(j) || !mix::churn_write(logical);
            if (live) {
                auto target = interval.target(*live, j);
                k = target.offset;
                if (l.read)
                    l.state = &history[i].before(target.version, ttl_ms);
                l.width = 2;
            } else {
                k = mix::churn_key(j, keys);
                l.state = &states[k];
                l.width = mix::width(k);
            }
            l.ttl = !l.read && mix::timed(logical) ? ttl_ms : 0;
            if (!payloads)
                l.data = value(k, l.read ? l.state->version : logical + 1);
        } else if (mixed) {
            const int id = mix::write_key(j);
            l.read = id < 0;
            k = l.read ? mix::mutable_keys + k % (keys - mix::mutable_keys) : uint64_t(id);
            l.width = mix::width(k);
            l.data = value(k, l.read ? 0 : j + 1);
        } else {
            l.popular = hot_keys && int(draws.cohort() % 100) < hot_pct;
            if (l.popular)
                k %= hot_keys;
            else
                k = hot_keys + k % (keys - hot_keys);
            l.read = draws.rng() % 100 < 85 || probe;
            if (versioned) {
                // Both ranges contain a whole number of stripes. Keep
                // the same RNG calls and popularity decisions as capacity.
                const auto base = l.popular ? 0 : hot_keys;
                const auto width = l.popular ? hot_keys : keys - hot_keys;
                k = base + ((k - base) % (width / clients)) * clients + i;
                l.version_key = k;
                if (variable)
                    l.width = version_class(k);
                l.predicted = flow ? flow->prepare(j, i, l.read) :
                              l.read ? version_at(i, k, j) : epoch.base() + uint64_t(j + 1);
                l.data = value(k, l.predicted);
            } else
                l.data = ping ? std::string("+PONG\r\n") : value(k);
        }
        if (gates)
            l.destination = tower::owner_for(raw_key(k), preload_owners);
        if (route_mode) {
            auto bytes = raw_key(k);
            l.socket = routes.select(j, bytes, l.read);
            l.command = l.read ? get + bulk(bytes) : set + bulk(bytes) + l.data;
        } else {
            l.command = ping ? std::string("*1\r\n$4\r\nPING\r\n")
                             : l.read ? get + key(k) : set + key(k) + l.data;
        }
        if (l.ttl) {
            l.command[1] = '5';
            l.command += px;
        }
        if (l.record)
            l.record->prepared = ns(Clock::now() - start);
        if (dispatch_trace)
            pacing[j].prepared = ns(Clock::now() - start);
    };
    auto wall_ms = [] {
        return uint32_t(duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count());
    };
    std::vector<bench::RequestPipeline<Lane>> pipelines(pipeline_depth ? clients : 0);
    auto current_value = [&](int64_t slot, uint64_t version) {
        return value(mix::churn_key(slot, keys), version);
    };
    auto complete = [&](int worker, int i, Lane& l, bool accepted, Clock::time_point finish) {
        const auto target = l.target, sent = l.sent;
#ifdef TOWER_PACKED_CLOCK
        exchanges[l.slot] = {tower::scratch::stamp(target), tower::scratch::stamp(sent),
                             tower::scratch::stamp(finish), l.version_key, l.read ? 1u : 2u,
                             tower::owner_for(raw_key(l.version_key), 4)};
#endif
        if (flow)
            updated_reads[i] += flow->confirm(i, l.version_key, l.predicted, l.read, accepted);
        else if (versioned) {
            if (l.read)
                updated_reads[i] += version_at(i, l.version_key, l.slot) != 0;
            else if (accepted) {
                if (sparse)
                    changes->accept(i, l.version_key, l.slot + 1);
                else
                    acknowledged[l.version_key] = l.slot + 1;
            }
        }
        if (inbox_trace) {
            const auto& gap = gaps[l.slot];
            auto& row = inbox_timings[l.slot];
            row.finish = ns(finish - start);
            row.gap_end = gap.end;
            row.gap = gap.ns;
            row.state = 1; // published only after verification
        }
        Sample current;
        if (!samples.empty() || streaming) {
            auto& s = streaming ? current : samples[l.slot];
            s = {ns(target - start), ns(sent - start), ns(finish - start), l.read, accepted, l.width};
        }
        if (churn) {
            auto& s = streaming ? current : samples[l.slot];
            if (l.read) {
                s.updated = l.state->version != 0;
                s.expiring = l.state->expiring;
                s.missed = l.pending->missed;
                try {
                    s.uncertain = l.state->check(s.missed, sent, finish);
                } catch (const std::runtime_error& e) {
                    const auto wall = wall_ms();
                    throw std::runtime_error(std::string(e.what()) + " key_id=" +
                        std::to_string(live ? live->first + interval.target(*live, l.slot).offset : mix::churn_key(l.slot, keys)) +
                        l.state->context(ttl_ms, sent, finish, wall) +
                        " client_end_ns=" + std::to_string(ns(finish.time_since_epoch())));
                }
            } else if (accepted) {
                s.expiring = l.ttl != 0;
                if (live)
                    history[i].acknowledge(interval.mixed_slot(l.slot) + 1, l.ttl, sent, finish, l.wall_sent_ms);
                else
                    l.state->acknowledge(l.slot + 1, l.ttl, sent, finish, l.wall_sent_ms);
            } else if (live) {
                // Skipping a write would invalidate every later derived version.
                throw std::runtime_error("live SET refused at slot " + std::to_string(l.slot));
            }
        }
        if (streaming)
            queues[i].push(current);
        auto& m = stats[i];
        if (auto* row = l.record) {
            row->slot = l.slot;
            row->get = l.read;
            row->previous = l.slot < clients ? 0 : ns(m.last - start);
        }
        if (l.read) {
            // The previous use of this slot is exactly one window back.
            auto ready = std::max(target, pipeline_depth ? l.released : m.last);
            if (ready > target)
                ++(l.previous_read ? m.after_get : m.after_set);
            m.blocked_ns += ns(ready - target);
            m.other_ns += ns(sent - ready);
        }
        l.previous_read = l.read;
        l.released = finish;
        m.last = finish;
        if (finish <= deadline) {
            ++(accepted ? m.in_window : m.refused_in_window);
            if (live && split && !l.read && accepted)
                ++m.live_sets_in_window;
        }
        auto record = [&](Samples& s) {
            s.schedule.add(ns(sent - target));
            s.elapsed.add(ns(finish - target));
            s.roundtrip.add(ns(finish - sent));
        };
        ++(!accepted ? m.refused : l.read ? m.gets : m.puts);
        auto& hist = histograms[worker];
        record(!accepted ? refused[worker] : l.read ? hist.gets : hist.puts);
        if (hot_keys && l.read) {
            record(l.popular ? hot[worker] : cold[worker]);
            m.late.add(ns(sent - target), ns(finish - sent));
        }
        l.slot = split ? seek(i, l.slot + mix::clients) : l.slot + clients;
    };
    auto check_gap = [&](Lane& l, Clock::time_point at) {
        auto& gap = gaps[l.slot];
        auto elapsed = ns(at - l.last_check);
        if (elapsed > gap.ns)
            gap = {elapsed, ns(at - start)};
        l.last_check = at;
    };
    std::vector<Samples> widths(variable ? version_sizes.size() : mixed ? mix::value_sizes.size() : 0);
    std::array<uint64_t, version_sizes.size()> width_late{};
    std::vector<Samples> outcomes(churn ? 2 : 0);
    uint64_t ttl_writes = 0, ttl_reads = 0, updated = 0, uncertain = 0;
    // The reporter independently reconstructs each socket's last
    // in-window round from the ordered samples for the split live ledger.
    std::vector<uint64_t> last_round(clients);
    LateGets late_gets;
    uint64_t late_blocked = 0, prior_ns = 0;
    std::array<int64_t, mix::mutable_keys> latest{};
    std::array<DueSends, DueSends::workers> priorities{};
    std::array<ReplyPoll, 2> pollers{};
    std::unique_ptr<bench::PollWatch> watch;
    if (watch_cpu >= 0)
        watch = std::make_unique<bench::PollWatch>(workers, clients, watch_cpu, start, report_cpu);
    std::vector<std::jthread> pool;
    for (int w = 0; w < workers; ++w)
        pool.emplace_back([&, w] {
            int i = w;
            try {
                if (!poll_workers) {
                    auto& l = lanes[i];
                    while (l.slot < operations && !failed) {
                        prepare(i, l);
                        std::this_thread::sleep_until(l.target - microseconds(spin_us));
                        if (dispatch_trace)
                            pacing[l.slot].awake = ns(Clock::now() - start);
                        while (Clock::now() < l.target) {
                        }
                        if (pause_us && l.slot == pause_slot) {
                            pause_begin = ns(Clock::now() - start);
                            std::this_thread::sleep_for(microseconds(pause_us));
                            pause_end = ns(Clock::now() - start);
                        }
                        l.sent = Clock::now();
                        bool accepted = connections[i]->request(l.command, l.read ? l.data : ok,
                                                                capacity && !l.read);
                        complete(w, i, l, accepted, Clock::now());
                    }
                    return;
                }
                if (pin_workers)
                    bench::PollWatch::pin_thread(cpus[w]);
                if (pipeline_depth) {
                    for (i = w; i < clients; i += workers)
                        pipelines[i].init(i, pipeline_depth, operations, *connections[i], prepare);
                    std::this_thread::sleep_until(start - milliseconds(1));
                    bool active = true;
                    while (active && !failed) {
                        active = false;
                        for (i = w; i < clients; i += workers) {
                            auto& queue = pipelines[i];
                            if (!queue.active(operations))
                                continue;
                            active = true;
                            queue.visit(i, clients, operations, prepare, current_value, wall_ms, ok,
                                        [&](Lane& l, bool accepted, Clock::time_point finish) {
                                            complete(w, i, l, accepted, finish);
                                        });
                        }
                    }
                    return;
                }
                bench::live::WorkerVisits visits(capture_cpu ? bench::live::WorkerVisits::thread_ns : nullptr);
                // Whole rounds only. Keep observing until the last recorded
                // reply, even when it drains after the selected seconds.
                int64_t remaining = capture_args ? int64_t(capture.last - capture.first + 1)
                    * rate / clients * ((clients - 1 - w) / workers + 1) : 0;
                auto* progress = watch ? &watch->workers[w] : nullptr;
#if defined(TOWER_SCRATCH) || defined(TOWER_POLL_STEPS)
                tower::scratch::WorkerProgress steps(worker_log ? &worker_log->threads[w] : nullptr);
#endif
                int active = 0;
                for (i = w; i < clients; i += workers) {
                    if (lanes[i].slot < operations) {
                        prepare(i, lanes[i]);
                        ++active;
                    }
                }
                i = w;
                std::this_thread::sleep_until(start - milliseconds(1));
                auto* poller = policy ? &pollers[w] : nullptr;
                if (poller)
                    poller->begin();
                while (active && !failed) {
                    if (poller)
                        poller->sweep();
                    if (due_sends)
                        priorities[w].plan(w, lanes, operations, Clock::now());
                    for (int lane = w; lane < clients; lane += workers) {
                        i = due_sends ? priorities[w].order[lane / DueSends::workers] : lane;
                        auto& l = lanes[i];
                        if (l.slot >= operations)
                            continue;
                        if (l.waiting_value) {
                            prepare(i, l);
                            if (l.waiting_value) {
                                if (poller)
                                    poller->arrival(l.target);
                                if (remaining && (visits.last || l.record))
                                    visits.mark(ns(Clock::now() - start));
                                continue;
                            }
                        }
                        const auto now = Clock::now();
#if defined(TOWER_SCRATCH) || defined(TOWER_POLL_STEPS)
                        if (worker_log)
                            steps.mark(ns(now.time_since_epoch()), l.slot, !l.pending ?
                                (now < l.target ? 'I' : 'W') : l.pending->remaining.empty() ? 'R' : 'W');
#endif
                        if (remaining && (visits.last || l.record))
                            visits.mark(ns(now - start));
                        if (progress)
                            progress->sample(now);
                        if (!l.pending) {
                            if (now < l.target) {
                                if (poller)
                                    poller->arrival(l.target);
                                continue;
                            }
                            // The original arrival remains l.target, so any
                            // wait for capacity is charged to dispatch.
                            if (gates && !gates[l.destination].admit(l.ticket, owner_window, ns(now - start)))
                                continue;
                            l.sent = now;
                            if (inbox_trace) {
                                auto& row = inbox_timings[l.slot];
                                row.sent = ns(now - start);
                                row.eligible = gates ? int64_t(l.ticket.since) : row.sent;
                                row.state = 2; // issued, reply unresolved
                            }
                            if (l.ttl)
                                l.wall_sent_ms = wall_ms();
                            if (dispatch_trace)
                                pacing[l.slot].awake = ns(now - start);
                            l.pending.emplace(l.command, l.read ? l.data : ok, capacity && !l.read, true, now);
                            l.pending->live_start = live.has_value();
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK)
                            if (!sockets.empty()) {
                                auto& sample = sockets[l.slot];
                                sample.slot = l.slot + 1;
                                sample.dispatch = tower::scratch::stamp(now);
                                l.pending->timing = &sample;
                                l.pending->poll_readiness = poll_readiness;
                            }
#endif
#ifdef TOWER_SCRATCH
                            if (!tcp.empty()) {
                                auto& sample = tcp[l.slot];
                                sample.dispatch = ns(now - start);
                                sample.before = l.socket->retransmissions();
                                sample.sampled = ns(Clock::now() - start);
                            }
#endif
                            if (churn && l.read)
                                l.pending->may_miss = l.state->expiring;
                            l.last_check = now;
                        }
                        auto previous = l.last_check;
                        if (!gaps.empty())
                            check_gap(l, now);
                        else
                            l.last_check = now;
                        bool done;
                        Clock::time_point finish;
#ifdef TOWER_SEGMENTS
                        if (!receives.empty()) {
                            auto& visit = receives[l.slot];
                            visit.gap = std::max(visit.gap, uint64_t(ns(now-previous)));
                            if (l.pending->remaining.empty())
                                visit.attempt(*l.socket, tower::scratch::stamp(now));
                        }
#endif
                        if (transfers) {
                            // Mark the completion of the last write and of the
                            // first successful read. A check may return WANT.
                            auto& x = wire[l.slot];
                            const bool writing = !l.pending->remaining.empty();
                            if (!writing && !x.first)
                                ++x.checks;
                            bool moved;
                            done = l.socket->advance(*l.pending, now, previous, &moved);
                            if (done || moved) {
                                finish = Clock::now();
                                if (writing && l.pending->remaining.empty())
                                    x.written = ns(finish-start);
                                if (!writing && !x.first)
                                    x.first = ns(finish-start);
                            }
                        } else if (capture_attempts && l.record) {
                            bool moved;
                            const bool writing = !l.pending->remaining.empty();
                            const auto outer = Clock::now();
                            const auto before = bench::live::WorkerVisits::thread_ns();
                            const auto begin = Clock::now();
                            done = l.socket->advance(*l.pending, now, previous, &moved);
                            finish = Clock::now();
                            const auto after = bench::live::WorkerVisits::thread_ns();
                            const auto stop = Clock::now();
                            capture.attempt(l.slot).observe(writing, moved, ns(outer-start), ns(begin-start),
                                                            ns(finish-start), ns(stop-start), before, after);
                        } else if (poller) {
                            pollfd hint{};
                            done = l.socket->advance(*l.pending, now, previous, nullptr, &hint);
                            if (done)
                                finish = Clock::now();
                            poller->visit(hint);
                        } else {
                            done = l.socket->advance(*l.pending, now, previous);
                            if (done || l.record)
                                finish = Clock::now();
                        }
                        if (l.record)
                            l.record->visit(ns(now - start), ns(finish - start), l.pending->remaining.empty());
                        if (!done) {
#ifdef TOWER_SCRATCH
                            if (!tcp.empty() && !tcp[l.slot].written && l.pending->remaining.empty())
                                tcp[l.slot].written = ns(Clock::now() - start);
#endif
                            continue;
                        }
                        if (l.record) {
                            visits.complete(*l.record, capture.bound(l.slot));
                            --remaining;
                        }
#ifdef TOWER_SEGMENTS
                        if (!receives.empty()) {
                            auto& visit = receives[l.slot];
                            visit.gap = std::max(visit.gap, uint64_t(ns(finish-now)));
                            visit.finish(*l.socket);
                        }
#endif
#ifdef TOWER_SCRATCH
                        if (!tcp.empty()) {
                            auto& sample = tcp[l.slot];
                            sample.finish = ns(finish - start);
                            sample.after = l.socket->retransmissions();
                            sample.checked = ns(Clock::now() - start);
                        }
#endif
                        if (!gaps.empty())
                            check_gap(l, finish);
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK)
                        if (!sockets.empty())
                            sockets[l.slot].gap = gaps[l.slot].ns;
#endif
#if defined(TOWER_SCRATCH) || defined(TOWER_POLL_STEPS)
                        if (worker_log)
                            steps.mark(ns(finish.time_since_epoch()), l.slot, 'C');
#endif
                        complete(w, i, l, l.pending->accepted, finish);
                        if (gates)
                            gates[l.destination].complete(l.ticket, !l.read);
                        l.pending.reset();
                        if (l.slot < operations)
                            prepare(i, l);
                        else
                            --active;
                    }
                    if (poller && active && !failed)
                        poller->wait(policy);
                }
                if (poller)
                    poller->finish();
#if defined(TOWER_SCRATCH) || defined(TOWER_POLL_STEPS)
                if (worker_log)
                    steps.mark(ns(Clock::now().time_since_epoch()), 0, 0);
#endif
                if (progress)
                    progress->sample(Clock::now());
                if (pin_workers) {
                    i = w;
                    bench::PollWatch::verify_cpu(cpus[w]);
                }
            } catch (const std::exception& e) {
                // Stop on an uncertain outcome. Never advance or retry it.
                if (auto* refusal = dynamic_cast<const bench::LiveRefusal*>(&e); live && refusal) {
                    lanes[i].refusal = refusal->code;
                    if (inbox_trace) {
                        auto& row = inbox_timings[lanes[i].slot];
                        row.finish = ns(Clock::now() - start);
                        row.state = 3; // terminal refusal, never a verified reply
                    }
                } else if (!dynamic_cast<const bench::TlsExchangeFailure*>(&e) &&
                    !((live || series) && dynamic_cast<const bench::ExchangeTimeout*>(&e)) &&
                    !(series && dynamic_cast<const bench::PeerClosed*>(&e)))
                    unexpected_failure = true;
                // One writer, read by main only after every jthread joins.
                if (!failed.exchange(true)) {
                    if (pipeline_depth) {
                        first_error = "pipeline lane=" + std::to_string(i + 1) + " " + e.what();
                        return;
                    }
                    first_error = "lane=" + std::to_string(i + 1) +
                                  " seq=" + std::to_string(lanes[i].slot / (split ? mix::clients : clients)) +
                                  (ping ? " PING " : lanes[i].read ? " GET " : " SET ") + e.what();
                    const auto& lane = lanes[i];
                    if (live && lane.pending) {
                        auto id = live->first + interval.target(*live, lane.slot).offset;
                        auto owner = tower::owner_for(bench::live::little(id), preload_owners);
                        first_error += " live_id=" + std::to_string(id) +
                                       " owner=" + std::to_string(owner) +
                                       " dispatch_ns=" + std::to_string(ns(lane.sent - lane.target));
                    }
                }
            }
        });
    auto report_windows = [&] {
        // Attribute latency to the scheduled second even when an operation
        // does not start until much later. Count carry-over at each deadline.
        std::vector<uint64_t> completions(seconds);
        // One counter per second (at most seven days), even if a reply
        // crosses many boundaries. No later slot can finish before its due time.
        // Reconstruct slot release from ordered replies independently
        // of the worker. Keep only one window, even in a multi-day run.
        std::vector<int64_t> previous(clients * std::max(1u, pipeline_depth));
        std::array<uint64_t, 3> sums{};
        auto unblocked = version_stream ? std::make_unique<tower::Histogram>() : nullptr;
        uint64_t unblocked_late = 0;
        LateGets residual;
        std::vector<bench::PollHead> heads(poll_gaps ? clients : 0);
        uint64_t backlog = 0;
        std::unique_ptr<Samples> phase;
        std::unique_ptr<tower::Histogram> phase_sets;
        uint64_t phase_late = 0;
        int64_t last_set = 0, first_sent = 0, last_reply = 0;
        int phase_id = 0;
        for (int i = 0; i < seconds; ++i) {
            if (read_seconds && !phase) {
                phase = std::make_unique<Samples>();
                phase_sets = std::make_unique<tower::Histogram>();
                phase_late = last_set = last_reply = 0;
                first_sent = INT64_MAX;
            }
            auto reads = std::make_unique<Samples>();
            auto writes = std::make_unique<tower::Histogram>();
            uint64_t late = 0, rejected = 0, blocked = 0, dispatch = 0;
            uint64_t own_late = 0;
            bench::PollWindow visits;
            const Sample* longest = nullptr;
            for (int64_t j = int64_t(i)*rate; j < int64_t(i+1)*rate; ++j) {
                const auto lane = connection(j);
                Sample current;
                if (streaming) {
                    while (!queues[lane].pop(current)) {
                        if (failed)
                            return;
                        std::this_thread::sleep_for(milliseconds(1));
                    }
                }
                const auto& s = streaming ? current : samples[j];
                if (!timings.empty())
                    timings[j] = {s.sent, s.finish, gaps[j].end, gaps[j].ns};
                const auto elapsed = s.finish - s.scheduled;
                if (phase) {
                    first_sent = std::min(first_sent, s.sent);
                    last_reply = std::max(last_reply, s.finish);
                    if (!s.get)
                        last_set = std::max(last_set, s.finish);
                }
                const auto bucket = std::max<int64_t>(i, (s.finish - 1) / 1000000000);
                if (bucket < seconds) {
                    ++completions[bucket];
                    if (live && split)
                        last_round[lane] = j / mix::clients + 1;
                }
                if (streaming) {
                    auto& sum = sums[s.get ? 0 : s.accepted ? 1 : 2];
                    if (UINT64_MAX - sum < uint64_t(elapsed))
                        throw std::overflow_error("latency total overflow");
                    sum += elapsed;
                }
                auto& released = previous[pipeline_depth ? j % previous.size() : size_t(lane)];
                const auto wait = std::max(released, s.scheduled) - s.scheduled;
                if (watch)
                    watch->exchange(j, s.get, s.scheduled, s.scheduled + wait, s.sent, s.finish);
                if (origins)
                    origins->add(lane, j, s.get, s.accepted, s.scheduled, s.sent, s.finish);
                released = s.finish;
                if (poll_gaps)
                    visits.add(heads[j % clients], s.get, s.scheduled, s.sent, s.finish, gaps[j].ns);
                if (local_windows && (!longest || s.finish - s.sent > longest->finish - longest->sent))
                    longest = &samples[j];
                if (s.get) {
                    if (unblocked) {
                        // Remove only the wait for this slot's release. Keep
                        // preparation, dispatch and all time through verification.
                        if (wait > s.sent - s.scheduled)
                            throw std::logic_error("send before slot release");
                        unblocked->add(elapsed - wait);
                        own_late += elapsed - wait >= 250000;
                        residual.add(s.sent - s.scheduled - wait, s.finish - s.sent);
                    }
                    if (local_windows || churn || version_stream) {
                        blocked += wait;
                        dispatch += s.sent - s.scheduled;
                    }
                    reads->elapsed.add(elapsed);
                    reads->schedule.add(s.sent - s.scheduled);
                    reads->roundtrip.add(s.finish - s.sent);
                    late += elapsed >= 250000;
                    if (mixed || variable) {
                        auto add = [&](Samples& group) {
                            group.schedule.add(s.sent - s.scheduled);
                            group.elapsed.add(elapsed);
                            group.roundtrip.add(s.finish - s.sent);
                        };
                        add(widths[s.width]);
                        if (variable)
                            width_late[s.width] += elapsed >= 250000;
                        if (churn) {
                            updated += s.updated;
                            ttl_reads += s.expiring;
                            uncertain += s.uncertain;
                            add(outcomes[s.missed]);
                            if (!local_windows && elapsed >= 250000) {
                                late_gets.add(s.sent - s.scheduled, s.finish - s.sent);
                                late_blocked += wait > 0;
                                prior_ns += wait;
                            }
                        }
                    }
                } else if (s.accepted) {
                    writes->add(elapsed);
                    if (churn)
                        ttl_writes += s.expiring;
                    else if (mixed)
                        latest.at(mix::write_key(j)) = j + 1;
                } else {
                    ++rejected;
                    if (streaming)
                        std::cout << "REFUSED_SLOT slot=" << j << '\n';
                }
            }
            if (phase) {
                phase->elapsed.merge(reads->elapsed);
                phase->schedule.merge(reads->schedule);
                phase->roundtrip.merge(reads->roundtrip);
                phase_sets->merge(*writes);
                phase_late += late;
            }
            if (origins)
                origins->report(i + 1);
            backlog += rate;
            backlog -= completions[i];
            std::cout << "WINDOW second=" << i+1 << " gets=" << reads->elapsed.count
                      << " sets=" << writes->count << " refused=" << rejected
                      << " late=" << late << " backlog=" << backlog
                      << " p99_ns=" << reads->elapsed.percentile(9900)
                      << " p999_ns=" << reads->elapsed.percentile(9990)
                      << " max_ns=" << reads->elapsed.maximum
                      << " dispatch_p99_ns=" << reads->schedule.percentile(9900)
                      << " rtt_p99_ns=" << reads->roundtrip.percentile(9900)
                      << " set_p99_ns=" << writes->percentile(9900);
            if (longest)
                std::cout << " peak_due_ns=" << longest->scheduled << " peak_sent_ns=" << longest->sent
                          << " peak_end_ns=" << longest->finish << " peak_get=" << int(longest->get);
            if (local_windows || churn || version_stream)
                std::cout << " blocked_ns=" << blocked << " other_ns=" << dispatch - blocked;
            if (unblocked) {
                unblocked_late += own_late;
                std::cout << " own_late=" << own_late;
            }
            if (streaming) {
                rusage usage{};
                if (getrusage(RUSAGE_SELF, &usage))
                    throw std::runtime_error("getrusage failed");
                auto peak_kib = usage.ru_maxrss;
#ifdef __APPLE__
                peak_kib /= 1024;
#endif
                std::cout << " peak_kib=" << peak_kib;
            }
            if (poll_gaps)
                std::cout << visits;
            if (longest && !gaps.empty()) {
                auto gap = gaps[longest - samples.data()];
                std::cout << " peak_gap_ns=" << gap.ns << " peak_gap_end_ns=" << gap.end;
            }
            std::cout << '\n';
            const auto boundary = uint64_t(i + 1) * rate;
            if (phase && (boundary == interval.begin || boundary == interval.end || i + 1 == seconds)) {
                std::cout << "PHASE index=" << ++phase_id << " gets=" << phase->elapsed.count
                          << " sets=" << phase_sets->count << " late=" << phase_late
                          << " p99_ns=" << phase->elapsed.percentile(9900)
                          << " set_p99_ns=" << phase_sets->percentile(9900)
                          << " rtt_p99_ns=" << phase->roundtrip.percentile(9900)
                          << " dispatch_p99_ns=" << phase->schedule.percentile(9900)
                          << " max_ns=" << phase->elapsed.maximum
                          << " first_sent_ns=" << first_sent << " last_set_ns=" << last_set
                          << " last_reply_ns=" << last_reply << '\n';
                phase.reset();
            }
            flush_stream();
        }
        if (unblocked)
            std::cout << "UNBLOCKED samples=" << unblocked->count << " late=" << unblocked_late
                      << " p99_ns=" << unblocked->percentile(9900)
                      << " max_ns=" << unblocked->maximum << " sum_ns=" << unblocked->sum
                      << " dispatch_only=" << residual.dispatch_only << " rtt_only=" << residual.rtt_only
                      << " both=" << residual.both << " combined=" << residual.combined
                      << " dispatch_ns=" << residual.dispatch_ns << " rtt_ns=" << residual.rtt_ns << '\n';
    };
    if (streaming) {
        try {
            // Workers already inherited a mask excluding both dedicated CPUs.
            if (report_cpu >= 0)
                bench::PollWatch::pin_thread(report_cpu);
            if (pin_workers)
                bench::PollWatch::pin_thread(cpus.back());
            report_windows();
            if (pin_workers)
                bench::PollWatch::verify_cpu(cpus.back());
        } catch (...) {
            failed = true;
            throw;
        }
    }
    pool.clear();
    if (producer.joinable())
        producer.join();
    auto publish_timings = [&] {
#ifdef __linux__
        if (timing_fd >= 0) {
            const int64_t origin = ns(start.time_since_epoch());
            const void* data = inbox_trace ? static_cast<const void*>(inbox_timings.data()) : timings.data();
            const auto bytes = inbox_trace ? inbox_timings.size() * sizeof(InboxTiming) : timings.size() * sizeof(Timing);
            if (pwrite(timing_fd, data, bytes, sizeof(origin)) != ssize_t(bytes) ||
                pwrite(timing_fd, &origin, sizeof(origin), 0) != sizeof(origin))
                throw std::runtime_error("incomplete live timing recording");
        }
#endif
    };
#ifdef TOWER_SCRATCH
    if (!failed && !recorded_gaps.empty())
        std::copy(gaps.begin(), gaps.end(), recorded_gaps.begin());
    if (worker_log && !failed)
        for (size_t j = 0; j < gaps.size(); ++j)
            worker_log->gap_end[j] = gaps[j].end;
#endif
    auto report_prefixes = [&] {
        // Every worker has stopped. Separate the verified reply prefix
        // from all attempts that could have reached the server.
        for (int i = 0; i < clients; ++i) {
            const auto& l = lanes[i];
            const auto& m = stats[i];
            const auto count = m.gets + m.puts;
            if (flow && pipeline_depth) {
                const auto& q = pipelines[i];
                uint64_t checksum = 0, ordinal = count;
                q.pending([&](const Lane& item) {
                    if (uint64_t(item.slot) != ordinal++ * clients + i || !item.pending)
                        throw std::runtime_error("noncontiguous pending command");
                    checksum = bench::Continuous::update(checksum, item.version_key, item.read,
                                                         item.read ? 0 : item.predicted);
                });
                if (m.refused || ordinal > uint64_t(operations / clients))
                    throw std::runtime_error("inconsistent pipeline prefix");
                flow->report(std::cout, i, count, m.puts, updated_reads[i], q.outstanding(),
                             checksum, true, q.partial_send());
                continue;
            }
            if (m.refused || count != uint64_t(l.slot / clients))
                throw std::runtime_error("inconsistent sparse interruption");
            if (flow) {
                flow->report(std::cout, i, count, m.puts, updated_reads[i], bool(l.pending),
                             l.pending && !l.read ? l.predicted : 0);
                continue;
            }
            std::cout << "SPARSE_CUT lane=" << i << " replies=" << count << " sets=" << m.puts
                      << " updated=" << updated_reads[i] << " pending=" << bool(l.pending)
                      << " attempted=" << (l.pending && !l.read ? epoch.base() + l.slot + 1 : 0) << '\n';
        }
    };
    if (failed && series && !unexpected_failure) {
        report_prefixes();
        if (!flow) {
            std::cout << "SPARSE_END changed=" << changes->finish() << '\n';
            changes->write(std::cout, epoch.base());
        }
        flush_stream();
        std::cerr << "latency: interrupted sparse epoch, " << first_error << '\n';
        return 4;
    }
    if (failed && live && !unexpected_failure) {
        // After joining, only the current exchange can still have an
        // unknown outcome. Prepared payloads have never been issued.
        for (int i = 0; i < clients; ++i) {
            const auto& l = lanes[i];
            const auto& m = stats[i];
            auto count = m.gets + m.puts;
            auto round = uint64_t(l.slot / mix::clients);
            if (m.refused || m.puts != history[i].writes ||
                count > round || (!split && count != round))
                throw std::runtime_error("inconsistent live interruption");
            const bool uncertain = l.pending && !l.refusal;
            auto attempted = uncertain && !l.read ? interval.mixed_slot(l.slot) + 1 : 0;
            std::cout << "INTERRUPTED lane=" << i << " round=" << round << " replies=" << count
                      << " sets=" << history[i].writes << " pending=" << uncertain
                      << " attempted=" << attempted;
            if (l.refusal)
                std::cout << " refusal=" << l.refusal;
            std::cout << '\n';
        }
        std::cout << "INTERRUPTED_END";
        for (size_t i = 0; i < values->fingerprint.size(); ++i)
            std::cout << " seed" << i << '=' << values->fingerprint[i];
        std::cout << std::endl;
        if (!std::cout)
            throw std::runtime_error("incomplete live interruption output");
        if (inbox_trace) {
            // The wrapper seals the independent recovery witness only
            // on exit 4. A diagnostic write failure must not suppress it.
            try {
                publish_timings();
            } catch (const std::runtime_error& error) {
                std::cerr << "latency: " << error.what() << '\n';
            }
        }
        std::cerr << "latency: benchmark request failed, incomplete results, " << first_error << '\n';
        return 4;
    }
#ifdef TOWER_PUBLICATION_CUT
    if (failed && !unexpected_failure) {
        // Only a verified reply advances a lane. The next slot may
        // already be on the wire, so preserve it separately on disconnect.
        for (int i = 0; i < clients; ++i) {
            const auto& l = lanes[i];
            const auto& m = stats[i];
            auto count = l.slot / clients;
            if (m.refused || m.gets + m.puts != uint64_t(count))
                throw std::runtime_error("incomplete publication witness");
            std::cout << "CUT_LANE " << i << ' ' << count << ' ' << m.puts
                      << ' ' << bool(l.pending) << ' ' << (l.pending ? ns(l.sent - start) : 0)
                      << ' ' << (count ? ns(m.last - start) : 0) << '\n';
        }
        std::cout << "CUT_VERSIONS";
        for (const auto& state : states)
            std::cout << ' ' << state.version;
        std::cout << std::endl;
        if (!std::cout)
            throw std::runtime_error("incomplete publication witness output");
    }
#endif
    if (failed)
        throw std::runtime_error("benchmark request failed, incomplete results, " + first_error);
#ifdef TOWER_SEGMENTS
    for (size_t i = 0; i < connections.size(); ++i)
        bench::segments::counters(std::cout, i+1, endpoint.segment_size, initial_segments[i],
                                  connections[i]->segment_info());
    for (size_t j = 0; j < receives.size(); ++j)
        if (samples[j].finish-samples[j].sent >= 250000)
            receives[j].report(std::cout, j, tower::scratch::stamp(start));
#endif
#ifdef TOWER_POLL_STEPS
    // Write only after both workers have finished. Times on this clock
    // may only be compared with the same client's schedule.
    for (int id = 0; id < 2; ++id) {
        auto& w = worker_log->threads[id];
        std::cout << "WORKER " << id << ' ' << w.first << ' ' << w.last << ' ' << w.marks
                  << ' ' << w.count << '\n';
        for (size_t j = 0; j < w.count; ++j) {
            auto& e = w.events[j];
            std::cout << "STEP " << id << ' ' << char(e.kind) << ' ' << e.slot
                      << ' ' << e.begin << ' ' << e.end << ' ' << e.cpu_upper << '\n';
        }
    }
#endif
    if (watch)
        watch->stop();
#ifdef TOWER_GAP_CLOCK
    if (watch && version_stream)
        std::cout << "WATCH_ORIGIN " << ns(start.time_since_epoch()) << '\n';
#endif
    if (watch_origin)
        std::cout << "WATCH_ORIGIN " << ns(start.time_since_epoch()) << '\n';
    if (watch && streaming)
        watch->report(std::cout);
    // Only the isolated same-host experiment can relate these times to
    // the server's steady clock. Ordinary traces stay relative to start.
    if (loopback || local_windows)
        std::cout << "LOOPBACK_START " << ns(start.time_since_epoch()) << '\n';
    if (pause_us)
        std::cout << "PAUSE " << pause_slot << ' ' << pause_us << ' ' << pause_begin << ' '
                  << pause_end << '\n';
#ifdef TOWER_POLL_STEPS
    constexpr bool log_gap = true;
#else
    const bool log_gap = arrivals && poll_gaps;
#endif
    for (size_t j = 0; (trace || dispatch_trace || arrivals) && j < samples.size(); ++j) {
        auto& s = samples[j];
        std::cout << (dispatch_trace ? "TIMING " : "CLIENT ") << j % clients + 1 << ' ' << j / clients
                  << (s.get ? " GET" : s.accepted ? " SET" : " REFUSED")
                  << ' ' << s.scheduled;
        if (dispatch_trace)
            std::cout << ' ' << pacing[j].prepared << ' ' << pacing[j].awake;
        std::cout << ' ' << s.sent << ' ' << s.finish;
        if (log_gap || transfers)
            std::cout << ' ' << gaps[j].end << ' ' << gaps[j].ns;
        if (transfers)
            std::cout << ' ' << wire[j].written << ' ' << wire[j].first << ' ' << wire[j].checks;
        std::cout << '\n';
    }
    if (windows && !streaming)
        report_windows();
    if (watch && !streaming)
        watch->report(std::cout);
    publish_timings();
    if (capture_args)
        capture.publish(std::cout);
    if (origins)
        origins->close();
    if (route_mode)
        routes.finish(preload, std::cout);
    if (pin_workers) {
        std::cout << "PINNED reporter=" << cpus.back();
        for (int w = 0; w < workers; ++w)
            std::cout << " poll" << w << '=' << cpus[w];
        if (payloads)
            std::cout << " producer=" << cpus.back();
        std::cout << '\n';
    }
    if (gates) {
        std::cout << "OWNER_WINDOW";
        for (int i = 0; i < preload_owners; ++i) {
            auto s = gates[i].summary();
            std::cout << " commands" << i << '=' << s.commands << " sets" << i << '=' << s.sets
                      << " peak" << i << '=' << s.peak << " deferred" << i << '=' << s.deferred
                      << " wait_ns" << i << '=' << s.wait_ns;
        }
        std::cout << '\n';
    }
    if (policy) {
        std::cout << "POLL_POLICY";
        for (int w = 0; w < 2; ++w)
            pollers[w].publish(std::cout, w);
        std::cout << '\n';
    }
    if (due_sends) {
        std::cout << "DUE_SENDS";
        for (int w = 0; w < DueSends::workers; ++w) {
            const auto& p = priorities[w];
            std::cout << " turns" << w << '=' << p.turns << " doubles" << w << '=' << p.doubles
                      << " gets" << w << '=' << p.gets << " sets" << w << '=' << p.sets;
        }
        std::cout << '\n';
    }
    if (payloads) {
        uint64_t total = 0, deferred = 0, overdue = 0;
        for (int i = 0; i < clients; ++i) {
            total += payloads[i].completed();
            deferred += lanes[i].deferred;
            overdue += lanes[i].overdue;
        }
        if (total != uint64_t(operations))
            throw std::runtime_error("incomplete prepared values");
        std::cout << "PREPARED total=" << total << " deferred=" << deferred << " overdue=" << overdue << '\n';
    }
    if (streaming) {
        uint64_t peak = 0;
        for (int i = 0; i < clients; ++i)
            peak = std::max(peak, queues[i].high_water());
        std::cout << "STREAM peak_per_lane=" << peak;
        if (split) {
            for (int i = 0; i < clients; ++i)
                std::cout << " gets" << i << '=' << stats[i].gets
                          << " sets" << i << '=' << stats[i].puts + stats[i].refused;
        }
        std::cout << '\n';
    }
    if (pipeline_depth) {
        uint64_t peak = 0, overlapped = 0, refreshed = 0;
        for (const auto& q : pipelines) {
            peak = std::max(peak, q.peak);
            overlapped += q.overlapped;
            refreshed += q.refreshed;
        }
        std::cout << "PIPELINE peak=" << peak << " overlapped=" << overlapped
                  << " refreshed=" << refreshed << '\n';
    }
    if (arrival_depth)
        report_arrival_depth(samples);
    SocketStats totals;
    for (auto& p : stats) {
        totals.last = std::max(totals.last, p.last);
        totals.in_window += p.in_window;
        totals.refused_in_window += p.refused_in_window;
        totals.after_get += p.after_get;
        totals.after_set += p.after_set;
        totals.blocked_ns += p.blocked_ns;
        totals.other_ns += p.other_ns;
        totals.late.merge(p.late);
        totals.gets += p.gets;
        totals.puts += p.puts;
        totals.refused += p.refused;
    }
    auto all = std::make_unique<Histograms>();
    for (const auto& p : histograms) {
        all->gets.merge(p.gets);
        all->puts.merge(p.puts);
    }
    // Report backlog at the scheduled end, excluding thread teardown.
    auto completed = all->gets.elapsed.count + all->puts.elapsed.count;
    if (totals.gets != all->gets.elapsed.count || totals.puts != all->puts.elapsed.count)
        throw std::runtime_error("inconsistent worker histograms");
    auto drain = ns(std::max(deadline, totals.last) - deadline);
    std::cout << "LOAD completed=" << completed << " in_window=" << totals.in_window
              << " drain_ns=" << drain << std::endl;
    auto report = [](const char* name, const Samples* s) {
        auto& e = s->elapsed;
        std::cout << name << " samples=" << e.count
                  << " dispatch_p99_ns=" << s->schedule.percentile(9900)
                  << " rtt_p99_ns=" << s->roundtrip.percentile(9900)
                  << " p50_ns=" << e.percentile(5000) << " p99_ns=" << e.percentile(9900)
                  << " p999_ns=" << e.percentile(9990) << " p9999_ns=" << e.percentile(9999)
                  << " max_ns=" << e.maximum << std::endl;
        std::cout << name << "_SUM" << " dispatch_ns=" << s->schedule.sum
                  << " rtt_ns=" << s->roundtrip.sum << " elapsed_ns=" << e.sum << std::endl;
    };
    std::cout << "DISPATCH after_get=" << totals.after_get << " after_set=" << totals.after_set
              << " blocked_ns=" << totals.blocked_ns << " other_ns=" << totals.other_ns << std::endl;
    report(ping ? "PING" : "GET", &all->gets);
    if (flow)
        report_prefixes();
    else if (versioned) {
        uint64_t updated = 0;
        for (auto n : updated_reads)
            updated += n;
        const auto changed = sparse ? changes->finish()
                                    : std::count_if(acknowledged.begin(), acknowledged.end(), [](auto v) { return v != 0; });
        std::cout << "HISTORY updated_gets=" << updated << " changed_keys=" << changed << std::endl;
        // The client has drained. Bound each line even for millions of keys.
        if (sparse)
            changes->write(std::cout, epoch.base());
        else if (version_stream)
            for (size_t base = 0; base < acknowledged.size(); base += 256) {
                std::cout << "ACKS " << base;
                for (size_t k = base; k < std::min(base + 256, acknowledged.size()); ++k)
                    std::cout << ' ' << acknowledged[k];
                std::cout << '\n';
            }
    }
    if (!probe)
        report("SET", &all->puts);
    uint64_t rejections = 0;
    if (capacity) {
        auto errors = std::make_unique<Samples>();
        for (const auto& item : refused)
            errors->merge(item);
        rejections = errors->elapsed.count;
        if (totals.refused != rejections)
            throw std::runtime_error("inconsistent refusal histograms");
        std::cout << "CAPACITY offered=" << operations << " refused=" << rejections
                  << " refused_in_window=" << totals.refused_in_window << std::endl;
        report("REFUSED", errors.get());
    }
    if (hot_keys) {
        const auto& m = totals.late;
        std::cout << "GET_LATE dispatch_only=" << m.dispatch_only << " rtt_only=" << m.rtt_only
                  << " both=" << m.both << " combined=" << m.combined
                  << " dispatch_ns=" << m.dispatch_ns << " rtt_ns=" << m.rtt_ns << std::endl;
        for (auto* group : {&hot, &cold}) {
            auto subset = std::make_unique<Samples>();
            for (auto& sample : *group)
                subset->merge(sample);
            report(group == &hot ? "GET_HOT" : "GET_COLD", subset.get());
        }
    }
    if (mixed) {
        if (churn && !local_windows) {
            const auto& m = late_gets;
            std::cout << "GET_LATE dispatch_only=" << m.dispatch_only << " rtt_only=" << m.rtt_only
                      << " both=" << m.both << " combined=" << m.combined
                      << " dispatch_ns=" << m.dispatch_ns << " rtt_ns=" << m.rtt_ns
                      << " blocked=" << late_blocked << " blocked_ns=" << prior_ns << '\n';
        }
        std::cout << "REFUSED_SLOTS";
        for (size_t slot = 0; slot < samples.size(); ++slot)
            if (!samples[slot].accepted)
                std::cout << " s" << slot << "=1";
        if (live) {
            std::cout << "\nLIVE";
            for (size_t i = 0; i < history.size(); ++i)
                std::cout << " w" << i << '=' << history[i].writes;
            // Each live lane verifies replies in order. The same per-lane
            // counters behind LOAD identify its prefix at the deadline.
            for (size_t i = 0; i < stats.size(); ++i)
                std::cout << " c" << i << '=' << stats[i].in_window;
            if (split)
                for (size_t i = 0; i < stats.size(); ++i)
                    std::cout << " r" << i << '=' << last_round[i]
                              << " a" << i << '=' << stats[i].live_sets_in_window;
            for (size_t i = 0; i < values->fingerprint.size(); ++i)
                std::cout << " seed" << i << '=' << values->fingerprint[i];
        } else {
            std::cout << "\nVERSIONS";
            for (size_t i = 0; i < (churn ? states.size() : latest.size()); ++i)
                std::cout << " k" << i << '=' << (churn ? states[i].version : latest[i]);
        }
        std::cout << '\n';
        if (churn) {
            std::cout << "CHURN updated_reads=" << updated << " ttl_writes=" << ttl_writes
                      << " ttl_reads=" << ttl_reads << " uncertain=" << uncertain << '\n';
            report("GET_HIT", &outcomes[0]);
            report("GET_MISS", &outcomes[1]);
        }
    }
    if (variable) {
        std::cout << "WIDTH_LATE";
        for (size_t i = 0; i < widths.size(); ++i)
            std::cout << " bytes_" << version_sizes[i] << '=' << width_late[i];
        std::cout << '\n';
    }
    for (size_t i = 0; i < widths.size(); ++i) {
        const auto label = "GET_" + std::to_string(variable ? version_sizes[i] : mix::value_sizes[i]);
        report(label.c_str(), &widths[i]);
    }
    flush_stream();
    return rejections ? 3 : 0;
} catch (const std::exception& e) {
    std::cerr << "latency: " << e.what() << '\n';
    return 1;
}
