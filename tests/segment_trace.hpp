// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "../tools/latency_connection.hpp"
#include <cstdlib>
#include <ostream>

namespace bench::segments {
inline int requested() {
    const auto* raw = std::getenv("TOWER_TEST_MSS");
    if (raw && std::string_view(raw) == "1420")
        return 1420;
    if (raw && std::string_view(raw) == "8856")
        return 8856;
    throw std::invalid_argument("expected test TCP_MAXSEG of 1420 or 8856");
}

// Each row has one worker. No reply bytes are retained. An incomplete
// attempt can mean that TLS still needs more bytes to verify a record.
struct Visit {
    tower::scratch::ReceiveClock rx;
    uint64_t baseline = 0, attempts = 0, failed = 0, gap = 0, last = 0;

    void attempt(Connection& socket, uint64_t now) {
        if (!attempts)
            baseline = socket.encrypted_bytes();
        else
            failed = last;
        ++attempts;
        last = now;
        if (!rx.queued)
            socket.peek_reply(rx);
    }
    void finish(Connection& socket) {
        rx.consumed = socket.encrypted_bytes() - baseline;
    }
    void report(std::ostream& out, size_t slot, uint64_t origin) const {
        if (!attempts || !rx.consumed)
            throw std::logic_error("missing TLS read progress");
        out << "RECEIVE " << slot << ' ' << attempts << ' ' << gap << ' '
            << (failed ? failed-origin : 0) << ' ' << last-origin << ' '
            << rx.begin-origin << ' ' << rx.before-origin << ' ' << rx.realtime << ' '
            << rx.after-origin << ' ' << rx.kernel << ' ' << rx.queued << ' ' << rx.consumed << '\n';
    }
};

inline void counters(std::ostream& out, size_t lane, int requested, const tcp_info& a, const tcp_info& b) {
    out << "SEGMENT " << lane << ' ' << requested << ' ' << a.tcpi_snd_mss << ' ' << b.tcpi_snd_mss
        << ' ' << a.tcpi_advmss << ' ' << b.tcpi_advmss << ' ' << b.tcpi_rcv_mss
        << ' ' << b.tcpi_data_segs_in-a.tcpi_data_segs_in
        << ' ' << b.tcpi_data_segs_out-a.tcpi_data_segs_out
        << ' ' << b.tcpi_bytes_received-a.tcpi_bytes_received
        << ' ' << b.tcpi_total_retrans-a.tcpi_total_retrans << '\n';
}
} // namespace bench::segments
