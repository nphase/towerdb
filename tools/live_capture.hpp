// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <algorithm>
#include <bit>
#include <charconv>
#include <cstdio>
#include <cstdint>
#include <memory>
#include <ostream>
#include <stdexcept>
#include <string_view>
#include <vector>
#ifdef TOWER_CLIENT_TLS
#include <openssl/evp.h>
#endif

namespace bench::live {
// Times are signed nanoseconds from the client schedule origin. Preparation
// can precede that origin. No keys, values or absolute clock readings.
struct Interval {
    int64_t begin = 0, end = 0;
    void observe(int64_t a, int64_t b) {
        if (b - a > end - begin)
            *this = {a, b};
    }
};

struct CaptureRow {
    int64_t slot = 0, get = 0, previous = 0, generated = 0, prepared = 0, empty = 0;
    int64_t sent = 0, written = 0, finish = 0, calls = 0;
    Interval away, inside, worker;

    // Until the final call, finish holds the end of the previous call.
    void visit(int64_t begin, int64_t end, bool request_written) {
        if (calls++)
            away.observe(finish, begin);
        else
            sent = begin;
        inside.observe(begin, end);
        if (!written && request_written)
            written = end;
        finish = end;
    }
};
static_assert(sizeof(CaptureRow) == 16 * sizeof(int64_t));

// One per poller. Include visits to idle lanes and attempts to get a
// payload. Reset at each captured completion, regardless of the lane.
struct WorkerVisits {
    int64_t last = 0;
    Interval gap;
    void mark(int64_t now) {
        if (now <= 0)
            return;
        if (last)
            gap.observe(last, now);
        last = now;
    }
    void complete(CaptureRow& row) {
        mark(row.finish);
        row.worker = gap;
        gap = {};
    }
};

class Capture {
    std::vector<CaptureRow> rows;
    struct Close {
        void operator()(FILE* stream) const { std::fclose(stream); }
    };
    std::unique_ptr<FILE, Close> file;
    int64_t offset = 0;

    static int second(std::string_view token) {
        int value;
        auto end = token.data() + token.size();
        auto [p, ec] = std::from_chars(token.data(), end, value);
        if (ec != std::errc{} || p != end || value < 1)
            throw std::invalid_argument("invalid capture second");
        return value;
    }

  public:
    int first = 0, last = 0;
    void open(char** args, int rate, int seconds) {
        first = second(args[0]);
        last = second(args[1]);
        offset = int64_t(first - 1) * rate;
        auto count = int64_t(last) * rate - offset;
        if (last > seconds || count <= 0 || count > 262144 || std::endian::native != std::endian::little)
            throw std::invalid_argument("invalid capture window");
        rows.resize(count);
        file.reset(std::fopen(args[2], "wbx"));
        if (!file)
            throw std::runtime_error("cannot create new capture");
    }
    CaptureRow* at(int64_t slot) {
        const auto index = uint64_t(slot - offset);
        return index < rows.size() ? &rows[index] : nullptr;
    }
    // No file or digest work during measurement. Bind the complete
    // recording to this stream without changing the mutation digest.
    void publish(std::ostream& out) {
#ifdef TOWER_CLIENT_TLS
        uint64_t digest[4];
        if (!EVP_Digest(rows.data(), rows.size() * sizeof(CaptureRow),
                        reinterpret_cast<unsigned char*>(digest), nullptr, EVP_sha256(), nullptr) ||
            std::fwrite(rows.data(), sizeof(CaptureRow), rows.size(), file.get()) != rows.size() ||
            std::fclose(file.release()))
            throw std::runtime_error("cannot publish completed capture");
        out << "CAPTURE format=1 rows=" << rows.size();
        for (int i = 0; i < 4; ++i)
            out << " sha" << i << '=' << digest[i];
        out << '\n';
#else
        (void)out;
        throw std::runtime_error("capture requires TLS");
#endif
    }
};
} // namespace bench::live
