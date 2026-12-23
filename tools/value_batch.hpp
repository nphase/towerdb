// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "latency_connection.hpp"
#include "resp.hpp"

namespace bench {
// Untimed full-width reads, one batch per worker and owner. Expected
// payloads are already RESP bulk strings, including the null on expiry.
class ValueBatch {
    bool paired;
    size_t count = 0;
    std::string keys, deadlines, values, ttls, ids;

  public:
    explicit ValueBatch(bool paired) : paired(paired) {}

    bool add(uint64_t id, tower::View key, tower::View encoded, bool expired = false) {
        auto k = tower::bulk(key);
        keys += k;
        if (!paired)
            deadlines += "*2\r\n$4\r\nPTTL\r\n" + k;
        values += encoded;
        (paired ? values : ttls) += expired ? ":-2\r\n" : ":-1\r\n";
        ids += " " + std::to_string(id);
        return ++count == 7; // Eight maximum-width values exceed 64 KiB.
    }

    bool flush(Connection& socket) {
        if (!count)
            return false;
        static const auto combined = tower::bulk(tower::mget_pttl);
        auto request = "*" + std::to_string(count + 1) + "\r\n" +
                       (paired ? combined : "$4\r\nMGET\r\n") + keys + deadlines;
        auto expected = "*" + std::to_string(paired ? 2 * count : count) + "\r\n" + values + ttls;
        try {
            socket.request(request, expected);
        } catch (const std::exception& e) {
            throw std::runtime_error("recovery check failed for IDs" + ids + " (" + e.what() + ")");
        }
        count = 0;
        keys.clear();
        deadlines.clear();
        values.clear();
        ttls.clear();
        ids.clear();
        return true;
    }
};
} // namespace bench
