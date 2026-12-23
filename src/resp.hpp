// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "engine.hpp"
#include <optional>
#include <span>
#include <vector>
namespace tower {
inline constexpr size_t max_arguments = 128;
inline constexpr View mget_pttl = "TOWER.MGETPTTL";
using Args = std::vector<std::string>;
struct ProtocolError : std::runtime_error {
    using std::runtime_error::runtime_error;
};
size_t parse(View input, Args& args);
std::string upper(View v);
// Keep all routing frontends in agreement about which arguments are keys.
inline size_t multi_key_stride(View op) {
    if (op == "MSET" || op == "MSETNX")
        return 2;
    if (op == "MGET" || op == mget_pttl || op == "DEL" || op == "UNLINK" || op == "EXISTS")
        return 1;
    return 0;
}
void append_bulk(std::string& out, std::span<const View> pieces);
std::string bulk(View s);
std::string integer(int64_t v);
// Only valid, unconditional five-argument SET EX/PX commands have a deadline here.
std::optional<uint64_t> timed_set_deadline(const Args& args, uint64_t now);
std::string execute(Engine& db, const Args& args, uint64_t now, bool resp3);
} // namespace tower
