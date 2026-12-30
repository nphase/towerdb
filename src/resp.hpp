// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "engine.hpp"
#include "namespace_config.hpp"
#include <optional>
#include <span>
#include <vector>
namespace tower {
inline constexpr size_t max_arguments = 128;
inline constexpr View mget_pttl = "TOWER.MGETPTTL";
inline constexpr size_t max_paired_keys = 7;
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
std::string lifetime(uint64_t expires, uint64_t now, bool seconds = false);
// 64-bit relocation-stable, crash-persistent content+deadline record version.
// Never returns 0 for a live record; 0 is reserved for absent/expired keys.
uint64_t record_version(View value, uint64_t expires) noexcept;
// Optional process-wide default namespace table used when execute() is called
// with namespaces == nullptr (e.g. from Reactor and Worker dispatch paths).
void set_default_namespaces(const NamespaceTable* namespaces) noexcept;
const NamespaceTable* default_namespaces() noexcept;
// Only valid, unconditional five-argument SET EX/PX commands have a deadline here.
std::optional<uint64_t> timed_set_deadline(const Args& args, uint64_t now);
std::string execute(Engine& db, const Args& args, uint64_t now, bool resp3,
                    const NamespaceTable* namespaces = nullptr);
} // namespace tower
