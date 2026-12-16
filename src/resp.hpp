// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "engine.hpp"
#include <vector>
namespace tower {
inline constexpr size_t max_arguments = 128;
using Args = std::vector<std::string>;
struct ProtocolError : std::runtime_error {
    using std::runtime_error::runtime_error;
};
size_t parse(View input, Args& args);
std::string upper(View v);
std::string bulk(View s);
std::string integer(int64_t v);
std::string execute(Engine& db, const Args& args, uint64_t now, bool resp3);
} // namespace tower
