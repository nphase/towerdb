// SPDX-License-Identifier: BUSL-1.1
#include "resp.hpp"
extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t n) {
    tower::View s(reinterpret_cast<const char*>(data), n);
    try {
        tower::Args a;
        auto used = tower::parse(s, a);
        if (used > n || (used && a.empty()))
            __builtin_trap();
    } catch (const tower::ProtocolError&) {
    }
    try {
        (void)tower::Store::recover(16, std::string(s));
    } catch (const std::runtime_error&) {
    } catch (const std::length_error&) {
    }
    return 0;
}
