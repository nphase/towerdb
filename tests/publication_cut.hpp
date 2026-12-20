// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "request_trace.hpp"
#include <charconv>
#include <cstdio>
#include <cstdlib>

namespace tower::testing {
// Only the separate loopback crash binary includes this file. Configure
// once before starting workers. Only the owner of the selected SET fires.
struct PublicationCut {
    size_t slot = 0;
    int point = 0;
    void configure() {
        auto parse = [](const char* name, auto& n) {
            auto* text = std::getenv(name);
            if (!text)
                throw std::invalid_argument("missing test interruption point");
            auto end = text + std::string_view(text).size();
            auto result = std::from_chars(text, end, n);
            if (result.ec != std::errc{} || result.ptr != end)
                throw std::invalid_argument("invalid test interruption point");
        };
        parse("TOWER_TEST_CUT_SLOT", slot);
        parse("TOWER_TEST_CUT_POINT", point);
        if ((slot != 37143 && slot != 959988) || point < 1 || point > 5)
            throw std::invalid_argument("unexpected test publication");
    }

    void check(const RequestTrace& r) const {
        if (r.lane != slot%20+1 || r.sequence != slot/20 || r.get || r.refused)
            return;
        auto stamp = [](RequestTrace::Time t) {
            return static_cast<long long>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(t.time_since_epoch()).count());
        };
        int reached = stamp(r.ready) ? 5 : stamp(r.descriptor_done) ? 4 :
                      stamp(r.flush_done) ? 3 : stamp(r.data_done) ? 2 : 1;
        if (point != reached)
            return;
        // Never publish the selected reply, release the next writer, or
        // run any normal teardown on this owner. The NVMe/TCP target lives.
        std::fprintf(stderr, "CUT %zu %d %zu %zu %lld %lld %lld %lld %lld %lld %lld\n",
                     slot, point, r.origin, r.owner, stamp(r.admitted), stamp(r.issued),
                     stamp(r.submitted), stamp(r.data_done), stamp(r.flush_done),
                     stamp(r.descriptor_done), stamp(r.ready));
        std::fflush(stderr);
        std::_Exit(80 + point);
    }
};
inline PublicationCut publication_cut;
} // namespace tower::testing
