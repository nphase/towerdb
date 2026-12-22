// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "io.hpp"
#include "request_trace.hpp"
#include <charconv>
#include <cstdio>
#include <cstdlib>

namespace tower::testing {
// Only the separate loopback crash binary includes this file. Configure
// once before starting workers. Only the owner of the selected key fires.
struct PublicationCut {
    // Slot 9557 selects the first cleanup moving the record written
    // by this SET. The other slots interrupt the SET itself.
    static constexpr size_t relocate = 9557;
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
        if ((slot != relocate && slot != 37143 && slot != 959988) || point < 1 || point > 5)
            throw std::invalid_argument("unexpected test publication");
    }

    void check(const RequestTrace& r) const {
        if (slot == relocate || r.lane != slot%20+1 || r.sequence != slot/20 || r.get || r.refused)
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

// Local to one owner. Staged data is released at the final callback.
// Remember only its position and the retirement plan across polls.
struct RelocationCut {
    size_t owner = 0, generation = 0, head = 0, retired = 0, released = 0, written = 0, dest = 0;

    void start(size_t id, size_t prior, size_t next_head, size_t pages, size_t gap, size_t copied,
               std::span<const DataWrite> staged, const AsyncCommit& writer) {
        if (publication_cut.slot != PublicationCut::relocate || id != 1)
            return;
        // The load encodes key ID 16997 and version 9558 as two LE words
        // at the start of the 4096-byte value. The offline check compares
        // both full records, including the key and CRC.
        constexpr std::string_view prefix("\x65\x42\0\0\0\0\0\0\x56\x25\0\0\0\0\0\0", 16);
        for (const auto& extent : staged) {
            const auto offset = extent.data.find(prefix);
            if (offset == std::string::npos)
                continue;
            constexpr size_t header_key = 16 + 64;
            if (offset < header_key || offset + 4096 + 4 > extent.data.size() || dest)
                throw std::logic_error("ambiguous cleaner record");
            *this = {id, prior, next_head, pages, gap, copied, extent.block * page + offset - header_key};
            check(writer);
        }
    }

    void check(const AsyncCommit& writer) const {
        using Stage = AsyncCommit::Stage;
        int reached;
        switch (writer.current_stage()) {
        case Stage::data: reached = 1; break;
        case Stage::data_flush: reached = 2; break;
        case Stage::descriptor: reached = 3; break;
        case Stage::final_flush: reached = 4; break;
        case Stage::idle: reached = 5; break;
        default: throw std::logic_error("unexpected cleaner stage");
        }
        if (publication_cut.point != reached)
            return;
        std::fprintf(stderr, "CUT %zu %d %zu %zu %zu %zu %zu %zu %zu %zu\n",
                     publication_cut.slot, reached, owner, generation, head,
                     retired, released, written, dest, writer.data_commands());
        std::fflush(stderr);
        std::_Exit(80 + reached);
    }
};
} // namespace tower::testing
