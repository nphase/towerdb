// SPDX-License-Identifier: BUSL-1.1
#include "cluster_topology.hpp"
#include "group0.hpp"
#include "primary_backup.hpp"
#include <cstddef>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>

void fuzz_wire_one(const uint8_t* data, size_t size) {
    if (!data && size != 0)
        return;

    const char* ptr = reinterpret_cast<const char*>(data);
    tower::View view(ptr ? ptr : "", size);

    // 1. ReplBatch (TWRPB01)
    {
        auto opt = tower::repl::ReplBatch::try_decode(view);
        try {
            auto decoded = tower::repl::ReplBatch::decode(view);
            if (!opt || !(*opt == decoded))
                __builtin_trap();
            auto reencoded = decoded.encode();
            auto roundtrip = tower::repl::ReplBatch::decode(reencoded);
            if (!(roundtrip == decoded))
                __builtin_trap();
        } catch (const std::exception&) {
            if (opt.has_value())
                __builtin_trap();
        }
    }

    // 2. Ack (TWRACK1)
    {
        auto opt = tower::repl::Ack::try_decode(view);
        try {
            auto decoded = tower::repl::Ack::decode(view);
            if (!opt || !(*opt == decoded))
                __builtin_trap();
            auto reencoded = decoded.encode();
            auto roundtrip = tower::repl::Ack::decode(reencoded);
            if (!(roundtrip == decoded))
                __builtin_trap();
        } catch (const std::exception&) {
            if (opt.has_value())
                __builtin_trap();
        }
    }

    // 3. LivePartitionChunk (TWRLIVE1)
    try {
        auto chunk = tower::repl::LivePartitionChunk::decode(view);
        auto reencoded = chunk.encode();
        auto roundtrip = tower::repl::LivePartitionChunk::decode(reencoded);
        if (roundtrip.partition_id != chunk.partition_id || roundtrip.epoch != chunk.epoch ||
            roundtrip.base_lsn != chunk.base_lsn || roundtrip.chunk_index != chunk.chunk_index ||
            roundtrip.final_chunk != chunk.final_chunk ||
            roundtrip.records.size() != chunk.records.size())
            __builtin_trap();
    } catch (const std::exception&) {
    }

    // 4. Group0State::restore (TWRG0_1)
    try {
        tower::cluster::Group0State st;
        st.restore(view);
        auto snap = st.snapshot();
        tower::cluster::Group0State roundtrip;
        roundtrip.restore(snap);
        if (!(roundtrip == st))
            __builtin_trap();
    } catch (const std::exception&) {
    }

    // 5. SlotTransfer::decode (TWRXFER1 / TWRXFER2)
    try {
        auto xfer = tower::cluster::SlotTransfer::decode(view);
        auto reencoded = xfer.encode();
        auto roundtrip = tower::cluster::SlotTransfer::decode(reencoded, xfer.scheme);
        if (roundtrip.slot != xfer.slot || roundtrip.src_group != xfer.src_group ||
            roundtrip.dst_group != xfer.dst_group || roundtrip.new_epoch != xfer.new_epoch ||
            roundtrip.scheme != xfer.scheme || roundtrip.records.size() != xfer.records.size())
            __builtin_trap();
    } catch (const std::exception&) {
    }
    try {
        (void)tower::cluster::SlotTransfer::decode(view, tower::cluster::SlotScheme::hash65536);
    } catch (const std::exception&) {
    }
    try {
        (void)tower::cluster::SlotTransfer::decode(view, tower::cluster::SlotScheme::crc16_16384);
    } catch (const std::exception&) {
    }
}

#ifndef TOWER_FUZZ_SMOKE
extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    fuzz_wire_one(data, size);
    return 0;
}
#endif
