// SPDX-License-Identifier: BUSL-1.1
#include "engine.hpp"
#include "namespace_config.hpp"
#include "resp.hpp"
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <string>

namespace {

struct FuzzMemDevice final : tower::Device {
    std::string storage;

    explicit FuzzMemDevice(size_t nblocks) {
        blocks = nblocks;
        storage.resize(blocks * tower::page);
    }

    void reset() { std::fill(storage.begin(), storage.end(), '\0'); }

    void transfer(uint64_t b, char* p, size_t n, bool w) override {
        if (b > blocks || n > blocks - b)
            throw std::out_of_range("FuzzMemDevice out-of-bounds transfer");
        const size_t off = static_cast<size_t>(b) * tower::page;
        const size_t len = n * tower::page;
        if (w)
            std::memcpy(storage.data() + off, p, len);
        else
            std::memcpy(p, storage.data() + off, len);
    }

    void sync() override {}
};

struct FuzzRespContext {
    static constexpr size_t kBlocks = 128;
    static constexpr size_t kMaxKeys = 256;

    FuzzMemDevice disk{kBlocks};
    std::unique_ptr<tower::Engine> db;
    tower::NamespaceTable ns;
    uint64_t ops_since_reset = 0;

    FuzzRespContext() {
        ns = tower::NamespaceTable::parse(
            "[namespace.ttl]\n"
            "durability = \"durable\"\n"
            "default_ttl = \"5s\"\n"
            "[namespace.rl]\n"
            "durability = \"async\"\n"
            "default_ttl = \"60s\"\n");
        reset();
    }

    void reset() {
        disk.reset();
        db = std::make_unique<tower::Engine>(disk, kMaxKeys, true, tower::Engine::Format::ring);
        ops_since_reset = 0;
    }
};

FuzzRespContext& fuzz_ctx() {
    static FuzzRespContext ctx;
    return ctx;
}

} // namespace

void fuzz_resp_one(const uint8_t* data, size_t size) {
    if (!data && size != 0)
        return;

    auto& ctx = fuzz_ctx();
    if (ctx.ops_since_reset >= 256 || ctx.db->needs_cleaning())
        ctx.reset();

    const char* ptr = reinterpret_cast<const char*>(data);
    tower::View rem(ptr ? ptr : "", size);

    const uint64_t base_now = 1'000'000ULL + (size ? static_cast<uint64_t>(data[0]) * 1000ULL : 0ULL);
    const bool resp3 = (size & 1u) != 0;
    const tower::NamespaceTable* ns = (size & 2u) != 0 ? &ctx.ns : nullptr;

    constexpr size_t kMaxCommandsPerInput = 8;
    size_t executed = 0;
    while (!rem.empty() && executed < kMaxCommandsPerInput) {
        tower::Args args;
        size_t used = 0;
        try {
            used = tower::parse(rem, args);
        } catch (const tower::ProtocolError&) {
            break;
        }
        if (used > rem.size() || (used != 0 && args.empty()))
            __builtin_trap();
        if (used == 0)
            break;

        rem.remove_prefix(used);
        ++executed;
        ++ctx.ops_since_reset;

        try {
            std::string reply = tower::execute(*ctx.db, args, base_now + executed * 10ULL, resp3, ns);
            if (reply.empty())
                __builtin_trap();
        } catch (const tower::Full&) {
            ctx.reset();
            break;
        } catch (const tower::ProtocolError&) {
        } catch (const std::invalid_argument&) {
        } catch (const std::out_of_range&) {
        } catch (const std::length_error&) {
        } catch (const std::runtime_error&) {
        }
    }
}

#ifndef TOWER_FUZZ_SMOKE
extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    fuzz_resp_one(data, size);
    return 0;
}
#endif
