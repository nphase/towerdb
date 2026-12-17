// SPDX-License-Identifier: BUSL-1.1
// Exercise full-size and mixed records at high occupancy. An independent version
// model verifies every read and every key after each complete file reopen.
#include "engine.hpp"
#include "mixed_records.hpp"
#include <array>
#include <charconv>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <random>
#include <unistd.h>

using namespace tower;
namespace {
constexpr uint64_t population = 2048;
struct Version {
    uint64_t value = 0, expires = 0;
};
uint64_t number(View input, uint64_t max) {
    uint64_t n;
    auto end = input.data() + input.size();
    auto result = std::from_chars(input.data(), end, n);
    if (result.ec != std::errc{} || result.ptr != end || n == 0 || n > max)
        throw std::invalid_argument("invalid endurance parameter");
    return n;
}
std::string bytes(uint64_t n, size_t count) {
    std::string result(count, char(n));
    for (unsigned i = 0; i < 8; ++i)
        result[i] = char(n >> (8 * i));
    return result;
}
struct Temp {
    std::string path;
    Temp() {
        path = (std::filesystem::temp_directory_path() / "tower-endurance-XXXXXX").string();
        if (!mkdtemp(path.data()))
            throw std::runtime_error("create temporary directory");
    }
    ~Temp() {
        unlink((path + "/store").c_str());
        rmdir(path.c_str());
    }
};
} // namespace

int main(int argc, char** argv) try {
    const bool ring = argc >= 5 && View(argv[4]) == "--ring";
    const bool mixed = ring && argc >= 6 && View(argv[5]) == "--mixed-records";
    const bool pack = mixed && argc == 7 && View(argv[6]) == "--pack-reclaim";
    if (argc != 4 + ring + mixed + pack)
        throw std::invalid_argument("endurance INITIAL_FILL_PERCENT OPS_PER_WINDOW WINDOWS "
                                    "[--ring [--mixed-records [--pack-reclaim]]]");
    auto width = [mixed](size_t i) { return mixed ? bench::mixed::width(i) : 2; };
    auto key = [&](size_t i) { return bytes(i, bench::mixed::key_sizes[width(i)]); };
    auto value = [&](size_t i, uint64_t version) {
        return bytes(version, bench::mixed::value_sizes[width(i)]);
    };
    auto fill = number(argv[1], ring ? 99 : 90), length = number(argv[2], 1000000000),
         windows = number(argv[3], 10000);
    uint64_t live_pages = 0;
    for (size_t i = 0; i < population; ++i)
        live_pages += width(i) + 1;
    auto span = (live_pages * 100 + fill - 1) / fill;
    auto blocks = span * (ring ? 1 : 2) + 2;
    auto format = ring ? Engine::Format::ring : Engine::Format::banks;
    Temp temp;
    std::vector<Version> expected(population);
    std::mt19937_64 random(42);
    auto device = open_file(temp.path + "/store", blocks, false, OpenMode::create);
    auto engine = std::make_unique<Engine>(*device, population, true, format);
    for (size_t i = 0; i < population; ++i) {
        expected[i].value = i;
        engine->put({key(i), value(i, i)});
        if (mixed)
            engine->commit(); // One sealed extent per key in both arms.
    }
    engine->commit();
    if (engine->pages() != live_pages)
        throw std::runtime_error("initial fill");
    uint64_t now = 0;
    auto verify = [&](size_t i) {
        auto actual = engine->get(key(i), now);
        auto v = expected[i];
        if (v.expires && v.expires <= now) {
            if (actual)
                throw std::runtime_error("expired record visible");
        } else if (!actual || actual->value != value(i, v.value) || actual->expires != v.expires) {
            throw std::runtime_error("live record mismatch");
        }
    };
    for (size_t w = 0; w < windows; ++w) {
        if (mixed)
            engine->ring_start(93);
        if (pack)
            engine->enable_reclaim_packing();
        std::array<uint64_t, 3> sizes{};
        uint64_t first_refusal = 0, last_refusal = 0;
        device->configure_cache(256);
        auto writes = device->writes, reads = device->reads, logical = engine->logical_bytes;
        uint64_t updates = 0, ttl = 0, peak = engine->pages(), low = peak, refused = 0;
        const uint64_t initial = peak, gap = engine->gap_pages();
        auto start = std::chrono::steady_clock::now();
        for (size_t j = 0; j < length; ++j) {
            ++now;
            size_t i = random() % population;
            if (random() % 100 < 15) {
                Version next{now + population, now % 127 == 0 ? now + 4096 : 0};
                try {
                    engine->put({key(i), value(i, next.value), next.expires});
                    engine->commit();
                    expected[i] = next;
                    ++updates;
                    ++sizes[width(i)];
                    ttl += bool(next.expires);
                } catch (const Full&) {
                    if (!ring)
                        throw;
                    // Count each offered mutation once. Preserve the prior
                    // version in the reference model and check it immediately.
                    if (!refused)
                        first_refusal = j + 1;
                    last_refusal = j + 1;
                    ++refused;
                    verify(i);
                }
            } else {
                verify(i);
            }
            if (now % 4 == 0) {
                engine->maintain(now, 32);
                engine->commit();
            }
            low = std::min(low, uint64_t(engine->pages()));
            peak = std::max(peak, uint64_t(engine->pages()));
        }
        auto elapsed = std::chrono::steady_clock::now() - start;
        auto host = (device->writes - writes) * page;
        auto user = engine->logical_bytes - logical;
        auto copies = engine->cleaned, expired = engine->expired, generation = engine->epoch();
        auto pages_read = device->reads - reads;
        auto final = engine->pages(), end_gap = engine->gap_pages();
        auto stats = engine->ring_stats;
        auto extents = engine->ring_extents();
        auto retired = engine->checkpoints.retired_pages;
        engine.reset();
        device.reset();
        device = open_file(temp.path + "/store", blocks, false, OpenMode::regular);
        if (device->created)
            throw std::runtime_error("database disappeared");
        engine = std::make_unique<Engine>(*device, population, false, format);
        for (size_t i = 0; i < population; ++i)
            verify(i);
        if (engine->epoch() != generation || engine->pages() != final ||
            engine->gap_pages() != end_gap || engine->ring_extents() != extents)
            throw std::runtime_error("recovery geometry or generation mismatch");
        if (ring) {
            if (mixed)
                std::cout << "MIXED pack=" << pack << " saved=" << stats.packed_pages_saved
                          << " small=" << sizes[0] << " medium=" << sizes[1]
                          << " large=" << sizes[2] << " extents=" << extents
                          << " first_refusal=" << first_refusal << " last_refusal=" << last_refusal;
            else
                std::cout << "RING";
            std::cout << " initial=" << initial << " final=" << final << " gap=" << gap
                      << " end_gap=" << end_gap << " refused=" << refused
                      << " scanned=" << stats.scanned << " moved=" << stats.relocated
                      << " retired=" << retired << " wraps=" << stats.wraps
                      << " skipped=" << stats.skipped_pages << " released=" << stats.released_padding;
        } else
            std::cout << "WINDOW";
        std::cout << " fill=" << fill << " number=" << w + 1 << " ops=" << length
                  << " updates=" << updates << " ttl=" << ttl << " expired=" << expired
                  << " span=" << span << " low=" << low << " peak=" << peak
                  << " copies=" << copies << " generation=" << generation << " verified=" << population
                  << " logical=" << user << " host=" << host << " pages_read=" << pages_read
                  << " elapsed_ns=" << std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count()
                  << std::endl;
    }
} catch (const std::exception& e) {
    std::cerr << "endurance: " << e.what() << std::endl;
    return 1;
}
