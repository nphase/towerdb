#pragma once
#include "page_cache.hpp"
#include <memory>
#include <string>
#include <cstdint>
#include <vector>

namespace tower {
struct CommitPublisher {
    virtual ~CommitPublisher() = default;
    // Return only after both durability barriers. Errors fence the owner.
    virtual void publish(uint64_t slot, std::string data) = 0;
};
struct Device : CommitPublisher {
    bool created = false, profile_reads = false;
    uint64_t read_ns = 0;
    uint64_t blocks = 0, reads = 0, writes = 0, barriers = 0;
    virtual ~Device() = default;
    virtual void transfer(uint64_t block, char* data, size_t count, bool write) = 0;
    virtual void sync() = 0;
    void publish(uint64_t slot, std::string data) override {
        sync();
        write(slot, std::move(data));
        sync();
    }
    // A separate handle and scratch buffer for publishing a sealed file extent.
    virtual std::unique_ptr<Device> publisher() { return {}; }
    uint64_t cache_hits = 0, cache_misses = 0;
    void configure_cache(size_t pages) {
        pool = PageCache(pages);
        cache_hits = cache_misses = 0;
    }
    std::vector<std::string> gather(const std::vector<uint64_t>& addresses);
    std::string read(uint64_t block, size_t count = 1);
    void write(uint64_t block, std::string data);

  private:
    PageCache pool;
    virtual std::vector<std::string> gather_uncached(const std::vector<uint64_t>& addresses);
};
enum class OpenMode { regular, existing, create };
std::unique_ptr<Device> open_file(const std::string& path, uint64_t blocks, bool direct,
                                  OpenMode mode = OpenMode::regular, bool prefill = false);
#ifdef TOWER_SPDK
std::unique_ptr<Device> open_nvme(const std::string& transport, unsigned nsid, bool no_pci);
#endif
} // namespace tower
