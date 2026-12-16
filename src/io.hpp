#pragma once
#include <memory>
#include <string>
#include <cstdint>
#include <vector>

namespace tower {
constexpr size_t page = 4096;
struct Device {
    bool created = false;
    uint64_t blocks = 0, reads = 0, writes = 0, barriers = 0;
    virtual ~Device() = default;
    virtual void transfer(uint64_t block, char* data, size_t count, bool write) = 0;
    virtual void sync() = 0;
    // A separate handle and scratch buffer for publishing a sealed file extent.
    virtual std::unique_ptr<Device> publisher() { return {}; }
    virtual std::vector<std::string> gather(const std::vector<uint64_t>& addresses) {
        std::vector<std::string> result;
        for (auto block : addresses)
            result.push_back(read(block));
        return result;
    }
    std::string read(uint64_t block, size_t count = 1);
    void write(uint64_t block, std::string data);
};
enum class OpenMode { regular, existing, create };
std::unique_ptr<Device> open_file(const std::string& path, uint64_t blocks, bool direct,
                                  OpenMode mode = OpenMode::regular);
#ifdef TOWER_SPDK
std::unique_ptr<Device> open_nvme(const std::string& transport, unsigned nsid, bool no_pci);
#endif
} // namespace tower
