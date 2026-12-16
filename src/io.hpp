#pragma once
#include <memory>
#include <string>
#include <cstdint>

namespace tower {
constexpr size_t page = 4096;
struct Device {
    uint64_t blocks = 0, reads = 0, writes = 0, barriers = 0;
    virtual ~Device() = default;
    virtual void transfer(uint64_t block, char* data, size_t count, bool write) = 0;
    virtual void sync() = 0;
    std::string read(uint64_t block, size_t count = 1);
    void write(uint64_t block, std::string data);
};
std::unique_ptr<Device> open_file(const std::string& path, uint64_t blocks, bool direct);
#ifdef TOWER_SPDK
std::unique_ptr<Device> open_nvme(const std::string& transport, unsigned nsid, bool no_pci);
#endif
}
