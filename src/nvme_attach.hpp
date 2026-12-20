// SPDX-License-Identifier: BUSL-1.1
#pragma once
#ifdef __linux__
#include <cstdint>
#include <endian.h>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

namespace tower {
// UIO process death can leave a live controller with the previous process's
// queues. Check before DPDK maps guest memory or SPDK enables bus mastering.
// The operator still has to ensure exclusive ownership throughout attachment.
inline void check_pcie_attach(const std::filesystem::path& device) {
    auto driver = std::filesystem::read_symlink(device / "driver").filename();
    if (driver == "vfio-pci")
        return;
    if (driver != "uio_pci_generic" && driver != "igb_uio")
        throw std::runtime_error("expected a dedicated SPDK PCI driver");
    std::string type;
    if (!(std::ifstream(device / "class") >> type) || type != "0x010802")
        throw std::runtime_error("expected an NVMe controller for UIO");
    constexpr size_t length = 0x20;
    int fd = ::open((device / "resource0").c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        throw std::runtime_error("cannot open UIO NVMe registers");
    struct stat st {};
    void* bar = MAP_FAILED;
    if (::fstat(fd, &st) == 0 && st.st_size >= static_cast<off_t>(length))
        bar = ::mmap(nullptr, length, PROT_READ, MAP_SHARED, fd, 0);
    ::close(fd);
    if (bar == MAP_FAILED)
        throw std::runtime_error("cannot map UIO NVMe registers");
    auto* regs = static_cast<volatile const uint32_t*>(bar);
    auto cc = le32toh(regs[0x14 / 4]);
    auto csts = le32toh(regs[0x1c / 4]);
    ::munmap(bar, length);
    // CC.EN, CSTS.RDY and CSTS.CFS must all be clear. Accept only
    // normal or completed shutdown, never an in-progress or unknown state.
    const auto shutdown = (csts >> 2) & 3u;
    if ((cc & 1u) || (csts & 3u) || (shutdown != 0 && shutdown != 2))
        throw std::runtime_error("unsafe UIO NVMe state: fence writers and reset controller before SPDK attach");
}
} // namespace tower
#endif
