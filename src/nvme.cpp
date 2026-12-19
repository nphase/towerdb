// SPDX-License-Identifier: BUSL-1.1
#include "nvme_attach.hpp"
#include "nvme_layout.hpp"
#ifdef TOWER_SCRATCH
#include "scratch.hpp"
#endif
#include "nvme_reads.hpp"
#include "progress_trace.hpp"
#include <fstream>
#include <spdk/env.h>
#include <spdk/nvme.h>
#include <spdk/uuid.h>
#include <chrono>
#include <cstring>
#include <stdexcept>
#include <array>
#include <sched.h>

namespace tower {
namespace {
static NvmeLayout::Identifiers namespace_ids(spdk_nvme_ns* ns) {
    NvmeLayout::Identifiers ids;
    if (const auto* uuid = spdk_nvme_ns_get_uuid(ns))
        std::memcpy(ids.uuid.data(), uuid->u.raw, ids.uuid.size());
    if (const auto* nguid = spdk_nvme_ns_get_nguid(ns))
        std::memcpy(ids.nguid.data(), nguid, ids.nguid.size());
    const auto* data = spdk_nvme_ns_get_data(ns);
    std::memcpy(ids.eui.data(), &data->eui64, ids.eui.size());
    return ids;
}

struct Controllers final : NvmeAdmin {
    std::vector<spdk_nvme_ctrlr*> attached;
    bool initialized = false;
    // Only the offline controller tool allocates this buffer. Keep its DMA
    // storage and callback state alive through detach on an admin failure.
    void* log_buffer = nullptr;
    bool log_done = false, log_error = false;
    ~Controllers() override {
        for (auto* controller : attached)
            spdk_nvme_detach(controller);
        if (log_buffer)
            spdk_dma_free(log_buffer);
        if (initialized)
            spdk_env_fini();
    }
    void log_page(spdk_nvme_ctrlr* controller, uint8_t page_id, uint32_t nsid, uint16_t group,
                  std::array<uint8_t, 512>& out) {
        using namespace std::chrono;
        if (!log_buffer)
            log_buffer = spdk_dma_zmalloc(out.size(), page, nullptr);
        if (!log_buffer)
            throw std::runtime_error("NVMe health DMA allocation");
        std::memset(log_buffer, 0, out.size());
        log_done = log_error = false;
        auto complete = [](void* arg, const spdk_nvme_cpl* result) {
            auto* self = static_cast<Controllers*>(arg);
            self->log_error = spdk_nvme_cpl_is_error(result);
            self->log_done = true;
        };
        // Retain asynchronous events. SPDK fills the transfer length.
        constexpr uint32_t retain = 1u << 15;
        if (spdk_nvme_ctrlr_cmd_get_log_page_ext(controller, page_id, nsid, log_buffer,
                out.size(), 0, retain, uint32_t(group) << 16, 0, complete, this))
            throw std::runtime_error("NVMe health request submission");
        auto deadline = steady_clock::now() + seconds(10);
        while (!log_done) {
            if (spdk_nvme_ctrlr_process_admin_completions(controller) < 0)
                throw std::runtime_error("NVMe health controller disconnected");
            if (steady_clock::now() > deadline)
                throw std::runtime_error("NVMe health read timed out");
            service();
        }
        if (log_error)
            throw std::runtime_error("NVMe health log request failed");
        std::memcpy(out.data(), log_buffer, out.size());
    }

    std::vector<NvmeHealth> health() override {
        std::vector<NvmeHealth> pages;
        for (auto* controller : attached) {
            auto& out = pages.emplace_back();
            const auto* id = spdk_nvme_ctrlr_get_data(controller);
            auto add = [&](const auto& field) {
                out.identity.append(reinterpret_cast<const char*>(&field), sizeof(field));
            };
            add(id->sn);
            add(id->mn);
            add(id->fr);
            auto* ns = spdk_nvme_ctrlr_get_ns(controller, 1);
            const auto* data = spdk_nvme_ns_get_data(ns);
            auto ids = namespace_ids(ns);
            add(ids.nguid);
            add(ids.eui);
            add(ids.uuid);
            log_page(controller, SPDK_NVME_LOG_HEALTH_INFORMATION, SPDK_NVME_GLOBAL_NS_TAG,
                     0, out.smart);
            if (id->ctratt.bits.endurance_groups && data->endgid) {
                out.group_id = data->endgid;
                log_page(controller, SPDK_NVME_LOG_ENDURANCE_GROUP_INFORMATION, 0,
                         out.group_id, out.endurance);
            }
        }
        return pages;
    }

    // TCP keep-alives are submitted by SPDK's admin poller. Check the
    // deadline during long replays and I/O waits as well as on idle ticks.
    uint64_t admin_interval = 0, next_admin = 0;
    void service() override {
        if (!admin_interval)
            return;
        auto now = spdk_get_ticks();
        if (now < next_admin)
            return;
        for (size_t i = 0; i < attached.size(); ++i)
            if (spdk_nvme_ctrlr_process_admin_completions(attached[i]) < 0)
                throw std::runtime_error("NVMe admin queue disconnected on controller " +
                                         std::to_string(i));
        next_admin = now + admin_interval;
    }
};

struct Nvme final : Device, AsyncReader, AsyncCommit {
    std::shared_ptr<Controllers> admin;
    uint64_t base = 0;
    spdk_nvme_ns* ns = nullptr;
    spdk_nvme_qpair* queue = nullptr;
    struct Completion {
        bool done = false, error = false;
        ProgressTrace::Watch* watch = nullptr;
        bool submit_failed(int rc) {
            if (rc && watch) {
                watch->release();
                watch = nullptr;
            }
            return rc != 0;
        }
    };
    void arm(Completion& c, char op, bool descriptor = false) {
        c = {};
        if (progress_trace) {
            c.watch = progress_trace->issue(op, ProgressTrace::now());
            c.watch->descriptor = descriptor;
        }
    }
    int poll_queue(uint32_t maximum) {
        auto* trace = progress_trace.get();
        if (!trace)
            return spdk_nvme_qpair_process_completions(queue, maximum);
        auto start = ProgressTrace::now();
        trace->poll_begin(start);
        auto rc = spdk_nvme_qpair_process_completions(queue, maximum);
        trace->poll_end(start, ProgressTrace::now());
        return rc;
    }
    static void callback(void* arg, const spdk_nvme_cpl* result) {
        auto& c = *static_cast<Completion*>(arg);
        if (c.watch)
            c.watch->finish(ProgressTrace::now());
        c.error = spdk_nvme_cpl_is_error(result);
        c.done = true;
    }
    void service() override {
        if (!slice)
            admin->service();
    }
    uint64_t lba(uint64_t block, size_t count, size_t max_pages = 3) const {
        if (!count || count > max_pages || block >= blocks || count > blocks - block)
            throw std::out_of_range("NVMe slice boundary");
        return (base + block) * factor;
    }
    void wait(int rc, Completion& c) {
        if (c.submit_failed(rc))
            throw std::runtime_error("NVMe submit failed");
        while (!c.done) {
            service();
            if (poll_queue(32) < 0)
                throw std::runtime_error("NVMe controller disconnected");
        }
        if (c.error)
            throw std::runtime_error("NVMe completion error");
    }
    static constexpr size_t depth = 32;
    std::array<Completion, depth> completions{};
    char* dma = nullptr;

    // Keep write DMA and completion independent of both read
    // paths. Synchronous probes can process this completion on the same qpair.
    char* commit_dma = nullptr;
    Completion publication;
    size_t commit_pages = 3;
    AsyncCommit* async_commit(bool coalesce = false) override {
        if (commit_dma)
            throw std::logic_error("duplicate async publisher");
        commit_pages = coalesce ? max_reclaim_pages : 3;
        commit_dma = static_cast<char*>(spdk_dma_zmalloc(commit_pages * page, page, nullptr));
        if (!commit_dma)
            throw std::runtime_error("NVMe commit DMA allocation");
        return this;
    }
    void submit_flush() override {
        arm(publication, 'F');
        if (publication.submit_failed(spdk_nvme_ns_cmd_flush(ns, queue, callback, &publication)))
            throw std::runtime_error("NVMe commit flush submission failed");
    }
    void submit_write(uint64_t block, std::string_view data) override {
        size_t count = data.size() / page;
        if (!count || count > 3 || data.size() % page || block >= blocks || count > blocks - block)
            throw std::logic_error("invalid NVMe publication extent");
        std::memcpy(commit_dma, data.data(), data.size());
        arm(publication, 'W', block < 2);
        int rc = spdk_nvme_ns_cmd_write(ns, queue, commit_dma, lba(block, count), count * factor,
                                        callback, &publication, 0);
        if (publication.submit_failed(rc))
            throw std::runtime_error("NVMe commit write submission failed");
    }
    void submit_run(std::span<const DataWrite> run) override {
        // Copy straight into the one publication DMA buffer. A run can
        // never include either descriptor or cross a namespace slice.
        if (!commit_dma || run.size() < 2 || run.size() > 4 || current_stage() != Stage::data)
            throw std::logic_error("unexpected NVMe relocation run");
        const auto block = run.front().block;
        size_t used = 0;
        for (const auto& e : run) {
            if (block < 2 || e.block != block + used / page ||
                e.data.size() > commit_pages * page - used)
                throw std::logic_error("invalid NVMe relocation run");
            std::memcpy(commit_dma + used, e.data.data(), e.data.size());
            used += e.data.size();
        }
        const auto count = used / page;
        auto sector = lba(block, count, commit_pages);
        arm(publication, 'W');
        int rc = spdk_nvme_ns_cmd_write(ns, queue, commit_dma, sector, count * factor,
                                        callback, &publication, 0);
        if (publication.submit_failed(rc))
            throw std::runtime_error("NVMe relocation submission failed");
    }
    bool step_done() override {
        if (!publication.done)
            poll_reads();
        if (publication.error)
            throw std::runtime_error("NVMe commit completion failed");
        return publication.done;
    }

    // Separate from the normal scratch area so a fingerprint collision can
    // use a synchronous probe without touching any outstanding read.
    char* async_dma = nullptr;
    NvmeReadSlots slots;
    static constexpr size_t max_slots = limit + copy_slots;
    // One foreground publication and one inline transfer in addition to
    // all asynchronous reader slots and the synchronous gather buffer.
    static_assert(max_slots + depth + 2 <= ProgressTrace::tickets);
    std::array<Completion, max_slots> pending{};
    AsyncReader* async_reader(size_t n) override {
        slots.initialize(n);
        async_dma = static_cast<char*>(spdk_dma_zmalloc(n * 3 * page, page, nullptr));
        if (!async_dma)
            throw std::runtime_error("NVMe read DMA allocation");
        return this;
    }
    void submit(size_t slot, uint64_t block, size_t count) override {
        auto sector = lba(block, count);
        slots.reserve(slot, count);
        post_read(slot, sector, count);
    }
    void submit_reclaim(size_t slot, uint64_t block, size_t count) override {
        if (block < 2)
            throw std::logic_error("reclamation read includes descriptor");
        auto sector = lba(block, count, max_reclaim_pages);
        slots.reserve_reclaim(slot, count);
        post_read(slot, sector, count);
    }
    void post_read(size_t slot, uint64_t sector, size_t count) {
        arm(pending[slot], 'R');
        int rc = spdk_nvme_ns_cmd_read(ns, queue, async_dma + slot * 3 * page, sector,
                                       count * factor, callback, &pending[slot], 0);
        if (pending[slot].submit_failed(rc)) {
            slots.release(slot);
            throw std::runtime_error("NVMe read submission failed");
        }
    }
    void poll_reads() override {
        service();
        if (poll_queue(limit) < 0)
            throw std::runtime_error("NVMe disconnected during read");
    }
    std::optional<std::string_view> completed(size_t slot) override {
        const auto count = slots.length(slot);
        if (!pending[slot].done)
            return {};
        if (pending[slot].error)
            throw std::runtime_error("NVMe read completion failed");
        return std::string_view(async_dma + slot * 3 * page, count * page);
    }
    void release(size_t slot) noexcept override {
        reads += slots.release(slot);
    }
    std::vector<std::string> gather_uncached(const std::vector<uint64_t>& addresses) override {
        for (auto a : addresses)
            if (a >= blocks)
                throw std::out_of_range("gather address");
        std::vector<std::string> result(addresses.size(), std::string(page, 0));
        for (size_t pos = 0; pos < addresses.size(); pos += depth) {
            const size_t n = std::min(depth, addresses.size() - pos);
            size_t issued = 0;
            for (; issued < n; ++issued) {
                arm(completions[issued], 'R');
                int rc = spdk_nvme_ns_cmd_read(ns, queue, dma + issued * page,
                                               lba(addresses[pos + issued], 1), factor, callback,
                                               &completions[issued], 0);
                if (completions[issued].submit_failed(rc))
                    break;
            }
            // Drain every submitted command before any DMA slot can be reused.
            bool failed = issued != n;
            for (size_t i = 0; i < issued; ++i) {
                while (!completions[i].done) {
                    service();
                    if (poll_queue(depth) < 0)
                        throw std::runtime_error("NVMe disconnected during gather");
                }
                failed |= completions[i].error;
                std::memcpy(result[pos + i].data(), dma + i * page, page);
            }
            if (failed)
                throw std::runtime_error("NVMe batch failed");
            reads += issued;
        }
        return result;
    }
    unsigned factor = 0;
    ~Nvme() override {
        if (queue)
            spdk_nvme_ctrlr_free_io_qpair(queue);
        if (commit_dma)
            spdk_dma_free(commit_dma);
        if (async_dma)
            spdk_dma_free(async_dma);
        if (dma)
            spdk_dma_free(dma);
    }
    bool supports_read_ahead() const override { return true; }
    void transfer(uint64_t block, char* data, size_t n, bool w) override {
        // Synchronous scans reuse the existing gather buffer.
        static_assert(replay_pages <= depth);
        Completion c;
        auto sector = lba(block, n, w ? 3 : replay_pages);
        if (w)
            std::memcpy(dma, data, page * n);
        auto submit = w ? spdk_nvme_ns_cmd_write : spdk_nvme_ns_cmd_read;
        arm(c, w ? 'W' : 'R', w && block < 2);
        wait(submit(ns, queue, dma, sector, n * factor, callback, &c, 0), c);
        if (!w)
            std::memcpy(data, dma, page * n);
    }
    void sync() override {
        Completion c;
        arm(c, 'F');
        wait(spdk_nvme_ns_cmd_flush(ns, queue, callback, &c), c);
        ++barriers;
    }
};

NvmeSet connect_drives(const std::vector<std::string>& routes, unsigned nsid, bool tcp,
                       size_t count, const NvmeLayout* layout,
                       std::optional<std::string_view> restore_serial) {
    if (!count || count > 64)
        throw std::invalid_argument("NVMe owner count");
#ifdef TOWER_SCRATCH
    if (nsid != 1 || routes.size() != 1 || count != 4 || layout || restore_serial)
        throw std::invalid_argument("scratch requires one controller and four owners");
#endif
    auto admin = std::make_shared<Controllers>();
    admin->attached.reserve(routes.size());
    std::vector<spdk_nvme_transport_id> addresses(routes.size());
    std::vector<spdk_pci_addr> allowed;
    for (size_t i = 0; i < routes.size(); ++i) {
        auto& tr = addresses[i];
        if (spdk_nvme_transport_id_parse(&tr, routes[i].c_str()) || !tr.traddr[0] ||
            (tcp ? tr.trtype != SPDK_NVME_TRANSPORT_TCP : tr.trtype != SPDK_NVME_TRANSPORT_PCIE))
            throw std::invalid_argument("invalid explicit NVMe transport");
        if (!tcp) {
            spdk_pci_addr pci{};
            if (spdk_pci_addr_parse(&pci, tr.traddr))
                throw std::invalid_argument("PCI address");
            for (const auto& other : allowed)
                if (spdk_pci_addr_compare(&pci, &other) == 0)
                    throw std::invalid_argument("duplicate PCI address");
#ifdef __linux__
            static_assert(offsetof(spdk_nvme_registers, cc) == 0x14);
            static_assert(offsetof(spdk_nvme_registers, csts) == 0x1c);
            char bdf[32]{};
            if (spdk_pci_addr_fmt(bdf, sizeof(bdf), &pci) < 0)
                throw std::runtime_error("format PCI address");
            check_pcie_attach(std::filesystem::path("/sys/bus/pci/devices") / bdf);
#endif
            allowed.push_back(pci);
        }
    }
    spdk_env_opts options{};
    options.opts_size = sizeof(options);
    spdk_env_opts_init(&options);
    options.name = "towerdb";
    // Do not silently run DPDK on CPU 0 outside the requested cpuset.
    auto cpu = sched_getcpu();
    if (cpu < 0)
        throw std::runtime_error("get NVMe admin CPU");
    std::string mapping = "0@" + std::to_string(cpu);
    options.core_mask = nullptr;
    options.lcore_map = mapping.c_str();
    options.no_pci = tcp;
    options.no_huge = tcp;
    if (tcp)
        options.mem_size = 128 + (routes.size() - 1) * 16;
    if (!tcp) {
        options.pci_allowed = allowed.data();
        options.num_pci_addr = allowed.size();
    }
    if (spdk_env_init(&options) < 0)
        throw std::runtime_error("SPDK environment");
    admin->initialized = true;
    if (tcp)
        admin->admin_interval = spdk_get_ticks_hz() / 10;
    struct Member {
        spdk_nvme_ns* ns;
        unsigned factor;
        uint64_t pages;
    };
    std::vector<Member> members;
    std::vector<NvmeLayout::Identifiers> ids;
    for (size_t i = 0; i < addresses.size(); ++i) {
        admin->service();
        auto* controller = spdk_nvme_connect(&addresses[i], nullptr, 0);
        if (!controller)
            throw std::runtime_error("NVMe connect failed");
        admin->attached.push_back(controller);
        auto ns = spdk_nvme_ctrlr_get_ns(controller, nsid);
        if (!ns || !spdk_nvme_ns_is_active(ns))
            throw std::runtime_error("inactive namespace");
        auto sector = spdk_nvme_ns_get_sector_size(ns);
        if (!sector || page % sector || spdk_nvme_ns_get_md_size(ns) ||
            spdk_nvme_ns_get_max_io_xfer_size(ns) < 3 * page)
            throw std::runtime_error("unsupported geometry");
        unsigned factor = page / sector;
        uint64_t sectors = spdk_nvme_ns_get_num_sectors(ns);
#ifdef TOWER_SCRATCH
        const auto* data = spdk_nvme_ctrlr_get_data(controller);
        std::string_view actual(reinterpret_cast<const char*>(data->sn), sizeof(data->sn));
        while (!actual.empty() && (actual.back() == ' ' || actual.back() == '\0'))
            actual.remove_suffix(1);
#ifdef TOWER_ADDRESS_PROBE
        auto select_region = scratch::select_probe;
#else
        auto select_region = scratch::select;
#endif
        scratch::region = select_region(scratch::setting("TOWER_SCRATCH_SERIAL"), actual,
                                        scratch::setting("TOWER_SCRATCH_SLOT"), sectors / factor);
        sectors = scratch::region.length * factor;
#endif
        if (layout || restore_serial) {
            const auto* data = spdk_nvme_ctrlr_get_data(controller);
            std::string_view serial(reinterpret_cast<const char*>(data->sn), sizeof(data->sn));
            while (!serial.empty() && (serial.back() == ' ' || serial.back() == '\0'))
                serial.remove_suffix(1);
            if (serial.empty() || serial != (layout ? std::string_view(layout->serial[i]) : *restore_serial))
                throw std::runtime_error(layout ? "NVMe set serial mismatch"
                                                : "replacement controller serial mismatch");
            if (sectors % (factor * (count / routes.size())))
                throw std::runtime_error("replacement requires whole equal slices");
        }
        if (layout)
            ids.push_back(namespace_ids(ns));
        if (i && members.front().pages != sectors / factor)
            throw std::runtime_error("unequal NVMe set member sizes");
        members.push_back({ns, factor, sectors / factor});
    }
    const std::string identity = layout ? layout->identity(ids) : std::string{};
    NvmeSet devices{admin, {}};
    for (size_t id = 0; id < count; ++id) {
        admin->service();
        auto io = std::make_unique<Nvme>();
        io->admin = admin;
        auto pages = members.front().pages;
        size_t member = 0;
        if (layout) {
            const auto placement = layout->place(pages, count, id);
            member = placement.member;
            io->base = placement.base;
            io->slice = placement.logical;
            io->set_identity = identity;
        } else if (count > 1) {
            io->slice = NamespaceSlice{pages, count, id};
            io->base = io->slice->base();
        }
#ifdef TOWER_SCRATCH
        io->base += scratch::region.base();
#endif
        io->blocks = io->slice ? io->slice->length() : pages;
        io->ns = members[member].ns;
        io->factor = members[member].factor;
        io->queue = spdk_nvme_ctrlr_alloc_io_qpair(admin->attached[member], nullptr, 0);
        io->dma = static_cast<char*>(spdk_dma_zmalloc(Nvme::depth * page, page, nullptr));
        if (!io->dma || !io->queue)
            throw std::runtime_error("SPDK DMA/queue allocation");
        devices.owners.push_back(std::move(io));
    }
    return devices;
}

} // namespace

NvmeSet open_nvme_set(const std::string& transport, unsigned nsid, bool no_pci, size_t count,
                      std::optional<std::string_view> restore_serial) {
    return connect_drives({transport}, nsid, no_pci, count, nullptr, restore_serial);
}

NvmeSet open_nvme_layout(const std::string& path, size_t owners,
                         std::optional<std::string_view> expected_serials) {
    std::ifstream input(path);
    auto layout = NvmeLayout::parse(input, owners);
    if (expected_serials && layout.serials != *expected_serials)
        throw std::invalid_argument("replacement set serial mismatch");
    return connect_drives(layout.transport, 1, layout.tcp, owners, &layout, {});
}

std::unique_ptr<Device> open_nvme(const std::string& transport, unsigned nsid, bool no_pci) {
    auto devices = open_nvme_set(transport, nsid, no_pci, 1);
    return std::move(devices.owners.front());
}
} // namespace tower
