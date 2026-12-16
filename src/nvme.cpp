#include "io.hpp"
#include <spdk/env.h>
#include <spdk/nvme.h>
#include <cstring>
#include <stdexcept>
#include <array>

namespace tower {
namespace {
struct Nvme final : Device {
    spdk_nvme_ctrlr* controller=nullptr;
    spdk_nvme_ns* ns=nullptr;
    spdk_nvme_qpair* queue=nullptr;
    struct Completion { bool done=false,error=false; };
    static void callback(void* arg,const spdk_nvme_cpl* result) {
        auto& c=*static_cast<Completion*>(arg);
        c.error=spdk_nvme_cpl_is_error(result);
        c.done=true;
    }
    void wait(int rc,Completion& c) {
        if(rc) throw std::runtime_error("NVMe submit failed");
        while(!c.done) {
            if(spdk_nvme_qpair_process_completions(queue,32)<0)
                throw std::runtime_error("NVMe controller disconnected");
        }
        if(c.error) throw std::runtime_error("NVMe completion error");
    }
    char* dma=nullptr;
    unsigned factor=0;
    bool initialized=false;
    ~Nvme() override {
        if(queue) spdk_nvme_ctrlr_free_io_qpair(queue);
        if(dma) spdk_dma_free(dma);
        if(controller) spdk_nvme_detach(controller);
        if(initialized) spdk_env_fini();
    }
    void transfer(uint64_t block,char* data,size_t n,bool w) override {
        Completion c;
        if(w) std::memcpy(dma,data,page*n);
        auto submit=w?spdk_nvme_ns_cmd_write:spdk_nvme_ns_cmd_read;
        wait(submit(ns,queue,dma,block*factor,n*factor,callback,&c,0),c);
        if(!w) std::memcpy(data,dma,page*n);
    }
    void sync() override {
        Completion c;
        wait(spdk_nvme_ns_cmd_flush(ns,queue,callback,&c),c);
        ++barriers;
    }
};
}
std::unique_ptr<Device> open_nvme(const std::string& transport,unsigned nsid,bool no_pci) {
    auto io=std::make_unique<Nvme>();
    spdk_nvme_transport_id tr{};
    if(spdk_nvme_transport_id_parse(&tr,transport.c_str()) || !tr.traddr[0] ||
       (no_pci?tr.trtype!=SPDK_NVME_TRANSPORT_TCP:tr.trtype!=SPDK_NVME_TRANSPORT_PCIE))
        throw std::invalid_argument("invalid explicit NVMe transport");
    spdk_env_opts options{};
    options.opts_size=sizeof(options);
    spdk_env_opts_init(&options);
    options.name="towerdb";
    options.no_pci=no_pci;
    options.no_huge=no_pci;
    if(no_pci) options.mem_size=128;
    spdk_pci_addr pci{};
    if(!no_pci) {
        if(spdk_pci_addr_parse(&pci,tr.traddr)) throw std::invalid_argument("PCI address");
        options.pci_allowed=&pci;
        options.num_pci_addr=1;
    }
    if(spdk_env_init(&options)<0) throw std::runtime_error("SPDK environment");
    io->initialized=true;
    io->controller=spdk_nvme_connect(&tr,nullptr,0);
    if(!io->controller) throw std::runtime_error("NVMe connect failed");
    io->ns=spdk_nvme_ctrlr_get_ns(io->controller,nsid);
    if(!io->ns || !spdk_nvme_ns_is_active(io->ns)) throw std::runtime_error("inactive namespace");
    auto sector=spdk_nvme_ns_get_sector_size(io->ns);
    if(!sector || page%sector || spdk_nvme_ns_get_md_size(io->ns) ||
       spdk_nvme_ns_get_max_io_xfer_size(io->ns)<3*page) throw std::runtime_error("unsupported geometry");
    io->factor=page/sector;
    io->blocks=spdk_nvme_ns_get_num_sectors(io->ns)/io->factor;
    io->queue=spdk_nvme_ctrlr_alloc_io_qpair(io->controller,nullptr,0);
    io->dma=static_cast<char*>(spdk_dma_zmalloc(3*page,page,nullptr));
    if(!io->dma || !io->queue) throw std::runtime_error("SPDK DMA/queue allocation");
    return io;
}
}
