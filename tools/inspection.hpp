// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "engine.hpp"
#include "set_device.hpp"

namespace tower {
inline std::string commit_summary(const Engine::FileImage& image, const Engine& db) {
    return "format=" + image.descriptor.substr(0, 8) + " generation=" + std::to_string(db.epoch()) +
           " pages=" + std::to_string(db.pages()) + " indexed=" + std::to_string(db.size());
}

// The operator fences all writers. Compare both descriptors on every
// owner after the entire scan, including those visited first.
template <class Service, class Scan>
void inspect_images(const std::vector<std::unique_ptr<Device>>& owners, Service& service, Scan scan,
                    const std::string& operation = "export", bool files = false) {
    if (owners.empty() || owners.size() > 64)
        throw std::invalid_argument("invalid " + operation + " width");
    std::vector<Engine::FileImage> images;
    std::vector<std::string> headers;
    for (size_t i = 0; i < owners.size(); ++i) {
        service();
        auto& io = *owners[i];
        if (io.set_identity != owners.front()->set_identity ||
            (files && (!io.set_identity.empty() || io.blocks != owners.front()->blocks)) ||
            (!files && owners.size() > 1) != io.slice.has_value() ||
            (io.slice && (io.slice->owner != i || io.slice->count != owners.size() ||
                          io.slice->pages != owners.front()->slice->pages)))
            throw std::runtime_error("inconsistent " + operation + " layout");
        headers.push_back(io.read(0, 2));
        images.push_back(Engine::file_image(io));
        if (images.front().format != images.back().format)
            throw std::runtime_error("inconsistent " + operation + " format");
    }
    scan(images);
    for (size_t i = 0; i < owners.size(); ++i) {
        service();
        if (auto* area = owners[i]->rotated())
            area->recheck();
        if (owners[i]->read(0, 2) != headers[i])
            throw std::runtime_error("source changed during " + operation);
    }
}

// Replay through a read-only view. No initialization, publishers, cache
// writes or maintenance. Retain the namespace placement and scan width.
template <class Service>
class InspectionDevice final : public Device {
    Device& source;
    Service& poll;
    bool supports_read_ahead() const override { return source.can_read_ahead(); }

  public:
    InspectionDevice(Device& origin, Service& service) : source(origin), poll(service) {
        blocks = source.blocks;
        slice = source.slice;
        set_identity = source.set_identity;
    }
    void service() override { poll(); }
    void transfer(uint64_t block, char* data, size_t count, bool writing) override {
        if (writing)
            throw std::logic_error("write during offline verification");
        poll();
        source.transfer(block, data, count, false);
    }
    void sync() override { throw std::logic_error("flush during offline verification"); }
};

template <class Service>
std::vector<std::string> verify_images(const std::vector<std::unique_ptr<Device>>& owners,
                                       size_t keys, Service service,
                                       Engine::RingIndex index = Engine::RingIndex::standard) {
    if (!keys || keys > 100'000'000'000ULL)
        throw std::invalid_argument("invalid capacity");
    std::vector<std::string> summaries;
    inspect_images(owners, service, [&](const auto& images) {
        for (size_t i = 0; i < owners.size(); ++i) {
            InspectionDevice view(*owners[i], service);
            Engine db(view, keys, false, images[i].format, Engine::ReplayOwner{i, owners.size()}, index);
            summaries.push_back(commit_summary(images[i], db));
        }
    }, "verification");
    return summaries;
}
} // namespace tower
