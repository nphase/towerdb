// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "engine.hpp"
#include <algorithm>

namespace tower {
// Offline only. The operator must fence all writers throughout the export.
// A second descriptor scan detects publication during copying, but cannot
// provide exclusive access to an NVMe namespace.
template <class Service>
void export_files(const std::vector<std::unique_ptr<Device>>& owners, const std::string& prefix,
                  Service service) {
    if (owners.empty() || owners.size() > 64)
        throw std::invalid_argument("invalid export width");
    std::vector<Engine::FileImage> images;
    std::vector<std::string> headers;
    for (size_t i = 0; i < owners.size(); ++i) {
        service();
        auto& io = *owners[i];
        if (io.set_identity != owners.front()->set_identity ||
            (owners.size() > 1) != io.slice.has_value() ||
            (io.slice && (io.slice->owner != i || io.slice->count != owners.size() ||
                          io.slice->pages != owners.front()->slice->pages)))
            throw std::runtime_error("inconsistent export layout");
        headers.push_back(io.read(0, 2));
        images.push_back(Engine::file_image(io));
        if (images.front().format != images.back().format)
            throw std::runtime_error("inconsistent export format");
    }
    for (size_t i = 0; i < owners.size(); ++i) {
        auto& io = *owners[i];
        const auto& image = images[i];
        auto name = prefix + "." + std::to_string(owners.size()) + "." + std::to_string(i);
        auto file = open_file(name, io.blocks, false, OpenMode::create);
        auto copy = [&](uint64_t first, uint64_t pages) {
            for (uint64_t j = 0; j < pages;) {
                service();
                auto n = std::min<uint64_t>(3, pages - j);
                auto data = io.read(first + j, n);
                file->write(first + j, data);
                if (file->read(first + j, n) != data)
                    throw std::runtime_error("export data mismatch");
                j += n;
            }
        };
        copy(image.first, image.pages);
        copy(2, image.low_pages);
        file->publish(image.slot, image.descriptor);
        if (file->read(image.slot) != image.descriptor)
            throw std::runtime_error("export descriptor mismatch");
    }
    for (size_t i = 0; i < owners.size(); ++i) {
        service();
        if (owners[i]->read(0, 2) != headers[i])
            throw std::runtime_error("source changed during export");
    }
}
} // namespace tower
