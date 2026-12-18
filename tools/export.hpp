// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "inspection.hpp"
#include <algorithm>

namespace tower {
// Offline only. The operator must fence all writers throughout the export.
// A second descriptor scan detects publication during copying, but cannot
// provide exclusive access to an NVMe namespace.
template <class Service>
void export_files(const std::vector<std::unique_ptr<Device>>& owners, const std::string& prefix,
                  Service service) {
    inspect_images(owners, service, [&](const auto& images) {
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
    });
}
} // namespace tower
