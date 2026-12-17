// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "engine.hpp"
#include <algorithm>

namespace tower {
inline std::string commit_summary(const Engine::FileImage& image, const Engine& db) {
    return "format=" + image.descriptor.substr(0, 8) + " generation=" + std::to_string(db.epoch()) +
           " pages=" + std::to_string(db.pages()) + " indexed=" + std::to_string(db.size());
}

// All sources stay locked from SHA-256 verification through final readback.
// Replay before connecting to the target, allocating one owner's index at a time.
class Replacement {
    struct Source {
        std::unique_ptr<Device> file;
        Engine::FileImage image;
        std::string headers;
    };
    std::vector<Source> sources;

  public:
    Replacement(std::vector<std::unique_ptr<Device>> files, size_t keys,
                const std::vector<std::string>& commits) {
        if (files.empty() || files.size() > 64 || commits.size() != files.size() || !keys)
            throw std::invalid_argument("invalid restore set");
        for (size_t i = 0; i < files.size(); ++i) {
            auto& file = *files[i];
            auto headers = file.read(0, 2);
            auto image = Engine::file_image(file);
            if (file.slice || (i && (file.blocks != sources.front().file->blocks ||
                                     image.format != sources.front().image.format)))
                throw std::runtime_error("inconsistent backup layout");
            Engine db(file, keys, false, image.format, Engine::ReplayOwner{i, files.size()});
            if (commit_summary(image, db) != commits[i])
                throw std::runtime_error("backup commit mismatch");
            sources.push_back({std::move(files[i]), std::move(image), std::move(headers)});
        }
    }

    // Offline only. The caller must fence other initiators. There is no
    // erase, in-place restore, retry over a partial set or resize path.
    template <class Service>
    void install(const std::vector<std::unique_ptr<Device>>& owners, Service service) const {
        const auto n = sources.size();
        if (owners.size() != n)
            throw std::invalid_argument("replacement owner count");
        std::vector<std::string> descriptors;
        for (size_t i = 0; i < n; ++i) {
            auto& io = *owners[i];
            if (io.blocks != sources[i].file->blocks || (n == 1 && io.slice) ||
                (n > 1 && io.slice != NamespaceSlice{io.blocks * n, n, i}))
                throw std::invalid_argument("replacement geometry mismatch");
            descriptors.push_back(sources[i].image.descriptor_for(io));
        }
        // Check the entire namespace, including alternate slots, retired pages
        // and unused space in every slice, before issuing even one write.
        std::vector<uint64_t> batch;
        batch.reserve(32);
        for (auto& owner : owners) {
            owner->configure_cache(0);
            for (uint64_t b = 0; b < owner->blocks;) {
                service();
                batch.clear();
                while (batch.size() < 32 && b < owner->blocks)
                    batch.push_back(b++);
                for (auto& data : owner->gather(batch))
                    if (data.find_first_not_of('\0') != std::string::npos)
                        throw std::runtime_error("replacement is not entirely zero");
            }
        }
        const std::string blank(2 * page, 0);
        // A blank first slice could otherwise be initialized with the wrong
        // width after an interruption. This is intentionally not a commit
        // descriptor. It occupies the slot the final publication replaces.
        const auto slot = sources.front().image.slot;
        std::string marker(page, '\xff');
        marker.replace(0, 8, "TDBRSTR!");
        auto guarded = blank;
        guarded.replace(slot * page, page, marker);
        bool marked = false;
        auto unchanged = [&](size_t i) {
            service();
            if (sources[i].file->read(0, 2) != sources[i].headers)
                throw std::runtime_error("backup changed during restore");
            if (owners[i]->read(0, 2) != (marked && i == 0 ? guarded : blank))
                throw std::runtime_error("replacement changed during restore");
        };
        auto ranges = [&](size_t i, bool verify) {
            const auto& src = sources[i];
            auto span = [&](uint64_t b, uint64_t pages) {
                while (pages) {
                    service();
                    const auto count = std::min<uint64_t>(3, pages);
                    auto data = src.file->read(b, count);
                    if (!verify)
                        owners[i]->write(b, std::move(data));
                    else if (owners[i]->read(b, count) != data)
                        throw std::runtime_error("replacement data mismatch");
                    b += count;
                    pages -= count;
                }
            };
            span(src.image.first, src.image.pages);
            span(2, src.image.low_pages);
        };
        for (size_t i = 0; i < n; ++i)
            unchanged(i);
        owners[0]->write(slot, std::move(marker));
        owners[0]->sync();
        marked = true;
        for (size_t i = 0; i < n; ++i) {
            unchanged(i);
            ranges(i, false);
            owners[i]->sync();
        }
        for (size_t i = 0; i < n; ++i)
            ranges(i, true);
        for (size_t i = 0; i < n; ++i)
            unchanged(i);

        // Publish owner zero last. A cut before that point leaves a group
        // ordinary startup cannot open. Never rewrite a partial restore.
        for (size_t i = n; i-- > 0;) {
            unchanged(i);
            const auto& image = sources[i].image;
            auto& io = *owners[i];
            io.write(image.slot, descriptors[i]);
            io.sync();
            service();
            if (io.read(image.slot) != descriptors[i] ||
                Engine::file_image(io).descriptor != image.descriptor)
                throw std::runtime_error("replacement descriptor mismatch");
        }
    }
};
} // namespace tower
