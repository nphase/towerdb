// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "inspection.hpp"
#include "nvme_layout.hpp"
#include <algorithm>

namespace tower {
// All sources stay locked from SHA-256 verification through final readback.
// Replay before connecting to the target, allocating one owner's index at a time.
class Replacement {
    struct Source {
        std::unique_ptr<Device> file;
        Engine::FileImage image;
        std::string headers;
        uint64_t generation;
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
            sources.push_back({std::move(files[i]), std::move(image), std::move(headers), db.epoch()});
        }
    }

    // Offline only. The caller must fence other initiators. There is no
    // erase, in-place restore, retry over a partial set or resize path.
    template <class Service>
    void install(const std::vector<std::unique_ptr<Device>>& owners, Service service) const {
        const auto n = sources.size();
        if (owners.size() != n)
            throw std::invalid_argument("replacement owner count");
        const bool rotating = owners.front()->rotated() != nullptr;
        if (rotating && sources.front().image.format != Engine::Format::ring)
            throw std::invalid_argument("rotate512 requires a ring backup");
        std::vector<std::string> descriptors;
        for (size_t i = 0; i < n; ++i) {
            auto& io = *owners[i];
            if (bool(io.rotated()) != rotating || io.set_identity != owners.front()->set_identity ||
                io.blocks != sources[i].file->blocks || (n == 1 && io.slice) ||
                (n > 1 && io.slice != NamespaceSlice{io.blocks * n, n, i}))
                throw std::invalid_argument("replacement geometry mismatch");
            descriptors.push_back(sources[i].image.descriptor_for(io));
        }
        // Check the entire namespace, including alternate slots, retired pages
        // and unused space in every slice, before issuing even one write.
        check_blank(owners, service);
        const std::string blank(2 * page, 0);
        // Guard the first slice on EVERY physical controller before copying
        // any data. Even a legacy single-device initializer must refuse to
        // format a member of an interrupted restore. Each guard occupies
        // the slot that the final publication for that owner replaces.
        const auto stride = n / owners.front()->member_count();
        std::string marker(page, '\xff');
        marker.replace(0, 8, "TDBRSTR!");
        bool marked = false;
        auto unchanged = [&](size_t i) {
            service();
            if (sources[i].file->read(0, 2) != sources[i].headers)
                throw std::runtime_error("backup changed during restore");
            if (rotating && marked)
                owners[i]->rotated()->recheck();
            auto expected = blank;
            if (marked && !rotating && i % stride == 0)
                expected.replace(sources[i].image.slot * page, page, marker);
            if (owners[i]->read(0, 2) != expected)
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
        if (rotating) {
            // Permanent, independently checksummed guards replace the transient
            // marker. No logical descriptor exists until final publication.
            for (size_t i = 0; i < n; ++i) {
                service();
                owners[i]->rotated()->reserve(sources[i].generation);
            }
        } else {
            for (size_t i = 0; i < n; i += stride) {
                service();
                owners[i]->write(sources[i].image.slot, marker);
                owners[i]->sync();
            }
        }
        marked = true;
        for (size_t i = 0; i < n; i += stride)
            unchanged(i);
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
            if (auto* area = io.rotated())
                area->recheck();
            if (io.read(image.slot) != descriptors[i] ||
                Engine::file_image(io).descriptor != image.descriptor)
                throw std::runtime_error("replacement descriptor mismatch");
        }
    }
};
} // namespace tower
