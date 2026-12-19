// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "io.hpp"
#include <algorithm>
#include <istream>

namespace tower {
// The manifest binds identities and order, not transport addresses. Moving a
// controller to another PCI slot does not change the durable placement.
struct NvmeLayout {
    bool tcp, rotate;
    std::string id, serials;
    std::vector<std::string> serial, transport;

    static NvmeLayout parse(std::istream& in, size_t owners) {
        // A truncated list must not turn a four-drive format into a two-drive
        // format. Require canonical counts and a complete final newline.
        constexpr size_t limit = 128 * 1024;
        std::string data(limit + 1, '\0');
        in.read(data.data(), data.size());
        data.resize(in.gcount());
        if (!in.eof() || in.bad() || data.empty() || data.size() > limit || data.back() != '\n' ||
            owners < 2 || owners > 64)
            throw std::invalid_argument("invalid NVMe set file or owner count");
        std::string_view remaining(data);
        auto line = [&] {
            auto n = remaining.find('\n');
            auto text = remaining.substr(0, n);
            remaining.remove_prefix(n + 1);
            return text;
        };
        auto header = line();
        NvmeLayout out{};
        out.rotate = header.starts_with("tcp-rotate512 ") || header.starts_with("pcie-rotate512 ");
        out.tcp = header.starts_with("tcp ") || header.starts_with("tcp-rotate512 ");
        std::string mode = out.tcp ? "tcp" : "pcie";
        mode += out.rotate ? "-rotate512 " : " ";
        if (!header.starts_with(mode) || header.size() < mode.size() + 32)
            throw std::invalid_argument("expected NVMe set transport and ID");
        out.id = header.substr(mode.size(), 32);
        if (out.id.find_first_not_of("0123456789abcdef") != std::string::npos ||
            out.id.find_first_not_of('0') == std::string::npos)
            throw std::invalid_argument("invalid NVMe set ID");
        while (!remaining.empty()) {
            auto text = line();
            auto split = text.find('\t');
            if (split == 0 || split > 20 || text.size() <= split + 1 || text.size() > 1024 ||
                out.serial.size() >= owners)
                throw std::invalid_argument("invalid NVMe set member");
            auto sn = text.substr(0, split);
            auto route = text.substr(split + 1);
            auto printable = [](unsigned char ch) { return ch >= 32 && ch <= 126; };
            if (sn.front() == ' ' || sn.back() == ' ' || sn.find(',') != sn.npos ||
                !std::all_of(sn.begin(), sn.end(), printable) ||
                !std::all_of(route.begin(), route.end(), printable) ||
                std::find(out.serial.begin(), out.serial.end(), sn) != out.serial.end() ||
                std::find(out.transport.begin(), out.transport.end(), route) != out.transport.end())
                throw std::invalid_argument("invalid or duplicate NVMe set member");
            if (!out.serial.empty())
                out.serials += ',';
            out.serials += sn;
            out.serial.emplace_back(sn);
            out.transport.emplace_back(route);
        }
        auto n = out.serial.size();
        if (n < 2 || owners % n || header != mode + out.id + " " + std::to_string(owners) +
                                               " " + std::to_string(n))
            throw std::invalid_argument("NVMe set width or owner count mismatch");
        return out;
    }

    // One byte of count, 32 hex characters, then 60 bytes per controller.
    // Keep every available namespace identifier, including zeroes for fields
    // the controller does not provide. Compare each kind separately.
    struct Identifiers {
        std::array<uint8_t, 16> uuid{}, nguid{};
        std::array<uint8_t, 8> eui{};
    };
    std::string identity(const std::vector<Identifiers>& ids) const {
        static_assert(74 + 33 + 64 * 60 <= page - 4);
        if (ids.size() != serial.size())
            throw std::invalid_argument("NVMe identifier count");
        std::string out(1, char(ids.size()));
        out += id;
        for (size_t i = 0; i < ids.size(); ++i) {
            out += serial[i];
            out.resize(out.size() + 20 - serial[i].size(), 0);
            auto append = [&](auto field) {
                const auto& value = ids[i].*field;
                if (std::any_of(value.begin(), value.end(), [](auto byte) { return byte != 0; }))
                    for (size_t j = 0; j < i; ++j)
                        if (ids[j].*field == value)
                            throw std::invalid_argument("duplicate NVMe namespace identifier");
                out.append(reinterpret_cast<const char*>(value.data()), value.size());
            };
            append(&Identifiers::uuid);
            append(&Identifiers::nguid);
            append(&Identifiers::eui);
        }
        return out;
    }

    struct Placement {
        NamespaceSlice logical;
        uint64_t member, base;
    };
    Placement place(uint64_t pages, size_t owners, size_t owner) const {
        auto n = serial.size();
        if (n < 2 || owners > 64 || !owners || owners % n || owner >= owners ||
            pages % (owners / n) || pages / (owners / n) > (1ULL << 40))
            throw std::invalid_argument("NVMe set requires equal whole slices");
        NamespaceSlice logical{pages * n, owners, owner};
        return {logical, owner / (owners / n), logical.length() * (owner % (owners / n))};
    }
};

// A raw replacement or a new multi-device layout must be entirely blank.
// The caller owns the admin poller, including while scanning unused space.
template <class Service>
void check_blank(const std::vector<std::unique_ptr<Device>>& owners, Service service) {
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
}
} // namespace tower
