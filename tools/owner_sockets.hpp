// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "latency_connection.hpp"
#include "mixed_records.hpp"
#include "store.hpp"
#include <charconv>
#include <cstdint>
#include <ostream>
#include <vector>

namespace bench {

// Keep a serial request history per logical lane even when the next
// exchange uses a different socket. No socket is shared between workers.
class OwnerSockets {
  public:
    enum Mode { off, single, mixed_routes, local, next };

    static Mode parse(std::string_view name) {
        if (name == "single") return single;
        if (name == "mixed") return mixed_routes;
        if (name == "local") return local;
        if (name == "next") return next;
        throw std::invalid_argument("expected single, mixed, local or next for --owner-sockets");
    }

    static uint64_t field(std::string_view body, std::string_view name) {
        uint64_t value = 0;
        bool found = false;
        while (!body.empty()) {
            auto end = body.find("\r\n");
            if (end == body.npos)
                throw std::runtime_error("incomplete INFO field");
            auto line = body.substr(0, end);
            body.remove_prefix(end+2);
            if (!line.starts_with(name) || !line.substr(name.size()).starts_with(':'))
                continue;
            auto last = line.data()+line.size();
            auto [p, ec] = std::from_chars(line.data()+name.size()+1, last, value);
            if (found || ec != std::errc{} || p != last)
                throw std::runtime_error("invalid INFO field " + std::string(name));
            found = true;
        }
        if (!found)
            throw std::runtime_error("missing INFO field " + std::string(name));
        return value;
    }

    OwnerSockets(Mode mode, size_t owners) : mode(mode), owners(owners) {
        if (mode == off)
            return;
        if (owners < 2 || owners > 511 / mixed::clients)
            throw std::invalid_argument("owner socket count outside client budget");
        lanes.resize(mixed::clients);
        for (auto& lane : lanes) {
            lane.connections.resize(owners);
            lane.forwarded.resize(owners);
        }
    }

    size_t width() const { return mode == single ? 1 : owners; }

    size_t socket_owner(Connection& socket) const {
        auto body = socket.info();
        if (field(body, "shards") != owners || field(body, "rotate_accept") != 1)
            throw std::runtime_error("owner sockets require matching shards and --rotate-accept");
        auto owner = field(body, "reactor_owner");
        if (owner >= owners)
            throw std::runtime_error("invalid socket owner during setup");
        return owner;
    }

    void attach(size_t lane, Connection& socket) {
        auto owner = socket_owner(socket);
        auto& row = lanes.at(lane);
        if (row.connections[owner])
            throw std::runtime_error("duplicate socket owner during setup");
        row.connections[owner] = &socket;
        row.first = owner;
    }

    void begin(Connection& control) {
        auto info = control.info();
        for (size_t i = 0; i < owners; ++i)
            baseline.push_back(field(info, counter(i)));
    }

    Connection* select(uint64_t slot, std::string_view key, bool get) {
        const auto lane = slot % mixed::clients;
        auto& row = lanes[lane];
        const auto owner = tower::owner_for(key, owners);
        // Rotate the mixed control after each 20-command cycle per lane.
        size_t offset = mode == mixed_routes ? (lane + slot / (mixed::clients * mixed::clients)) % owners
                                              : size_t(mode == next);
        size_t origin = mode == single ? row.first : (owner + offset) % owners;
        if (origin != owner) {
            ++row.forwarded[owner];
            row.gets += get;
        }
        return row.connections[origin];
    }

    void finish(Connection& control, std::ostream& out) const {
        auto info = control.info();
        uint64_t total = 0, gets = 0;
        out << "ROUTES";
        for (size_t i = 0; i < owners; ++i) {
            uint64_t expected = 0;
            for (const auto& row : lanes)
                expected += row.forwarded[i];
            if (field(info, counter(i)) != baseline[i] + expected)
                throw std::runtime_error("unexpected forwarded count on owner " + std::to_string(i));
            out << " to" << i << '=' << expected;
            total += expected;
        }
        for (size_t lane = 0; lane < lanes.size(); ++lane) {
            gets += lanes[lane].gets;
            if (mode == single)
                out << " lane" << lane << '=' << lanes[lane].first;
        }
        out << " gets=" << gets << " sets=" << total-gets << '\n';
    }

  private:
    struct Lane {
        std::vector<Connection*> connections;
        std::vector<uint64_t> forwarded;
        size_t first = 0;
        uint64_t gets = 0;
    };
    static std::string counter(size_t i) { return "reactor_" + std::to_string(i) + "_forwarded"; }
    Mode mode;
    size_t owners;
    std::vector<Lane> lanes;
    std::vector<uint64_t> baseline;
};

} // namespace bench
