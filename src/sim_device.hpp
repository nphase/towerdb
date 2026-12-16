// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <cstdint>
#include <map>
#include <string>
#include <vector>

namespace tower {
// Deterministic single-block I/O. Tests drive completion and persistence separately.
class SimDevice {
  public:
    using Id = uint64_t;
    enum class Outcome { success, error, timeout };
    struct Completion {
        Id id;
        Outcome status;
        std::string data;
    };

    SimDevice(size_t blocks, size_t block_bytes, size_t depth);
    Id read(size_t block);
    Id write(size_t block, std::string data, bool fua = false);
    Id flush();
    Completion complete(Id id, Outcome outcome = Outcome::success);
    void persist(size_t block, size_t bytes);
    void power_loss();
    size_t pending() const { return queue_.size(); }

  private:
    enum class Op { read, write, flush };
    struct Request {
        Op op;
        size_t block;
        std::string data;
        bool fua;
    };
    Id submit(Request request);
    size_t bytes_, depth_;
    Id next_ = 1;
    std::vector<std::string> stable_, visible_;
    std::map<Id, Request> queue_;
};
} // namespace tower
