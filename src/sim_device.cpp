// SPDX-License-Identifier: BUSL-1.1
#include "sim_device.hpp"
#include <stdexcept>
#include <utility>

namespace tower {
SimDevice::SimDevice(size_t blocks, size_t bytes, size_t depth) : bytes_(bytes), depth_(depth) {
    if (!blocks || !bytes || !depth)
        throw std::invalid_argument("invalid geometry");
    stable_.resize(blocks, std::string(bytes, '\0'));
    visible_ = stable_;
}

SimDevice::Id SimDevice::submit(Request request) {
    if (request.block >= stable_.size())
        throw std::out_of_range("block");
    if (queue_.size() == depth_)
        throw std::overflow_error("queue full");
    queue_.emplace(next_, std::move(request));
    return next_++;
}

SimDevice::Id SimDevice::read(size_t block) {
    return submit({Op::read, block, {}, false});
}
SimDevice::Id SimDevice::write(size_t block, std::string data, bool fua) {
    if (data.size() != bytes_)
        throw std::invalid_argument("expected one block");
    return submit({Op::write, block, std::move(data), fua});
}
SimDevice::Id SimDevice::flush() {
    return submit({Op::flush, 0, {}, false});
}

SimDevice::Completion SimDevice::complete(Id id, Outcome outcome) {
    auto entry = queue_.extract(id);
    if (!entry)
        throw std::out_of_range("unknown or cancelled request");
    auto& r = entry.mapped();
    Completion result{id, outcome, {}};
    if (outcome != Outcome::success)
        return result;
    switch (r.op) {
    case Op::read:
        result.data = visible_[r.block];
        break;
    case Op::write:
        visible_[r.block] = std::move(r.data);
        if (r.fua)
            stable_[r.block] = visible_[r.block];
        break;
    case Op::flush:
        // Pending writes have no effect until their own completion.
        stable_ = visible_;
        break;
    }
    return result;
}

void SimDevice::persist(size_t block, size_t bytes) {
    if (bytes > bytes_)
        throw std::out_of_range("invalid prefix");
    visible_.at(block).copy(stable_.at(block).data(), bytes);
}

void SimDevice::power_loss() {
    queue_.clear();
    visible_ = stable_;
}
} // namespace tower
