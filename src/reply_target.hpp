// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <string>
#include <utility>

namespace tower {
struct RequestTrace;

// Each target stays at a stable address while the reactor can write to it.
// A disconnect detaches a local target. A forwarded job owns its target
// until completion. Neither action releases in-flight DMA storage.
struct ReplyTarget {
    std::string output;
    bool awaiting_reply = false;
    RequestTrace* request = nullptr;
    void append(std::string reply) {
        if (output.empty())
            output = std::move(reply);
        else
            output += reply;
    }
};
} // namespace tower
