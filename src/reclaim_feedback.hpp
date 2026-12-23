// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <algorithm>
#include <cstddef>

namespace tower {
// Adjust the growth wait after a published automatic slice. Count in
// half pages so a one-page retirement always earns a positive wait.
// No history is allocated per record, and no state survives a pass.
struct ReclaimFeedback {
    size_t outstanding = 0;
    size_t extended = 0, shortened = 0;

    size_t weight(size_t retired, size_t written, size_t remaining, size_t free, size_t room) {
        const auto normal = 2 * retired;
        // A slice that copied every page bought no space. Double its
        // growth target only while at least half the initial room remains.
        // Each remaining page can repay one half-page of extra weight.
        if (retired == written && free >= (room + 1) / 2 && outstanding + normal <= remaining) {
            outstanding += normal;
            ++extended;
            return normal * 2;
        }
        const auto repayment = std::min(retired, outstanding);
        outstanding -= repayment;
        shortened += repayment != 0;
        return normal - repayment;
    }
};
} // namespace tower
