# SPDX-License-Identifier: BUSL-1.1
"""Reconstruct the last accepted write to a live_capacity ID without a per-key ledger."""
import math


def rotations(lane):
    return sorted((slot - lane) % 20 for slot in (0, 7, 14))


def writes(lane, rounds):
    return 3 * (rounds // 20) + sum(r < rounds % 20 for r in rotations(lane))


class Versions:
    def __init__(self, count, commands):
        if not (20 <= count <= 100_000_000_000 and count % 20 == commands % 20 == 0 and commands > 0):
            raise ValueError("invalid live schedule")
        self.width = count // 20
        stride = 1_000_003
        while math.gcd(stride, self.width) != 1:
            stride += 1
        self.inverse = pow(stride, -1, self.width)
        self.rounds = [rotations(i) for i in range(20)]
        self.counts = [writes(i, commands // 20) for i in range(20)]

    def version(self, offset):
        position, lane = divmod(offset, 20)
        if not 0 <= position < self.width:
            raise ValueError("key outside live schedule")
        # Undo the C++ permutation, then count visits in this lane.
        ordinal = ((position - 31337 * lane) * self.inverse) % self.width
        total = self.counts[lane]
        if ordinal >= total:
            return 0
        last = ordinal + (total - 1 - ordinal) // self.width * self.width
        cycle, rotation = divmod(last, 3)
        return (20 * cycle + self.rounds[lane][rotation]) * 20 + lane + 1
