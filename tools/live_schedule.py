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

    def coverage(self, ttl_ms):
        """Count distinct mutations and surviving expiries, without enumerating the keys."""
        if not 0 <= ttl_ms <= 60000:
            raise ValueError("invalid expiry")
        distinct = sum(min(n, self.width) for n in self.counts)
        total = sum(self.counts)
        expired = 0
        if ttl_ms:
            for lane, writes in enumerate(self.counts):
                # Write placement repeats every 20 rounds and TTL every 16,
                # so the joint pattern repeats after 80 rounds (12 writes).
                pattern = [(r + start) % 16 == 0 for start in range(0, 80, 20)
                           for r in self.rounds[lane]]

                def timed(end):
                    cycles, tail = divmod(end, len(pattern))
                    return cycles * sum(pattern) + sum(pattern[:tail])

                # Only the last visit to each position can still expire.
                expired += timed(writes) - timed(max(0, writes - self.width))
        keys = self.width * 20
        return dict(keys=keys, gets=total // 3 * 17, sets=total, changed=distinct,
                    untouched=keys - distinct, repeated_sets=total - distinct,
                    expired=expired, persistent=keys - expired)


if __name__ == "__main__":
    import argparse
    import json
    cli = argparse.ArgumentParser(description="Predict coverage before running live_churn.py. No server access.")
    cli.add_argument("--keys", type=int, required=True)
    cli.add_argument("--rate", type=int, required=True)
    cli.add_argument("--seconds", type=int, required=True)
    cli.add_argument("--ttl-ms", type=int, required=True)
    args = cli.parse_args()
    if not (20 <= args.rate <= 10000000 and args.rate % 20 == 0 and 1 <= args.seconds <= 604800):
        cli.error("rate must be a multiple of 20 up to 10000000 and duration must be 1..604800 seconds")
    try:
        print(json.dumps(Versions(args.keys, args.rate * args.seconds).coverage(args.ttl_ms), sort_keys=True))
    except ValueError as e:
        cli.error(str(e))
