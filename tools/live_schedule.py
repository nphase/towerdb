# SPDX-License-Identifier: BUSL-1.1
"""Reconstruct the last accepted write to a live_capacity ID without a per-key ledger."""
import math

# Whole groups of 20 beneath the server's 512-client ceiling. Keep
# connections available for control traffic during a timed run.
SOCKET_COUNTS = range(20, 501, 20)
POLL_POLICIES = ("spin", "replies", "idle", "both")


def rotations(lane):
    return sorted((slot - lane) % 20 for slot in (0, 7, 14))


def writes(lane, rounds):
    return 3 * (rounds // 20) + sum(r < rounds % 20 for r in rotations(lane))


class Versions:
    def __init__(self, count, commands, *, first=0, owner_lanes=0):
        if not (20 <= count <= 100_000_000_000 and count % 20 == commands % 20 == 0 and commands > 0):
            raise ValueError("invalid live schedule")
        self.width = count // 20
        stride = 1_000_003
        while math.gcd(stride, self.width) != 1:
            stride += 1
        self.stride = stride
        self.inverse = pow(stride, -1, self.width)
        self.rounds = [rotations(i) for i in range(20)]
        self.counts = [writes(i, commands // 20) for i in range(20)]

        self.first = first
        self.owner_lanes = owner_lanes
        if owner_lanes:
            from cycle_ledger import shard
            self.shard = shard

    @classmethod
    def from_header(cls, plan, commands):
        if plan.get("live_format") == 5:
            return cls(plan["keys"], commands, first=plan["live_first"], owner_lanes=plan["preload_owners"])
        return cls(plan["keys"], commands)

    def group(self, lane, ordinal, groups):
        if not self.owner_lanes:
            return ordinal % groups
        if groups < self.owner_lanes or groups % self.owner_lanes:
            raise ValueError("unequal connection groups per owner")
        key = self.first + (self.stride * ordinal + 31337 * lane) % self.width * 20 + lane
        owner = self.shard(key.to_bytes(8, "little"), self.owner_lanes)
        return (ordinal % (groups // self.owner_lanes)) * self.owner_lanes + owner

    def split_counts(self, prefix):
        """Count SETs on each connection through drain and through its own cutoff."""
        sockets = len(prefix)
        if not self.owner_lanes:
            return [(self.socket_sets(i, sockets, self.counts[i % 20]), self.socket_sets(i, sockets, n))
                    for i, n in enumerate(prefix)]
        totals = [0] * sockets
        within = self._routed_counts(prefix, totals)
        return list(zip(totals, within))

    def confirmed_counts(self, prefix):
        """Count only SETs through the verified prefix of each interrupted socket."""
        if not self.owner_lanes:
            return [self.socket_sets(i, len(prefix), n) for i, n in enumerate(prefix)]
        return self._routed_counts(prefix)

    def _routed_counts(self, prefix, totals=None):
        # Each prefix is a cutoff in its original lane. After an interruption
        # no socket can confirm a position past the furthest cutoff in that
        # lane. A drained log still needs totals for the entire schedule.
        sockets = len(prefix)
        within = [0] * sockets
        for lane, planned in enumerate(self.counts):
            total = planned if totals is not None else max(prefix[lane::20])
            if total > planned:
                raise ValueError("interruption exceeds planned SETs")
            for pos in range(min(total, self.width)):
                i = lane + 20 * self.group(lane, pos, sockets // 20)
                if totals is not None:
                    totals[i] += 1 + (total - pos - 1) // self.width
                if pos < prefix[i]:
                    within[i] += 1 + (prefix[i] - pos - 1) // self.width
        return within

    def version(self, offset):
        return self.history(offset)[0]

    def socket_sets(self, socket, sockets, prefix):
        """SETs on one socket among the first prefix SETs of its original lane."""
        group, groups = socket // 20, sockets // 20
        full, tail = divmod(prefix, self.width)
        # The last group can be shorter. Start at group zero every time
        # the original permutation wraps, even for uneven partitions.
        return full * ((self.width + groups - 1 - group) // groups) + (tail + groups - 1 - group) // groups

    def scan_position(self, offset):
        """Invert the full native scan order, retaining the key's original lane."""
        position, lane = divmod(offset, 20)
        if not 0 <= position < self.width:
            raise ValueError("key outside live schedule")
        ordinal = ((position - 31337 * lane) * self.inverse) % self.width
        return 20 * ordinal + lane

    def history(self, offset, prefix=None, *, interrupted=False):
        """Final version, visits and visits by the socket's original lane cutoff.

        For an interrupted stream the final verified visit is at that cutoff.
        """
        ordinal, lane = divmod(self.scan_position(offset), 20)
        if interrupted and prefix is None:
            raise ValueError("missing interruption prefixes")
        cutoff = 0 if prefix is None else prefix[lane + 20 * self.group(lane, ordinal, len(prefix) // 20)]
        total = cutoff if interrupted else self.counts[lane]
        if ordinal >= total:
            return 0, 0, 0
        within = 0 if ordinal >= cutoff else 1 + (cutoff - 1 - ordinal) // self.width
        repeats = (total - 1 - ordinal) // self.width
        last = ordinal + repeats * self.width
        cycle, rotation = divmod(last, 3)
        return (20 * cycle + self.rounds[lane][rotation]) * 20 + lane + 1, repeats + 1, within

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


def sets_per_span(pages):
    # Two descriptor pages are outside the log. Each full-value SET
    # takes three data pages. Exclude expiry, metadata and relocation.
    if type(pages) is not int or not 32 <= pages <= (1 << 39) + 1:
        raise ValueError("invalid owner size")
    span = pages - 2
    return (span + 2) // 3


def turnover(count, rate, seconds, routes, owners, *, percent=75, pages=None):
    """Bound foreground turnover using the routing histogram and per-lane visit counts."""
    from capacity_plan import check, parse, plan
    check(20 <= rate <= 10_000_000 and rate % 20 == 0 and 1 <= seconds <= 604800, "invalid schedule")
    population = parse(routes)
    check(population["count"] == count, "routing count differs from the schedule")
    sizing = plan(population["bins"], owners, percent)
    if pages is None:
        pages = sizing["pages"]
    check(sizing["pages"] <= pages <= (1 << 39) + 1, "invalid owner size or cleaning during preload")
    schedule = Versions(count, rate * seconds)
    # Each lane walks a permutation. A partial rotation can touch each
    # key at most once in addition to that lane's complete visits.
    fewest = min(schedule.counts) // schedule.width
    most = (max(schedule.counts) + schedule.width - 1) // schedule.width
    total = sum(schedule.counts)
    # Also bound what could have gone to the other owners together.
    low = [max(fewest * n, total - most * (count - n)) for n in sizing["counts"]]
    high = [min(most * n, total - fewest * (count - n)) for n in sizing["counts"]]
    needed = sets_per_span(pages)
    minimum = owners * needed
    if total < minimum or min(high) < needed:
        status = "impossible"
    elif min(low) >= needed:
        status = "guaranteed_if_accepted"
    else:
        status = "requires_routing_replay"
    # Every block of 20 commands contains exactly three SETs.
    blocks = (minimum + 2) // 3
    return dict(first=population["first"], owners=owners, pages_per_owner=pages, ring_start_pct=percent,
                keys_per_owner=sizing["counts"], scheduled_sets_min=low, scheduled_sets_max=high,
                sets_required_per_owner=needed, aggregate_sets_floor=minimum,
                rate_floor=20 * ((blocks + seconds - 1) // seconds),
                seconds_floor=(blocks + rate // 20 - 1) // (rate // 20),
                set_page_bytes_floor=minimum * 3 * 4096, status=status)


if __name__ == "__main__":
    import argparse
    import json
    from pathlib import Path
    cli = argparse.ArgumentParser(description="Predict coverage before running live_churn.py. No server access.")
    cli.add_argument("--keys", type=int, required=True)
    cli.add_argument("--rate", type=int, required=True)
    cli.add_argument("--seconds", type=int, required=True)
    cli.add_argument("--ttl-ms", type=int, required=True)
    cli.add_argument("--routes", type=Path, help="route_counts JSON for this exact ID range")
    cli.add_argument("--owners", type=int, help="number of equal ring slices in the routing plan")
    cli.add_argument("--ring-start-pct", type=int, help="cleaning trigger for sizing, defaults to 75")
    cli.add_argument("--pages-per-owner", type=int, help="actual slice size, defaults to minimum for initial load")
    args = cli.parse_args()
    if (args.routes is None) != (args.owners is None):
        cli.error("--routes and --owners must be supplied together")
    if args.routes is None and (args.ring_start_pct is not None or args.pages_per_owner is not None):
        cli.error("ring sizing requires --routes and --owners")
    if not (20 <= args.rate <= 10000000 and args.rate % 20 == 0 and 1 <= args.seconds <= 604800):
        cli.error("rate must be a multiple of 20 up to 10000000 and duration must be 1..604800 seconds")
    try:
        report = Versions(args.keys, args.rate * args.seconds).coverage(args.ttl_ms)
        if args.routes is not None:
            report["turnover"] = turnover(args.keys, args.rate, args.seconds, args.routes.read_bytes(), args.owners,
                                          percent=75 if args.ring_start_pct is None else args.ring_start_pct,
                                          pages=args.pages_per_owner)
        print(json.dumps(report, sort_keys=True))
    except (OSError, ValueError) as e:
        cli.error(str(e))
