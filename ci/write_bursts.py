# SPDX-License-Identifier: BUSL-1.1
"""Test whether the order of the measured service times explains a long queue."""
import argparse
from collections import deque
import json
from pathlib import Path
import random

from durable_report import check
import write_order as probe

SOURCE = Path(__file__).resolve().parents[1] / "docs/results/gce-write-order.jsonl"
WIDTHS = (1, 10, 50, 100)
REPEATS = 5


def shortest(work, period=probe.PERIOD, target=probe.ORIGINAL):
    """Shortest contiguous sequence reaching target from idle, earliest end wins."""
    check(0 < period < target and work and min(work) > 0, "invalid schedule")
    # From idle, the final pair's delay is the largest suffix sum of
    # (service - period), plus one period. Keep increasing prefix sums.
    candidates = deque([(0, 0)])
    best = None
    prefix = 0
    for end, cost in enumerate(work, 1):
        prefix += cost-period
        while candidates and prefix-candidates[0][1] >= target-period:
            start, _ = candidates.popleft()
            if best is None or end-start < best[0]:
                best = end-start, start
        while candidates and candidates[-1][1] >= prefix:
            candidates.pop()
        candidates.append((end, prefix))
    return best


def replay(owners, order):
    """One outstanding pair per owner. Use one permutation for all four owners."""
    elapsed = []
    for work in owners:
        last = 0
        for i in order:
            last = max(0, last-probe.PERIOD)+work[i]
            elapsed.append(last)
    return dict(p99=sorted(elapsed)[len(elapsed)*99//100-1], maximum=max(elapsed),
                extreme=sum(t >= probe.ORIGINAL for t in elapsed))


def permutation(n, width, seed):
    check(width > 0 and n%width == 0, "incomplete block")
    blocks = list(range(0, n, width))
    random.Random(seed).shuffle(blocks)
    return [i for start in blocks for i in range(start, start+width)]


def simultaneous(w):
    """Sum intervals with a write outstanding on every owner, on one steady clock."""
    span = sum(map(sum, w["costs"]))
    check(len(w["writes"]) == 4, "incomplete owner set")
    events = []
    for owner, commands in enumerate(w["writes"]):
        previous = 0
        for a, b, gap in commands:
            check(previous <= a < b <= span and 0 < gap, "invalid clipped write")
            events.extend(((a, 1, int(gap < 50_000)), (b, -1, -int(gap < 50_000))))
            previous = b
        if owner == w["owner"]:
            expected = [amount for cost in w["costs"] for amount in cost[0:4:2]]
            check([b-a for a, b, _ in commands] == expected, "different witness writes")
    active = frequent = last = overlap = tight = 0
    for t, change, count in sorted(events):
        if active == 4:
            overlap += t-last
            if frequent == 4:
                tight += t-last
        active += change
        frequent += count
        last = t
    return span, overlap, tight


def witness(raw, owners):
    choices = [(best[0], best[1], owner) for owner, work in enumerate(owners)
               if (best := shortest(work)) is not None]
    if not choices:
        return None
    size, start, owner = min(choices)
    rows = []
    for i in range(start, start+size):
        pos = probe.HEADER.size + (owner*probe.PAIRS+i)*4*probe.COMMAND.size
        costs = []
        for j in range(4):
            _, a, b, _, _ = probe.COMMAND.unpack_from(raw, pos+j*probe.COMMAND.size)
            costs.append(b-a)
        rows.append([*costs, owners[owner][i]-sum(costs)])
    # Place the interval on the original timeline. Its first pair can
    # already have queued, so anchor it at the last callback and go back
    # by the measured service total, excluding that inherited wait.
    right = probe.COMMAND.unpack_from(raw, pos+3*probe.COMMAND.size)[2]
    left = right-sum(map(sum, rows))
    writes = [[] for _ in owners]
    for j, (block, a, b, gap, _) in enumerate(probe.COMMAND.iter_unpack(memoryview(raw)[probe.HEADER.size:])):
        if block != probe.FLUSH and a < right and left < b:
            writes[j//(4*probe.PAIRS)].append([max(a, left)-left, min(b, right)-left, gap])
    due = probe.HEADER.unpack_from(raw)[3]+start*probe.PERIOD+owner*probe.PERIOD//4
    return dict(owner=owner, start=start, inherited=left-due, costs=rows, writes=writes)


def collect(root, source):
    trial = source["trial"]
    raw = (root/f"probe-{trial:02}.bin").read_bytes()
    owners = []
    measured = probe.analyze(raw, trial, ordered_service=owners)
    check(measured == {k: v for k, v in source.items() if k != "verified_pages"}, "different write trace")
    current = replay(owners, range(probe.PAIRS))
    check(current == dict(p99=source["pair"]["p99"], maximum=source["pair"]["maximum"],
                          extreme=source["extreme"]), "replay differs from measurement")
    shuffled = {str(width): [replay(owners, permutation(probe.PAIRS, width, seed))
                             for seed in range(REPEATS)] for width in WIDTHS}
    return dict(trial=trial, sha256=source["sha256"], witness=witness(raw, owners), shuffled=shuffled)


def verify(row, source):
    check(row["trial"] == source["trial"] and row["sha256"] == source["sha256"] and
          set(row["shuffled"]) == set(map(str, WIDTHS)), "bad source or missing replay")
    for samples in row["shuffled"].values():
        check(len(samples) == REPEATS, "missing permutation")
        for r in samples:
            check(0 < r["p99"] <= r["maximum"] and 0 <= r["extreme"] <= 4*probe.PAIRS and
                  (r["p99"] >= probe.ORIGINAL) == (r["extreme"] > 4*probe.PAIRS//100) and
                  (r["maximum"] >= probe.ORIGINAL) == bool(r["extreme"]), "inconsistent replay")
    w = row["witness"]
    check((w is not None) == bool(source["extreme"]), "missing or unexpected burst")
    if w is None:
        return
    costs = w["costs"]
    check(0 <= w["owner"] < 4 and 0 <= w["start"] <= probe.PAIRS-len(costs) and
          all(len(c) == 5 and min(c[:4]) > 0 and c[-1] >= 0 and
              all(n <= source["stages"][key]["maximum"] for n, key in zip(c, probe.STAGES))
              for c in costs), "invalid pair")
    work = list(map(sum, costs))
    check(max(work) <= source["service"]["maximum"] and shortest(work) == (len(work), 0)
          and 0 <= w["inherited"] <= source["waiting"]["maximum"]
          and w["inherited"]+sum(work)-(len(work)-1)*probe.PERIOD <= source["pair"]["maximum"],
          "invalid witness")
    simultaneous(w)


def report(rows, sources):
    print("| Trial | Measured p99 ms | Shortest sequence | Service ms | Writes ms | Both flushes ms | "
          "Other ms | Last pair ms | Prior wait ms | Four writes | Four with gaps <50 µs |")
    print("|---|"+"---:|"*10)
    for row, source in zip(rows, sources, strict=True):
        verify(row, source)
        if w := row["witness"]:
            costs = w["costs"]
            a, b, c, d, e = map(sum, zip(*costs))
            total = a+b+c+d+e
            final = total-(len(costs)-1)*probe.PERIOD
            span, four, frequent = simultaneous(w)
            print(f'| {row["trial"]} | {source["pair"]["p99"]/1e6:.3f} | {len(costs)} | '
                  f'{total/1e6:.3f} | {(a+c)/1e6:.3f} | {(b+d)/1e6:.3f} | {e/1e6:.3f} | {final/1e6:.3f} | '
                  f'{w["inherited"]/1e6:.3f} | {four/span:.2%} | {frequent/span:.2%} |')
    print("\n| Trial | Measured p99 ms | "+" | ".join(f"Block of {w}" for w in WIDTHS)+" |")
    print("|---|"+"---:|"*(len(WIDTHS)+1))
    for row, source in zip(rows, sources, strict=True):
        fields = []
        for width in WIDTHS:
            p99 = [r["p99"]/1e6 for r in row["shuffled"][str(width)]]
            fields.append(f"{min(p99):.3f}–{max(p99):.3f}")
        print(f'| {row["trial"]} | {source["pair"]["p99"]/1e6:.3f} | '+" | ".join(fields)+" |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path)
    source.add_argument("--results", type=Path)
    args = cli.parse_args()
    sources = list(map(json.loads, SOURCE.read_text().splitlines()))
    probe.verify(sources)
    if args.collect:
        for item in sources:
            row = collect(args.collect, item)
            verify(row, item)
            print(json.dumps(row, separators=(",", ":")), flush=True)
    else:
        report(list(map(json.loads, args.results.read_text().splitlines())), sources)
