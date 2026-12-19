# SPDX-License-Identifier: BUSL-1.1
"""Reconcile each phase probe and separate time, serial progress and physical address."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import struct

from durable_report import check
import write_onsets as onset
import write_order as probe

HEADER = struct.Struct("<12Q")


def layout(trial):
    check(1 <= trial <= 16, "phase trial")
    arm = min(trial-1, 16-trial)
    return dict(trial=trial, reverse=trial > 8, interval=1_250_000 if arm >= 4 else 1_000_000,
                width=512 if arm % 4 == 3 else 2, offset=96 if arm % 4 == 1 else 0,
                stagger=64 if arm % 4 == 2 else 0)


def phase(row, owner, seq):
    return (seq+row["offset"]+row["stagger"]*owner) % 8192


def near(value, period=256, tolerance=4):
    return min(value % period, -value % period) <= tolerance


def alignment(row, group):
    first, _, _, _, pages = group
    # Deliberately keep this at the original 256 ms even when changing
    # rate. Eight hundred pairs/s advance 256 pages every 320 ms.
    clock = near(first[0], 256_000_000, 4_000_000)
    sequence = all(near(p) for p in pages)
    address = [near(phase(row, o, p)) for o, p in enumerate(pages)]
    return [clock, sequence, all(address), any(address)]


def collect(raw, trial, pairs):
    r = layout(trial)
    check(pairs in (4096, probe.PAIRS) and len(raw) == HEADER.size + pairs*16*probe.COMMAND.size,
          "incomplete phase probe")
    header = HEADER.unpack_from(raw)
    start, interval = header[3], r["interval"]
    check(start > 0 and header == (2, trial, pairs, start, interval, 4, 8192, r["width"], 1,
                                   r["reverse"], r["offset"], r["stagger"]), "phase header")
    stream = probe.COMMAND.iter_unpack(memoryview(raw)[HEADER.size:])
    completions = [[] for _ in range(4)]
    late, elapsed, chains = [], [], []
    end = start
    costs = [[] for _ in range(4)]
    gaps = [0]*4
    for o in range(4):
        last = start
        longest = None
        for seq in range(pairs):
            due = start+interval*seq+interval*o//4
            if last <= due:
                # The chain producing this delay cannot include any earlier
                # pair. Restart at the last arrival that found an idle owner.
                initial, costs_ns, delays = seq, [0]*4, [0]*4
                largest_gap = 0
            blocks = (16384*r["reverse"]+phase(r, o, seq), probe.FLUSH,
                      16384*(not r["reverse"])+seq % r["width"], probe.FLUSH)
            for k, expected in enumerate(blocks):
                block, a, b, gap, polls = next(stream)
                check(block == expected and max(last, due) <= a < b and polls > 0 and
                      0 < gap <= b-a <= (polls+1)*gap, "phase command mismatch")
                costs[k].append(b-a)
                costs_ns[k] += b-a
                largest_gap = max(largest_gap, gap)
                if gap >= 50_000:
                    delays[k] += gap
                if k == 0:
                    completions[o].append(b-start)
                if b-a >= probe.BUDGET:
                    gaps[k] += gap >= 50_000
                    if k % 2 == 0:
                        late.append([a-start, b-start, o, seq, k])
                last = b
            elapsed.append(last-due)
            if longest is None or last-due > longest["peak"]:
                longest = dict(initial=initial, final=seq, peak=last-due, costs=costs_ns.copy(),
                               gaps=delays.copy(), maximum_gap=largest_gap)
        chains.append(longest)
        end = max(end, last)
    late.sort()
    return dict(**r, pairs=pairs, start=start, end=end, sha256=sha256(raw).hexdigest(),
                stages=list(map(probe.distribution, costs)), gaps=gaps, pair=probe.distribution(elapsed),
                chains=chains, groups=list(onset.bursts(late, completions, 20, interval)))


def read(root, trial, pairs):
    stem = root/f"phase-{trial:02}"
    for ext in (".done", ".verified"):
        lines = stem.with_suffix(ext).read_text().splitlines()
        check([s for s in lines if s.startswith("verified ")] == [f"verified {trial} {pairs} 131072"],
              "missing phase readback")
    return collect(stem.with_suffix(".bin").read_bytes(), trial, pairs)


def verify(rows, pairs):
    check(len(rows) == 16 and pairs in (4096, probe.PAIRS), "missing phase runs")
    previous, digests = 0, set()
    for trial, r in enumerate(rows, 1):
        p = layout(trial)
        check(all(r[k] == v for k, v in p.items()) and r["pairs"] == pairs, "different phase pattern")
        digest = r["sha256"]
        check(digest not in digests and len(bytes.fromhex(digest)) == 32, "phase digest")
        digests.add(digest)
        period = p["interval"]
        drain = r["end"]-r["start"]
        check(previous < r["start"] and 0 < drain-(pairs*period-period//4) <= r["pair"]["maximum"],
              "invalid phase time")
        previous = r["end"]
        check(len(r["stages"]) == len(r["gaps"]) == 4, "incomplete stages")
        for d in [r["pair"], *r["stages"]]:
            n = 4*pairs
            check(d["n"] == n and 0 <= d["ms"] <= d["late"] <= n and
                  0 < d["p50"] <= d["p99"] <= d["p999"] <= d["maximum"] <= drain,
                  "bad phase distribution")
            for threshold, count in ((probe.BUDGET, d["late"]), (probe.PERIOD, d["ms"])):
                for name, pos in (("p50", (n-1)//2), ("p99", n-n//100-1),
                                  ("p999", n-n//1000-1), ("maximum", n-1)):
                    check((d[name] >= threshold) == (count >= n-pos), "phase percentile")
        for d, g in zip(r["stages"], r["gaps"]):
            check(0 <= g <= d["late"] and all(v <= r["pair"][k] for k, v in d.items()),
                  "inconsistent phase stage")
        check(len(r["chains"]) == 4 and max(c["peak"] for c in r["chains"]) == r["pair"]["maximum"],
              "missing phase chain")
        for o, chain in enumerate(r["chains"]):
            i, j = chain["initial"], chain["final"]
            total = chain["peak"]+(j-i)*period
            costs, gaps = chain["costs"], chain["gaps"]
            check(0 <= i <= j < pairs and chain["peak"] > 0 and
                  len(costs) == len(gaps) == 4 and sum(costs) <= total and
                  total+(4*i+o)*period//4 <= drain and
                  all(0 <= g <= c <= d["maximum"]*(j-i+1)
                      for c, g, d in zip(costs, gaps, r["stages"])) and
                  0 < chain["maximum_gap"] <= max(d["maximum"] for d in r["stages"]) and
                  (max(gaps) >= chain["maximum_gap"] if chain["maximum_gap"] >= 50000 else not any(gaps)),
                  "invalid phase chain")
        n = 0
        prev = -20_000_001
        prior = [0]*4
        for first, peak, end, counts, pages in r["groups"]:
            check(first[0] > prev+20_000_000 and end <= drain and len(counts) == len(pages) == 4 and
                  min(counts) > 0 and sum(counts) >= 16, "invalid phase group")
            for a, b, o, seq, k in (first, peak):
                check(0 <= o < 4 and 0 <= seq < pairs and k in (0, 2) and
                      first[0] <= a < b <= end and (4*seq+o)*period//4 <= a and
                      probe.BUDGET <= b-a <= r["stages"][k]["maximum"], "invalid phase peak")
            check(onset.delay(first, period) <= onset.delay(peak, period) <= r["pair"]["maximum"] and
                  pages[first[2]] == first[3]+(first[4] == 2), "invalid phase progress")
            for o, page in enumerate(pages):
                check(prior[o] <= page <= pairs and (not page or (4*(page-1)+o)*period//4 < first[0]),
                      "inconsistent phase address")
            prior, prev, n = pages, end, n+sum(counts)
        check(n <= sum(d["late"] for d in r["stages"][::2]), "excess phase writes")


def report(rows):
    for r in rows:
        onset_counts = [sum(alignment(r, g)[i] for g in r["groups"]) for i in range(4)]
        print(r["trial"], 10**9//r["interval"], r["width"], r["offset"], r["stagger"],
              r["pair"]["p99"], *(d["late"] for d in r["stages"][::2]),
              sum(r["gaps"][::2]), len(r["groups"]), *onset_counts)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path)
    source.add_argument("--results", type=Path)
    cli.add_argument("--tcp", action="store_true", help="short 4096-pair fixture")
    args = cli.parse_args()
    pairs = 4096 if args.tcp else probe.PAIRS
    rows = ([read(args.collect, trial, pairs) for trial in range(1, 17)] if args.collect else
            [json.loads(line) for line in args.results.read_text().splitlines()])
    verify(rows, pairs)
    if args.collect:
        for r in rows:
            print(json.dumps(r, separators=(",", ":")))
    else:
        report(rows)
