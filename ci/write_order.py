# SPDX-License-Identifier: BUSL-1.1
"""Check every address, barrier and callback from the isolated SPDK write-order probe."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import struct

from durable_report import check
from pcie_commands import concurrent

HEADER = struct.Struct("<10Q")
COMMAND = struct.Struct("<5Q")
FLUSH = (1 << 64) - 1
STAGES = ("first", "flush1", "second", "flush2")
PERIOD = 1_000_000
BUDGET = 250_000
ORIGINAL = 47_185_920  # lower edge of the first SSD run's p99 histogram bin
PAIRS = 30000
ORDER = [(8192, 2, 1), (2, 8192, 1), (8192, 8192, 1), (2, 2, 1),
         (8192, 512, 1), (8192, 8, 1), (8192, 2, 4096), (8192, 64, 1)]
TRIALS = ORDER + ORDER[::-1]


def distribution(values):
    values.sort()
    size = len(values)
    return dict(n=size, p50=values[(size-1)//2], p99=values[size-size//100-1],
                p999=values[size-size//1000-1], maximum=values[-1],
                late=sum(v >= BUDGET for v in values), ms=sum(v >= PERIOD for v in values))


def analyze(raw, trial, pairs=PAIRS, *, ordered_service=None):
    check(1 <= trial <= 16 and pairs in (1000, PAIRS), "invalid probe")
    check(len(raw) == HEADER.size + 16 * pairs * COMMAND.size, "incomplete probe")
    first, second, stride = TRIALS[trial-1]
    reverse = trial > 8
    start = HEADER.unpack_from(raw)[3]
    check(start > 0 and HEADER.unpack_from(raw) ==
          (1, trial, pairs, start, PERIOD, 4, first, second, stride, reverse), "wrong probe header")
    stream = COMMAND.iter_unpack(memoryview(raw)[HEADER.size:])
    commands = {key: [] for key in STAGES}
    late = {key: [0] * (pairs // 1000) for key in STAGES}
    tight = dict.fromkeys(STAGES, 0)
    initial = dict.fromkeys(STAGES, 0)
    intervals = [dict(intervals=[]) for _ in range(4)]
    schedule, elapsed, separation = [], [], []
    service, waiting, capped = [], [], []
    extreme = dominated = cap_extreme = 0
    end = start
    for owner in range(4):
        previous = replay_end = start
        for seq in range(pairs):
            due = start + seq * PERIOD + owner * PERIOD // 4
            available = max(due, previous)
            saved = 0
            blocks = (16384 * reverse + seq % first, FLUSH,
                      16384 * (not reverse) + seq % second * stride, FLUSH)
            for key, block in zip(STAGES, blocks, strict=True):
                address, a, b, gap, polls = next(stream)
                check(address == block, "wrong address or flush")
                check(max(due, previous) <= a < b and polls > 0 and
                      0 < gap <= b-a <= (polls+1)*gap, "invalid schedule or completion checks")
                if key == "first":
                    schedule.append(a-due)
                elif key == "second":
                    separation.append(a-previous)
                commands[key].append(b-a)
                if b-a >= BUDGET:
                    late[key][seq // 1000] += 1
                    tight[key] += gap < 50000
                    if address != FLUSH:
                        saved += b-a-BUDGET
                        intervals[owner]["intervals"].append([a-start, b-start])
                        initial[key] += seq < (first if key == "first" else second)
                previous = b
            # Reconstruct a single FIFO per owner. The observed service time
            # includes overhead before submission and between commands. In a
            # second timeline, shorten only writes above 250 us. A saved
            # interval cannot advance any later pair ahead of its due time.
            work = previous - available
            replay_end = max(due, replay_end) + work - saved
            check(due < replay_end <= previous, "invalid capped replay")
            elapsed.append(previous-due)
            waiting.append(available-due)
            service.append(work)
            capped.append(replay_end-due)
            if previous-due >= ORIGINAL:
                extreme += 1
                dominated += 5*(available-due) >= 4*(previous-due)
            cap_extreme += replay_end-due >= ORIGINAL
        end = max(end, previous)
    if ordered_service is not None:
        # Capture owner-local order before distribution sorts the samples.
        ordered_service.extend(service[i:i+pairs] for i in range(0, len(service), pairs))
    stages = {k: dict(distribution(v), seconds=late[k], tight=tight[k], initial=initial[k])
              for k, v in commands.items()}
    return dict(trial=trial, first=first, second=second, stride=stride, reverse=reverse,
                start=start, end=end, pairs=pairs, sha256=sha256(raw).hexdigest(),
                stages=stages, delay=distribution(schedule), pair=distribution(elapsed),
                waiting=distribution(waiting), service=distribution(service), capped=distribution(capped),
                extreme=extreme, dominated=dominated, cap_extreme=cap_extreme,
                after_flush=distribution(separation), overlaps=concurrent(intervals))


def collect(root):
    for trial in range(1, 17):
        stem = root / f"probe-{trial:02}"
        expected = f"verified {trial} {PAIRS} 131072"
        for suffix in (".done", ".verified"):
            lines = stem.with_suffix(suffix).read_text().splitlines()
            check([s for s in lines if s.startswith("verified ")] == [expected],
                  "missing or conflicting readback verification")
        row = analyze(stem.with_suffix(".bin").read_bytes(), trial)
        row["verified_pages"] = 131072
        yield row


def verify_distribution(d):
    n = 4 * PAIRS
    check(d["n"] == n and 0 <= d["ms"] <= d["late"] <= n and
          0 <= d["p50"] <= d["p99"] <= d["p999"] <= d["maximum"], "bad distribution")
    for threshold, count in ((BUDGET, d["late"]), (PERIOD, d["ms"])):
        for name, tail in (("p50", n//2), ("p99", n//100), ("p999", n//1000), ("maximum", 0)):
            check((d[name] >= threshold) == (count > tail), "quantile inconsistent with count")


def verify(rows):
    check(len(rows) == 16, "both passes required")
    previous, digests = 0, set()
    for trial, r in enumerate(rows, 1):
        digest = r["sha256"]
        check(len(digest) == 64 and len(bytes.fromhex(digest)) == 32 and digest not in digests,
              "invalid or repeated trace")
        digests.add(digest)
        check(r["trial"] == trial and (r["first"], r["second"], r["stride"]) == TRIALS[trial-1]
              and r["reverse"] is (trial > 8) and r["verified_pages"] == 131072
              and r["pairs"] == PAIRS and previous < r["start"]
              and r["end"] >= r["start"] + PERIOD * PAIRS - PERIOD//4, "wrong probe order or size")
        previous = r["end"]
        for key in ("delay", "pair", "after_flush", "waiting", "service", "capped"):
            verify_distribution(r[key])
        last_due = r["start"] + PERIOD * PAIRS - PERIOD//4
        check(r["end"] <= last_due + r["pair"]["maximum"] and
              r["pair"]["maximum"] <= r["end"] - r["start"], "inconsistent drain time")
        check(0 <= r["dominated"] <= r["extreme"] <= r["pair"]["ms"]
              and 0 <= r["cap_extreme"] <= min(r["extreme"], r["capped"]["ms"]),
              "invalid long backlog counts")
        for key, count in (("pair", r["extreme"]), ("capped", r["cap_extreme"])):
            check((r[key]["maximum"] >= ORIGINAL) == (count > 0) and
                  (r[key]["p99"] >= ORIGINAL) == (count > 4*PAIRS//100), "backlog rank")
        for key in ("delay", "after_flush", "waiting", "service", "capped"):
            check(all(r[key][k] <= r["pair"][k] for k in ("late", "ms", "p50", "p99", "p999", "maximum")),
                  "interval outside pair")
        check(all(r["waiting"][k] <= r["delay"][k] for k in ("late", "ms", "p50", "p99", "p999", "maximum")),
              "backlog exceeds issue delay")
        check(set(r["stages"]) == set(STAGES), "missing command type")
        for key, d in r["stages"].items():
            verify_distribution(d)
            check(len(d["seconds"]) == PAIRS//1000 and sum(d["seconds"]) == d["late"]
                  and all(0 <= v <= 4000 for v in d["seconds"])
                  and 0 <= d["initial"] <= min(d["late"], 4*r.get(key, 0))
                  and 0 <= d["tight"] <= d["late"] <= r["pair"]["late"]
                  and all(d[k] <= r["service"][k] for k in ("late", "ms", "p50", "p99", "p999", "maximum")),
                  "invalid phase accounting")
        o = r["overlaps"]
        late = sum(r["stages"][key]["late"] for key in ("first", "second"))
        check(0 <= o["aligned"] <= o["four"] and 0 <= o["single"] <= o["groups"]-o["four"]
              and 2*o["groups"] - o["single"] + 2*o["four"] <= late
              and bool(o["groups"]) == bool(late)
              and (o["groups"] != o["single"] or o["single"] == late)
              and 0 <= o["start_ns"] <= r["pair"]["maximum"]
              and 0 <= o["end_ns"] <= r["pair"]["maximum"]
              and (o["four"] or o["start_ns"] == o["end_ns"] == 0), "invalid overlap accounting")


def report(rows):
    print("| Trial | Pages W1/W2 | W1 ≥250 µs | W2 ≥250 µs | W1 p99 µs | W2 p99 µs | "
          "F1 ≥250 µs | F2 ≥250 µs | Pair p99 µs | Aligned / four |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        a, b, x, y = (r["stages"][key] for key in ("first", "second", "flush1", "flush2"))
        o = r["overlaps"]
        spacing = " spaced" if r["stride"] > 1 else ""
        print(f'| {r["trial"]} | {r["first"]}/{r["second"]}{spacing} | {a["late"]} | {b["late"]} | '
              f'{a["p99"]/1000:.1f} | {b["p99"]/1000:.1f} | {x["late"]} | {y["late"]} | '
              f'{r["pair"]["p99"]/1000:.1f} | {o["aligned"]}/{o["four"]} |')

    print()
    print("| Trial | Service max ms | Prior pair p99 ms | Pair p99 ms | ≥47.186 ms | "
          "≥80% prior | Capped p99 ms | Capped ≥47.186 ms |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        print(f'| {r["trial"]} | {r["service"]["maximum"]/1e6:.3f} | {r["waiting"]["p99"]/1e6:.3f} | '
              f'{r["pair"]["p99"]/1e6:.3f} | {r["extreme"]} | {r["dominated"]} | '
              f'{r["capped"]["p99"]/1e6:.3f} | {r["cap_extreme"]} |')


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path)
    source.add_argument("--results", type=Path)
    args = parser.parse_args()
    items = list(collect(args.collect)) if args.collect else [
        json.loads(line) for line in args.results.read_text().splitlines()]
    verify(items)
    if args.collect:
        for item in items:
            print(json.dumps(item, separators=(",", ":"), sort_keys=True))
    else:
        report(items)
