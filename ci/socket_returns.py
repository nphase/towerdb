# SPDX-License-Identifier: BUSL-1.1
"""Infer returns to a delayed connection from a non-pipelined cyclic client."""
import argparse
from bisect import bisect_left
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path

from durable_report import check
import pcie_progress as progress
import pcie_staging as p
import exchange_bounds as eb
from wire_hosts import same_pair

ROOT = eb.DIRECTORY
REMOTE = eb.SOURCES[:4]
LANES = 20
STRIDE = 2*LANES


def timeline(starts, ends):
    # Sort timestamps within a thread. Low bit distinguishes a verified
    # reply from dispatch. The order of ties will never be used as evidence.
    traces = [[], []]
    for j, (a, b) in enumerate(zip(starts, ends, strict=True)):
        tag = 2*(j % LANES)
        traces[j%2].extend((a*STRIDE+tag, b*STRIDE+tag+1))
    for t in traces:
        t.sort()
    return traces


def inside(trace, lo, hi):
    return [v-lo*STRIDE for v in trace[bisect_left(trace, (lo+1)*STRIDE):bisect_left(trace, hi*STRIDE)]]


def visits(slot, length, events):
    """Minimum intervening visits and maximum possible gap between checks in ns."""
    check(length > 0, "empty visit interval")
    target = slot % LANES
    rank = left = gap = previous = count = 0
    for v in events:
        t, tag = divmod(v, STRIDE)
        lane = tag//2
        check(0 < t < length and t >= previous and lane != target and lane%2 == target%2,
              "invalid neighboring event")
        if t == previous:
            continue  # Keep just one actual event per distinct timestamp.
        r = (lane-target) % LANES
        if r <= rank:
            # One full visit somewhere in [previous, t]. Two consecutive
            # windows may share a boundary, but never a visit.
            gap = max(gap, t-left)
            left = previous
            count += 1
        previous, rank = t, r
    return count, max(gap, length-left)


def recordings():
    bounds = iter(map(json.loads, (ROOT/"exchange-bounds.jsonl").read_text().splitlines()))
    for i, source in enumerate(REMOTE):
        for item in eb.recordings([source]):
            result = next(bounds)
            eb.verify(result, item)
            same_pair([item["row"]], required=True)
            selected = [x for x in result["bounds"]["5"]["outside"] if x[7] is not None]
            yield i, item, selected


def capture(folder, item, selected):
    (starts, ends, *_), _, _, _ = eb.load(folder, item)
    traces = timeline(starts, ends)
    peaks = []
    windows = item["row"]["windows"]
    for sec, w in enumerate(windows):
        reads = (i for i in range(sec*p.RATE,(sec+1)*p.RATE) if not p.is_set(i))
        peak = max(reads, key=lambda i: ends[i]-starts[i])
        check(ends[peak]-starts[peak] == w["max_rtt_ns"], "wrong longest RTT")
        peaks.append(peak)
    marks = []
    for slot, a, rtt, _, before, after, _, _, _ in selected:
        check(starts[slot] == a and ends[slot] == a+rtt, "wrong target")
        lo, hi = (a, a+before) if before > after else (a+rtt-after, a+rtt)
        marks.append([slot, inside(traces[slot%2], lo, hi)])
    return dict(case=item["row"]["case"], client=item["trace"]["client_sha256"], peaks=peaks, marks=marks)


def blocked_visits(target, start, low, high, events, times, edges):
    """From a following GET's due time (or later) through the earlier SET's stage."""
    last = progress.last_before(target, times, edges)
    # A peer's send need only precede its own stage. Its reply could
    # arrive much later. Count dispatch and verification separately.
    counts = Counter()
    for i, (send, reply, finish) in events.items():
        if i%2 != target%2 or i%LANES == target%LANES:
            continue
        predecessor = i < last[i%LANES] or finish < low[target]
        if reply > start and predecessor:
            counts[i%LANES] += 1
        if send > start and (predecessor or i <= last[i%LANES] or
                             (p.is_set(i) and high[i] < low[target])):
            counts[i%LANES] += 1
    # Between successive marks on one peer a complete target visit is
    # required. Use the best single peer to avoid double counting.
    return max(counts.values(), default=1)-1


def original():
    row = json.loads(p.SOURCE.read_text())
    times, sequences = p.validate(row, json.loads((ROOT/"gce-pcie-staging.json").read_text()))
    slots = sorted(s for seq in sequences for s in seq)
    floor, ceilings = progress.windows(row)
    base = p.earliest(slots, times, 5)
    targets = sorted(i for i in times if base[i]-i*p.NS >= floor)
    for mode, owners, rate in (("Order", [], None), ("5%", [], 5), ("5% and append", sequences, 5)):
        edges = p.precedence(slots, owners)
        low, high = progress.stage_bounds(slots, times, edges, rate, ceilings)
        events = progress.exchanges(p.BEGIN, p.END, low, high, ceilings)
        for t in targets:
            due = (t+LANES)*p.NS
            check(not p.is_set(t+LANES), "GET expected")
            n = [blocked_visits(t, due+delta, low, high, events, times, edges)
                 for delta in (0, 20_000_000, 40_000_000, floor)]
            yield mode, t, max(0, low[t]-due), *n


def controls():
    return [r for r in map(json.loads,(ROOT/"docker-arrival-clocks.jsonl").read_text().splitlines())
            if "arrival" in r]


def replay(folder, row):
    from endpoint_trial import OUTBOUND
    from step_report import threads
    path = folder/row["case"]
    raw = (path/"outbound").read_bytes()
    log = (path/"client").read_bytes()
    check(sha256(raw).hexdigest() == row["arrival"]["outbound"] and sha256(log).hexdigest() == row["log"],
          "wrong replay logs")
    origin = row["schedule_ns"]
    commands, _ = threads(log, origin)
    traces = timeline((x[1] for x in commands), (x[2] for x in commands))
    result = dict(case=row["case"], client=row["log"], outbound=row["arrival"]["outbound"],
                  commands=0, forced=0, actual=0, any_visit=0, short=0, observed_short=0)
    for j, (cmd, c) in enumerate(zip(commands, OUTBOUND.iter_unpack(raw), strict=True)):
        _, a, b, stop, gap = cmd
        check(c[0] == j+1 and c[1] == origin+a and c[4] == gap and a <= stop-gap < stop <= b
              and c[8] > 0 and c[15] > 0, "wrong call trace")
        # Dispatch uses the first write call. Verification uses the final read.
        n, limit = visits(j, b-a, inside(traces[j%2], a, b))
        calls = c[8]+c[15]-2
        check(n <= calls and gap <= limit, "contradicted by recorded TLS calls or longest gap")
        result["commands"] += 1
        result["forced"] += n
        result["actual"] += calls
        result["any_visit"] += n > 0
        result["short"] += gap <= limit < eb.TARGET <= b-a
        result["observed_short"] += gap < eb.TARGET <= b-a
    return result


def remote(rows):
    counts = {}
    for r, (_, item, selected) in zip(rows, recordings(), strict=True):
        row = item["row"]
        windows = row["windows"]
        check(r["case"] == row["case"] and r["client"] == item["trace"]["client_sha256"]
              and len(r["peaks"]) == len(windows) == 60 and len(r["marks"]) == len(selected),
              "wrong trace or missing marks")
        for sec, (peak, w) in enumerate(zip(r["peaks"], windows, strict=True)):
            check(peak//p.RATE == sec and not p.is_set(peak) and w["second"] == sec+1
                  and 0 < w["max_rtt_gap_ns"] <= w["max_rtt_ns"]
                  and int(w["max_rtt_gap_ns"] >= eb.TARGET) <= w["slow_gap"] <= w["slow_rtt"],
                  "bad peak or gap counter")
        for (j, events), x in zip(r["marks"], selected, strict=True):
            slot, _, rtt, _, before, after, _, issued, admitted = x
            length = max(before, after)
            check(slot == j and length*2 > rtt >= 1_000_000 and
                  sum(v%2 == 0 for v in events) == issued, "different interval or dispatch count")
            n, _ = visits(slot, length, events)
            w = windows[j//p.RATE]
            peak = r["peaks"][j//p.RATE]
            write = p.is_set(j)
            if not write:
                check(rtt < w["max_rtt_ns"] or rtt == w["max_rtt_ns"] and j >= peak,
                      "inconsistent GET peak")
                if j == peak:
                    check(rtt == w["max_rtt_ns"], "wrong longest GET")
            # In a window with no long GET check gaps, every selected GET
            # has a short gap. Otherwise only the peak has a known maximum.
            short = not write and (not w["slow_gap"] or j == peak and w["max_rtt_gap_ns"] < eb.TARGET)
            # The guaranteed interval exceeds two budgets. A shorter maximum
            # implies two interior check marks and a complete visit between.
            proven = short or n > 0
            key = row["info"]["cache_mib"], "SET" if write else "GET", "Before" if before > after else "After"
            c = counts.setdefault(key, Counter())
            c.update(total=1, cyclic=n > 0, repeated=n >= 2, short=short, either=proven,
                     both=proven and admitted > 0)
    return counts


def local(rows):
    total = Counter()
    for r, row in zip(rows, controls(), strict=True):
        check((r["case"], r["client"], r["outbound"]) ==
              (row["case"], row["log"], row["arrival"]["outbound"])
              and r["commands"] == row["LOAD"]["completed"] == 192000
              and 0 <= r["short"] <= r["observed_short"] <= r["commands"]
              and r["short"] <= r["any_visit"] <= min(r["commands"], r["forced"])
              and r["forced"] <= r["actual"], "wrong replay result")
        total.update({k:v for k,v in r.items() if type(v) is int})
    check(total["commands"] == 1536000, "missing controls")
    return total


def report():
    print("| Evidence | GET slot | Wait ms | From due | After 20 ms | After 40 ms | After 47.186 ms |")
    print("|---|---:|---:|---:|---:|---:|---:|")
    for mode, t, length, *columns in original():
        print(f"| {mode} | {t+LANES:,} | {length/1e6:.3f} | " + " | ".join(map(str, columns)) + " |")
    print()
    def read(name):
        return map(json.loads, (ROOT/(name+"-socket-returns.jsonl")).read_text().splitlines())
    print("| Cache MiB | Op | Side | Count | By order | Repeated | Short RTT gaps | Either | Both endpoints |")
    print("|---:|---|---|---:|---:|---:|---:|---:|---:|")
    counts = remote(read("gce"))
    for (cache, op, side), c in sorted(counts.items(), key=lambda pair: (*pair[0][:2], pair[0][2] == "After")):
        values = [c[k] for k in ("total","cyclic","repeated","short","either","both")]
        print(f"| {cache} | {op} | {side} | " + " | ".join(map(str, values)) + " |")
    print()
    t = local(read("docker"))
    print(f'Across {t["commands"]:,} requests, the client made {t["actual"]:,} calls between its first '
          f'write and last read. The order test proved {t["forced"]:,} of those calls on '
          f'{t["any_visit"]:,} requests. Of {t["observed_short"]:,} round trips taking at least 250 µs '
          f'with all check gaps below 250 µs, the gap bound identified {t["short"]:,}.')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group()
    source.add_argument("--collect", type=Path, nargs=4, metavar="ROOT")
    source.add_argument("--replay", type=Path)
    args = cli.parse_args()
    if args.collect or args.replay:
        rows = (capture(args.collect[i], item, chosen) for i, item, chosen in recordings()) if args.collect else (
            replay(args.replay, row) for row in controls())
        for row in rows:
            print(json.dumps(row, separators=(",",":")), flush=True)
    else:
        report()
