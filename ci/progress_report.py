# SPDX-License-Identifier: BUSL-1.1
"""Match client and queue-pair progress on a common loopback clock."""
import argparse
import json
from pathlib import Path

from dispatch_report import windows
from durable_report import check
from fill_report import check_replies, read
from watch_report import match

Q = 10_000_000
SECOND = 10**9
ORDER = [f"progress-{shape}-{layout}" for shape in ("native-1", "seastar-1", "native-4")
         for layout in ("tight-1", "room-1", "room-2", "tight-2")]
FIELDS = ("owner tick turns polls queued inflight reads writes flushes groups cleanings "
          "loop_end loop_ns io_end io_ns op checks gap poll_end poll_ns").split()
SUMS = ("turns", "polls", "reads", "writes", "flushes", "groups", "cleanings")
PEAKS = ("loop", "io", "poll")


def parse(lines, owners):
    ts = [[] for _ in range(owners)]
    for line in lines:
        if not line.startswith("PROGRESS "):
            continue
        _, *parts = line.split()
        check(len(parts) == len(FIELDS), "progress fields")
        f = {k: (v if k == "op" else int(v)) for k, v in zip(FIELDS, parts)}
        check(all(v >= 0 for k, v in f.items() if k != "op") and
              f["owner"] < owners and f["inflight"] <= 80, "invalid trace")
        for p in PEAKS:
            end, ns = f[p+"_end"], f[p+"_ns"]
            check((end == ns == 0) or (0 <= ns <= end and end // Q == f["tick"]),
                  "wrong event bucket")
        check(f["op"] in ("R", "W", "F", "-") and
              bool(f["io_end"]) == bool(f["reads"] + f["writes"] + f["flushes"]) ==
              (f["op"] != "-") and f["gap"] <= f["io_ns"] <= (f["checks"]+1)*f["gap"],
              "command or poll accounting")
        if f["op"] != "-":
            check(f[dict(R="reads", W="writes", F="flushes")[f["op"]]] > 0, "missing operation")
        prior = ts[f["owner"]]
        check(not prior or f["tick"] > prior[-1]["tick"], "bucket order")
        prior.append(f)
    check(all(0 < len(part) <= 16384 for part in ts), "missing owner")
    return [f for part in ts for f in part]


def calibration(directory):
    trials = []
    for runtime in ("native", "seastar"):
        path = directory / ("progress-cal-" + runtime)
        case = json.loads((path / "result").read_text())
        rows = parse((path / "server").read_text().splitlines(), 1)
        reads = [r for r in rows if r["op"] == "R"]
        check(sum(f["reads"] for f in rows) == len(reads) == 2, "calibration read count")
        for o, f in zip(case["observations"], reads):
            o.update(end_io=f["io_end"], elapsed=f["io_ns"], checks=f["checks"], gap=f["gap"])
        trials.append(case)
    return trials


def calibration_report(rows):
    check([r["case"] for r in rows] == ["progress-cal-native", "progress-cal-seastar"],
          "wrong calibration")
    print("| Runtime | Requested pause | TCP ms | I/O ms | Polls | Largest interval ms |")
    print("|---|---|---:|---:|---:|---:|")
    for r in rows:
        check(len(r["observations"]) == 2, "missing calibration")
        for i, o in enumerate(r["observations"]):
            first = o["end_io"] - o["elapsed"]
            check(o["start"] <= first < o["end_io"] <= o["end"] and
                  o["elapsed"] >= 100_000_000 and o["checks"] > 0 and
                  0 < o["gap"] <= o["elapsed"] <= (o["checks"]+1)*o["gap"], "read timing")
            if i:
                check(first <= o["stopped"] < o["resumed"] <= o["end_io"] and
                      o["resumed"] - o["stopped"] >= 150_000_000 and o["gap"] >= 140_000_000,
                      "pause absent from read")
            else:
                check(o["stopped"] == o["resumed"] == 0, "unexpected pause")
            print(f"| {r['case'][13:]} | {150*i} ms | {(o['end']-o['start'])/1e6:.3f} | "
                  f"{o['elapsed']/1e6:.3f} | {o['checks']:,} | {o['gap']/1e6:.3f} |")


def event(f, kind, origin):
    e = dict(owner=f["owner"], end=f[kind+"_end"]-origin, ns=f[kind+"_ns"])
    if kind == "io":
        e.update(op=f["op"], checks=f["checks"], gap=f["gap"])
    return e


def overlap(e, a, b):
    return max(0, min(e["end"], b) - max(e["end"]-e["ns"], a))


def compress(path):
    row = read(path)
    origin = row["start_ns"]
    n = row["owners"]
    frames = parse((path / "server").read_text().splitlines(), n)
    match((path / "clocks").read_text().splitlines(), row, keep_gap_end=True)
    tick0 = (origin + Q//2) // Q
    row["shift_ns"] = tick0*Q-origin
    row["coverage"] = []
    for owner in range(n):
        group = [f for f in frames if f["owner"] == owner]
        row["coverage"].append(dict(first=group[0]["tick"]-tick0, last=group[-1]["tick"]-tick0,
                                    **{k: sum(f[k] for f in group) for k in SUMS}))
    seconds = [[] for _ in range(60)]
    for f in frames:
        second = (f["tick"]-tick0)//100
        if 0 <= second < len(seconds):
            seconds[second].append(f)
    # Bucket aggregates end on a common 10 ms lattice. Separately intersect
    # actual peak intervals with each client's longest exchange. An overlapping
    # observation may belong to another command or owner.
    row["observed"] = []
    for group in seconds:
        w = {k: sum(f[k] for f in group) for k in SUMS}
        for k in ("queued", "inflight"):
            w[k] = max((f[k] for f in group), default=0)
        for k in PEAKS:
            candidates = [f for f in group if f[k+"_end"]]
            w[k] = event(max(candidates, key=lambda x: x[k+"_ns"]), k, origin) if candidates else None
        row["observed"].append(w)
    # Store only the interval with the largest actual intersection per kind.
    for k in PEAKS:
        intervals = sorted((event(f, k, origin) for f in frames if f[k+"_end"]), key=lambda e:e["end"])
        longest = max((e["ns"] for e in intervals), default=0)
        pos = 0
        for w in sorted(row["windows"], key=lambda w: w["peak_sent_ns"]):
            a, b = w["peak_sent_ns"], w["peak_end_ns"]
            while pos < len(intervals) and intervals[pos]["end"] <= a:
                pos += 1
            w[k] = None
            best = 0
            for j in range(pos, len(intervals)):
                e = intervals[j]
                if e["end"] >= b + longest:
                    break
                length = overlap(e, a, b)
                if length > best:
                    w[k] = e
                    best = length
    return row


def verify_event(e, owners, kind):
    check(0 <= e["owner"] < owners and e["ns"] >= 0, "event owner or duration")
    if kind == "io":
        check(e["op"] in ("R", "W", "F") and 0 <= e["gap"] <= e["ns"] <=
              (e["checks"] + 1) * e["gap"] and e["checks"] >= 0, "inconsistent poll gap")


def validate(r):
    check(r["case"] in ORDER, "unknown trial")
    _, runtime, width, layout, _ = r["case"].split("-")
    n = int(width)
    check(r["owners"] == n and r["runtime"] == runtime and r["layout"] == layout and
          r["recovered"] == 16384, "trial geometry")
    check(r["plan"] == dict(keys=12000, value_bytes=8192, clients=16, rate=16000, seconds=60,
                            capacity=1, key_bytes=256, windows=1, poll_workers=2), "load plan")
    a, b = r["before"], r["after"]
    load = r["LOAD"]
    check_replies(r, b, r["GET"]["samples"], 815808, 960000)
    check(b["rejected_commands"] == 0 and b["storage_refusals"] == r["CAPACITY"]["refused"],
          "reply accounting")
    check(a["keys"] == b["keys"] == 16384 and
          a["rejected_commands"] == a["checkpoints"] == a["storage_refusals"] == 0 and
          a["logical_bytes"] == 16384*8468 and
          b["logical_bytes"]-a["logical_bytes"] == (12000+r["SET"]["samples"])*8468 and
          a["async_expiry"] == b["async_expiry"] == a["async_reclaim"] == b["async_reclaim"] == 1 and
          a["ring_start_pct"] == b["ring_start_pct"] == 94 and
          (b["checkpoints"] > 0) == (layout == "tight"), "wrong workload or cleaning activity")
    check(len(r["observed"]) == 60 and abs(r["shift_ns"]) <= Q//2 and len(r["coverage"]) == n,
          "server coverage")
    for f in r["coverage"]:
        check(f["first"] < 0 and f["last"] >= 5999 and f["last"]-f["first"] < 16384 and
              min(f[k] for k in SUMS) >= 0, "trace truncated")
    total = {k:sum(f[k] for f in r["coverage"]) for k in SUMS}
    check(total["cleanings"] >= b["checkpoints"] and (total["cleanings"] > 0) == (layout == "tight")
          and total["flushes"] % 2 == 0 and 0 <= total["flushes"]//2 - total["groups"] -
          total["cleanings"] <= n and total["flushes"]//2+n >= b["commit_generations"],
          "two flushes per foreground or cleaner publication")
    for kind in PEAKS:
        check(any(w[kind] and w[kind]["ns"] for w in r["observed"]), "no " + kind + " timings")
    for k in SUMS:
        check(sum(w[k] for w in r["observed"]) <= total[k], "excess " + k)
    for i, w in enumerate(r["observed"]):
        check(min(w[k] for k in (*SUMS, "queued", "inflight")) >= 0 and
              w["inflight"] <= 80 and w["queued"] <= 512 and
              bool(w["io"]) == bool(w["reads"]+w["writes"]+w["flushes"]), "owner counters")
        for kind in PEAKS:
            if w[kind]:
                verify_event(w[kind], n, kind)
                check((w[kind]["end"] - r["shift_ns"]) // SECOND == i, "event in wrong second")
    windows(dict(r, windows=[{k: v for k, v in w.items() if k not in PEAKS} for w in r["windows"]]))
    for op in ("GET", "SET", "REFUSED"):
        m, times = r[op], r[op+"_SUM"]
        if not m["samples"]:
            check(not any(m.values()) and not any(times.values()), "unexpected measurements")
            continue
        check(m["p999_ns"] <= m["p9999_ns"] <= m["max_ns"] and
              0 <= m["dispatch_p99_ns"] <= m["p99_ns"] and 0 < m["rtt_p99_ns"] <= m["p99_ns"],
              "client latency")
    for key in ("blocked_ns", "other_ns"):
        check(sum(w[key] for w in r["windows"]) == r["DISPATCH"][key], "dispatch cause")
    sampler = r["sampler"]
    check(0 <= sampler["offset_ns"] < 60*SECOND and 0 <= sampler["phase_ns"] < 60*SECOND and
          sampler["samples"] > 0 and 0 <= sampler["stalls"] <= sampler["samples"] and
          (sampler["gap_ns"] >= Q) == bool(sampler["stalls"]), "sampler")
    for i, w in enumerate(r["windows"]):
        due, a, b = (w[k] for k in ("peak_due_ns", "peak_sent_ns", "peak_end_ns"))
        check(w["peak_get"] in (0, 1) and
              b-due <= (w["max_ns"] if w["peak_get"] else max(r[k]["max_ns"] for k in ("SET", "REFUSED"))) and
              i*SECOND <= due < (i+1)*SECOND and due % 62500 == 0 and due <= a < b and
              b <= 60*SECOND + load["drain_ns"] and b-a >= w["rtt_p99_ns"] and
              0 < w["peak_gap_ns"] <= w["peak_gap_end_ns"] - a <= b-a, "client exchange")
        for kind in PEAKS:
            if w[kind]:
                verify_event(w[kind], n, kind)
                check(overlap(w[kind], a, b) > 0, "unrelated interval")
        c = w["clock"]
        check(c["begin_ns"] <= a < b <= c["end_ns"] and c["steps"] >= 1 and
              0 < c["gap_ns"] <= c["gap_end_ns"] - c["begin_ns"] <= c["end_ns"]-c["begin_ns"] and
              min(c[k] for k in ("target", "server", "client")) >= 0 and
              0 <= c["phase_ns"] < 60*SECOND, "clock overlap")


def common_gap(w):
    # Intersect the actual intervals. A long sampling bracket by itself
    # does not mean the observer stalled during this exchange.
    c, loop = w["clock"], w["loop"]
    if not loop:
        return 0
    a = max(w["peak_gap_end_ns"] - w["peak_gap_ns"], c["gap_end_ns"] - c["gap_ns"])
    b = min(w["peak_gap_end_ns"], c["gap_end_ns"])
    return overlap(loop, a, b)


def label(r):
    return r["case"].removeprefix("progress-")


def report(rows):
    check([r["case"] for r in rows] == ORDER, "wrong case order or incomplete set")
    for r in rows:
        validate(r)
    print("| Run | GET p99 ms | GET p99.9 ms | GET RTT p99 µs | SET p99 ms | Seconds below 250 µs | Max backlog | At 60 s | Refused | Cleanings |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        wins = r["windows"]
        good = sum(w["p99_ns"] < 250000 and not w["refused"] for w in wins)
        print(f"| {label(r)} | {r['GET']['p99_ns']/1e6:.3f} | {r['GET']['p999_ns']/1e6:.3f} | "
              f"{r['GET']['rtt_p99_ns']/1e3:.1f} | "
              f"{r['SET']['p99_ns']/1e6:.3f} | {good} | {max(w['backlog'] for w in wins):,} | "
              f"{wins[-1]['backlog']:,} | {r['CAPACITY']['refused']:,} | {r['after']['checkpoints']:,} |")
    print()
    print("| Run | Worst second | GET p99 ms | Waiting for prior reply | Longest exchange ms | Client gap ms | Sampler gap ms | Common ms | Overlapping I/O ms | Poll gap ms |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        w = max(r["windows"], key=lambda w: w["p99_ns"])
        blocked = 100*w["blocked_ns"]/max(1, w["blocked_ns"]+w["other_ns"])
        io = w["io"]
        command = f"{io['op']} {io['ns']/1e6:.3f} | {io['gap']/1e6:.3f}" if io else "— | —"
        print(f"| {label(r)} | {w['second']} | {w['p99_ns']/1e6:.2f} | {blocked:.2f}% | "
              f"{(w['peak_end_ns']-w['peak_sent_ns'])/1e6:.3f} | {w['peak_gap_ns']/1e6:.3f} | "
              f"{w['clock']['gap_ns']/1e6:.3f} | {common_gap(w)/1e6:.3f} | {command} |")
    print()
    print("| Run | Longest I/O ms | Polls | Largest interval ms | Share of I/O | Longest poll call ms | Longest reactor interval ms |")
    print("|---|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        def peak(kind):
            return max((w[kind] for w in r["observed"] if w[kind]), key=lambda e: e["ns"])
        io = peak("io")
        print(f"| {label(r)} | {io['op']} {io['ns']/1e6:.3f} | {io['checks']:,} | "
              f"{io['gap']/1e6:.3f} | {100*io['gap']/io['ns']:.1f}% | "
              f"{peak('poll')['ns']/1e6:.3f} | {peak('loop')['ns']/1e6:.3f} |")
    print()
    print("| Run | Sampler gaps ≥10 ms | Max ms | Clock second | Run second | Peak exchanges ≥10 ms | Common ≥10 ms | Max common ms |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        s = r["sampler"]
        common = [common_gap(w) for w in r["windows"]]
        slow = sum(w["peak_end_ns"] - w["peak_sent_ns"] >= Q for w in r["windows"])
        print(f"| {label(r)} | {s['stalls']} | {s['gap_ns']/1e6:.3f} | {s['phase_ns']/1e9:.3f} | "
              f"{s['offset_ns']//SECOND+1} | {slow} | {sum(g >= Q for g in common)} | {max(common)/1e6:.3f} |")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="directory of raw runs or saved JSONL")
    parser.add_argument("--calibration", action="store_true")
    parser.add_argument("--save", type=Path, help="archive the checked summaries")
    args = parser.parse_args()
    if args.source.is_dir():
        rows = (calibration(args.source) if args.calibration else
                [compress(args.source / case) for case in ORDER])
    else:
        rows = [json.loads(line) for line in args.source.read_text().splitlines()]
    (calibration_report if args.calibration else report)(rows)
    if args.save:
        args.save.write_text("".join(json.dumps(r, separators=(",", ":")) + "\n" for r in rows))


if __name__ == "__main__":
    main()
