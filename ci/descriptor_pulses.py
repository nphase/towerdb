# SPDX-License-Identifier: BUSL-1.1
"""Compare synchronized bursts of delayed descriptors with spaced delays and plain I/O."""
import argparse
from bisect import bisect_right
from hashlib import sha256
import json
from pathlib import Path
import struct

from cycle_report import class_order, pulse_cases, pulse_order, reuse_order, timeline_order, validate, width_order
from dispatch_report import percentile
from durable_report import check
from write_order import ORIGINAL

ROOT = Path(__file__).resolve().parents[1]
PULSE = struct.Struct("<5Q")
TIMING = struct.Struct("<4Q")
PUBLICATION = struct.Struct("<6Q")
CLASS_CAPACITY = 32768
CLASSES_SIZE = 4 * CLASS_CAPACITY * PUBLICATION.size
ROUNDS, LENGTH, SLOTS = 8, 79, 12 * 16000
PLAN_SIZE = 4 * ROUNDS * LENGTH * PULSE.size
TIMING_SIZE = 8 + SLOTS * TIMING.size


def delays(case):
    check(case in pulse_cases(), "unknown pulse case")
    source = json.loads((ROOT/"docs/results/gce-write-bursts.jsonl").read_text().splitlines()[0])
    w = source["witness"]
    values = [cost[2] for cost in w["costs"]]
    check(source["trial"] == 1 and w["owner"] == 1 and w["start"] == 3587 and
          len(values) == LENGTH and sum(values) == 120667331, "wrong recorded burst")
    return [0]*LENGTH if "pulseplain" in case else values


def copies(case):
    return 2 if case in pulse_order(paired=True) + width_order() + reuse_order() + class_order() else 1


def selection(case):
    if case not in class_order():
        return 0
    return 1 if "setroles" in case else 2 if "cleanroles" in case else 0


def plan(case):
    if case in timeline_order():
        from descriptor_load import calendar
        groups = calendar(case)["windows"]
        return "timed," + "".join(f"{len(g)}," + "".join(f"{a},{b}," for a, b in g) for g in groups)
    stride = 6 if "pulsespaced" in case else 1
    suffix = [selection(case)] if case in class_order() else []
    return "".join(f"{n}," for n in (copies(case), stride, *delays(case), *suffix))


def holds(row, raw):
    """Match the entire program to the actual asynchronous publication numbers."""
    check(len(raw) == PLAN_SIZE, "short pulse recording")
    values = delays(row["case"])
    stride = 6 if "pulsespaced" in row["case"] else 1
    count = copies(row["case"])
    selected = selection(row["case"])
    start = row["start_ns"]
    origin = PULSE.unpack_from(raw)[0]
    check(0 < origin-start < 4*10**9, "trigger outside workload")
    schedule = [[] for _ in range(ROUNDS)]
    intervals = []
    records = PULSE.iter_unpack(raw)
    for o in row["info"]["owners"]:
        stop = previous = 0
        for i in range(ROUNDS):
            first = None
            window = origin + (i-i%count)*10**9
            extra = maximum = 0
            for j, delay in enumerate(values):
                t, seq, begin, n, end = next(records)
                check(t == origin and window <= begin <= end < window + count*10**9 and
                      begin >= stop and seq > previous and (selected or (not j and not i%count) or seq-previous == stride)
                      and n == delay and end-begin >= n, "incorrect hold or overlap")
                if first is None:
                    first = [seq, begin-start]
                if n:
                    intervals.append((begin-start, end-start))
                else:
                    check(begin == end, "delay in unmodified control")
                previous, stop = seq, end
                excess = end-begin-n
                maximum = max(maximum, excess)
                extra += excess
            schedule[i].append([*first, stop-start, extra, maximum])
    return dict(origin=origin-start, stride=stride, requested_ns=sum(values), schedule=schedule,
                trace=sha256(raw).hexdigest()), intervals


def union_time(intervals):
    """Integral of time when any owner is actively holding a descriptor."""
    starts, ends, prefix = [], [], [0]
    for a, b in sorted(intervals):
        if ends and ends[-1] >= a:
            ends[-1] = max(ends[-1], b)
        else:
            starts.append(a)
            ends.append(b)
    for a, b in zip(starts, ends):
        prefix.append(prefix[-1] + b-a)

    def before(t):
        j = bisect_right(ends, t)
        return prefix[j] + (max(0, t-starts[j]) if j < len(ends) else 0)
    return before


def client(row, raw, origin, intervals):
    """Reconstruct every lane on the shared Linux monotonic clock."""
    check(len(raw) == TIMING_SIZE and struct.unpack_from("<Q", raw)[0] == row["start_ns"],
          "wrong timed client")
    previous = [0]*20
    samples = []
    rounds = [[] for _ in range(ROUNDS+1)]
    active = union_time(intervals)
    for slot, (sent, end, _, _) in enumerate(TIMING.iter_unpack(raw[8:])):
        lane, due = slot % 20, slot * 62500
        ready = max(due, previous[lane])
        check(ready <= sent < end, "overlapping exchanges or missing timing")
        previous[lane] = end
        if (lane + slot//20) % 20 in (0, 7, 14):
            continue
        overlap = active(ready)-active(due)
        check(0 <= overlap <= ready-due, "hold exceeds wait")
        sample = (end-due, ready-due, sent-due, end-sent, overlap)
        samples.append(sample)
        i = (due-origin)//10**9
        rounds[i if 0 <= i < ROUNDS else -1].append(sample)

    for i, w in enumerate(row["windows"]):
        part = samples[i*13600:(i+1)*13600]
        check(sum(x[1] for x in part) == w["blocked_ns"] and
              sum(x[2]-x[1] for x in part) == w["other_ns"] and
              sum(x[0] >= 250000 for x in part) == w["late"] and
              percentile(sorted(x[0] for x in part), 9900) == w["p99_ns"], "wrong arrival second")
    for k, column in enumerate(("elapsed", "blocked", "dispatch", "rtt")):
        values = sorted(x[k] for x in samples)
        if k == 1:
            check(sum(values) == row["DISPATCH"]["blocked_ns"], "wrong blocked sum")
        else:
            label = "" if k == 0 else column+"_"
            check(sum(values) == row["GET_SUM"][column+"_ns"] and
                  percentile(values, 9900) == row["GET"][label+"p99_ns"], "different client recording")

    def summarize(part):
        ordered = sorted(part)
        tail = ordered[-(len(part)//100):]
        return dict(n=len(part), p99_ns=percentile([x[0] for x in ordered], 9900),
                    extreme=sum(x[0] >= ORIGINAL for x in part),
                    prior=sum(x[1] >= ORIGINAL for x in part),
                    wait=sum(x[1] for x in part), held=sum(x[4] for x in part),
                    tail_ns=sum(x[0] for x in tail), tail_wait=sum(x[1] for x in tail))
    during = [x for part in rounds[:-1] for x in part]
    return dict(trace=sha256(raw).hexdigest(), total=summarize(samples), during=summarize(during),
                windows=[summarize(part) for part in rounds])


def verify(row, pilot):
    validate(row)
    data = row["holds"]
    count = copies(row["case"])
    schedule, origin = data["schedule"], data["origin"]
    owners = row["info"]["owners"]
    values = delays(row["case"])
    stride = 6 if "pulsespaced" in row["case"] else 1
    check(len(schedule) == ROUNDS and len(bytes.fromhex(data["trace"])) == 32 and
          0 < origin < 4*10**9 and data["stride"] == stride and
          data["requested_ns"] == sum(values), "incorrect hold settings")
    selected = selection(row["case"])
    if not selected:
        check(any(r[0] == 3000 and r[1] == origin for r in schedule[0]), "incorrect trigger")
    for owner, o in enumerate(owners):
        latest = 0
        check((o.get("ring_reclaim_yields", 0) > 0) == bool(row["info"]["yield_reclaim"]) and
              (o.get("ring_reclaim_growth", 0) > 0) == bool(row["info"]["pace_reclaim"]) and
              (row["info"]["group_sets"] > 1 or not o["joined_sets"]), "wrong scheduling policy")
        for i, round_ in enumerate(schedule):
            check(len(round_) == 4, "missing owner")
            seq, first, last, extra, peak = round_[owner]
            start = origin + (i-i%count)*10**9
            if i%count:
                check((selected or seq == latest+stride) and first >= schedule[i-1][owner][2], "broken pair")
            check(start <= first <= last < start+count*10**9 and 0 <= peak <= extra <= LENGTH*peak
                  and sum(values)+extra <= last-first and latest < seq
                  and (sum(values) > 0 or not extra), "invalid pulse interval")
            latest = seq + (LENGTH-1)*stride
        check(latest <= o["async_commits"]+o["ring_async_commits"]+o["expiry_commits"],
              "pulse outside completed publications")
    check(("client" in row) != pilot, "wrong timing coverage")
    if pilot:
        return
    verify_client(row, bool(sum(values)))


def verify_client(row, delayed):
    recording = row["client"]
    total, windows, during = recording["total"], recording["windows"], recording["during"]
    check(len(bytes.fromhex(recording["trace"])) == 32 and
          [w["n"] for w in windows] == [13600]*ROUNDS + [54400] and
          total["n"] == row["GET"]["samples"] == 163200 and total["p99_ns"] == row["GET"]["p99_ns"]
          and total["wait"] == row["DISPATCH"]["blocked_ns"] and
          all(sum(w[k] for w in windows[:-1]) == during[k] == total[k]-windows[-1][k]
              for k in ("n", "extreme", "prior", "wait", "held")) and
          min(w["p99_ns"] for w in windows[:-1]) <= during["p99_ns"] <= max(w["p99_ns"] for w in windows[:-1]),
          "incorrect client totals")
    for w in [total, during, *windows]:
        check(0 <= w["held"] <= w["wait"] <= row["GET_SUM"]["elapsed_ns"]
              and 0 <= w["tail_wait"] <= min(w["wait"], w["tail_ns"])
              and 0 < w["tail_ns"] <= (w["n"]//100)*row["GET"]["max_ns"]
              and 0 < w["p99_ns"] <= row["GET"]["max_ns"]
              and 0 <= w["prior"] <= w["extreme"] <= w["n"]
              and w["prior"]*ORIGINAL <= w["wait"]
              and (w["extreme"] > w["n"]//100) == (w["p99_ns"] >= ORIGINAL)
              and (delayed or w["held"] == 0), "invalid tail or previous reply wait")


def collect(path, pilot):
    row = json.loads((path/"verified").read_text())
    check(row["case"] == path.name, "wrong case")
    row["holds"], intervals = holds(row, (path/"pulses.bin").read_bytes())
    raw = (path/"timings.bin").read_bytes()
    if pilot:
        check(len(raw) == TIMING_SIZE and struct.unpack_from("<Q", raw)[0] == row["start_ns"]
              and not any(raw[8:]), "unexpected pilot timing")
    else:
        row["client"] = client(row, raw, row["holds"]["origin"], intervals)
    return row


def table(rows, pilot):
    title = "| Mode | Pass | Cleanup commits | SETs joined | GET p99 ms | RTT p99 ms |"
    header = "|---|---:|---:|---:|---:|---:|"
    yield title if pilot else title + " Eight seconds p99 ms | ≥47.186 ms | Already waiting ≥47.186 ms | Wait in slowest 1% |"
    yield header if pilot else header + "---:|---:|---:|---:|"
    for row in rows:
        mode = row["case"].split("-")[1].removeprefix("dpulse")
        joined = sum(o["joined_sets"] for o in row["info"]["owners"])
        g = row["GET"]
        line = (f"| {mode} | {row['case'][-1]} | {row['info']['checkpoints']:,} | {joined:,} | "
                f"{g['p99_ns']/1e6:.3f} | {g['rtt_p99_ns']/1e6:.3f} |")
        if not pilot:
            t = row["client"]["total"]
            line += f" {row['client']['during']['p99_ns']/1e6:.3f} |"
            line += f" {t['extreme']:,} | {t['prior']:,} | {100*t['tail_wait']/t['tail_ns']:.1f}% |"
        yield line


def verify_all(rows, pilot, paired=False):
    check([r["case"] for r in rows] == pulse_order(pilot, paired), "incomplete or reordered comparison")
    for row in rows:
        verify(row, pilot)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path)
    source.add_argument("--results", type=Path)
    run = cli.add_mutually_exclusive_group()
    run.add_argument("--pilot", action="store_true")
    run.add_argument("--paired", action="store_true")
    args = cli.parse_args()
    rows = ([collect(args.collect/case, args.pilot) for case in pulse_order(args.pilot, args.paired)] if args.collect
            else list(map(json.loads, args.results.read_text().splitlines())))
    verify_all(rows, args.pilot, args.paired)
    if args.collect:
        for row in rows:
            print(json.dumps(row, separators=(",", ":")))
    else:
        print("\n".join(table(rows, args.pilot)))
