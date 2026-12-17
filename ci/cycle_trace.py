# SPDX-License-Identifier: BUSL-1.1
"""Follow each continuous socket backlog to the request that started it."""
import argparse
from collections import Counter
import json
from pathlib import Path
import sys

from cycle_ledger import expires, layout, stream
from cycle_report import compare_order, live_order, trace_order, validate
from durable_report import check
from pressure_report import overlap
from progress_report import parse as progress, event, overlap as intersection, verify_event
from reclaim_report import owner_slices
from route_report import routes, STAGES, stages
from stall_report import parse

SLOT = 1_000_000_000 // 16000
PERIOD = SLOT * 20  # one request per socket every 20 slots
PHASES = (*STAGES, "clean", "extra", "probe")
KINDS = ("GET", "SET", "PX")


def intervals(server):
    normal, extra = ([[] for _ in range(4)] for _ in range(2))
    for owner, _, more, _, _, wall, _ in owner_slices(server, 4, True, mixed=True):
        (extra if more else normal)[owner].append((wall[0], wall[-1]))
    probes = {}
    for line in server.splitlines():
        if line.startswith("OVERWRITE "):
            lane, seq, begin, end = map(int, line.split()[1:])
            check((lane, seq) not in probes and 0 < begin <= end, "invalid overwrite read")
            probes[lane, seq] = (begin, end)
    return list(map(overlap, normal)), list(map(overlap, extra)), probes


def longest_overlap(telemetry, owner, start, end):
    # These are per-device peaks observed while the request was on the
    # owner. They may include work for other commands on the same queue.
    result = {}
    for kind in ("io", "loop"):
        def length(e):
            return intersection(e, start, end)
        peak = max(telemetry[owner][kind], key=length, default=None)
        result[kind] = peak if peak and length(peak) else None
    return result


def joined(path):
    row = json.loads((path/"verified").read_text())
    check(row["case"] == path.name and path.name in trace_order() + compare_order(), "unexpected trial")
    validate(row)
    client, server = (path/"client").read_text(), (path/"server").read_text()
    records, bad, stats = parse(client, server, grouped=True, capacity=True)
    check(not bad and all(stats[k] == row[k] for k in stats), "different client counters")
    base = row["start_ns"]
    check([l for l in client.splitlines() if l.startswith("LOOPBACK_START ")] ==
          [f"LOOPBACK_START {base}"], "clock origin")
    paths, *_ = routes(server, 4)
    check(len(paths) == len(records), "missing route")
    ordinary, extra, probes = intervals(server)
    telemetry = [dict(io=[], loop=[]) for _ in range(4)]
    for f in progress(server.splitlines(), 4):
        for kind, samples in telemetry[f["owner"]].items():
            if f[kind+"_end"]:
                samples.append(event(f, kind, base))
    lanes = [dict(peak_ns=0, head=None) for _ in range(20)]
    heads = [None] * 20
    counts = [0] * 4
    totals = {k: Counter(dict.fromkeys(PHASES, 0)) for k in KINDS}
    by_kind, by_owner, by_stage = Counter(), Counter(), Counter()
    seen = [0] * 4
    blocked = late = 0
    schedule = stream(row["checked"], len(records))
    owners = layout(row["checked"])
    for i, r in enumerate(records):
        key = (r.lane, r.seq)
        path_info = paths.get(key)
        check(path_info is not None, "wrong lane")
        origin, owner, _, dequeued, _, _ = path_info
        index = r.lane - 1
        identifier, write = schedule[i]
        check(owner == owners[identifier] and (r.op != "GET") == write and
              (r.op == "REFUSED") == (f"s{i}" in row["REFUSED_SLOTS"]), "trace or route mismatch")
        if not r.seq:
            lanes[index]["origin"] = origin
        check(lanes[index]["origin"] == origin, "origin changed")
        prior = records[i-20].finish if r.seq else 0
        parts = dict(zip(STAGES, stages(r, path_info, base, prior)))
        start = dequeued or r.admitted
        parts["clean"] = ordinary[owner](start, r.issued)
        parts["extra"] = extra[owner](start, r.issued)
        parts["queue"] -= parts["clean"] + parts["extra"]
        parts["probe"] = 0
        kind = "GET" if not write else "PX" if expires(i+1) else "SET"
        if key in probes:
            begin, end = probes.pop(key)
            check(write and r.issued <= begin <= end <= (r.submitted or r.ready), "probe outside prepare")
            parts["probe"] = end - begin
            parts["prepare"] -= end - begin
            counts[owner] += 1
            seen[owner] += kind == "PX"
        check(min(parts.values()) >= 0 and sum(parts.values()) == r.finish-r.scheduled, "stage partition")
        totals[kind].update(parts)
        # One outstanding request per connection. If the previous response
        # arrived by this deadline, this command starts a new chain.
        if not parts["blocked"]:
            heads[index] = (i, kind, owner, r.op, parts)
        if write or r.finish - r.scheduled < 250000:
            continue
        late += 1
        wait = parts["blocked"]
        if not wait:
            continue
        blocked += 1
        j, op, head_owner, outcome, ns = heads[index]
        by_kind[op] += wait
        by_owner[head_owner] += wait
        by_stage[max(PHASES, key=ns.get)] += wait
        if wait > lanes[index]["peak_ns"]:
            lanes[index].update(peak_ns=wait, slot=i, head=dict(slot=j, op=op, owner=head_owner,
                                 outcome=outcome, ns=ns))
    check(not probes and counts == [o["probe_reads"] for o in row["info"]["owners"]] and
          seen == [o["ttl_probe_reads"] for o in row["info"]["owners"]], "per-owner probe counts")
    for lane in lanes:
        if lane["head"]:
            h = lane["head"]
            rec = records[h["slot"]]
            path_info = paths[rec.lane, rec.seq]
            a, b = (path_info[3] or rec.admitted) - base, rec.ready - base
            h.update(longest_overlap(telemetry, h["owner"], a, b))
    row["trace"] = dict(lanes=lanes, stages=totals, late=late, blocked=blocked,
                        kind=by_kind, owner={str(k): v for k, v in by_owner.items()}, stage=by_stage)
    return row


def balanced(spans):
    check(set(spans) == set(PHASES) and min(spans.values()) >= 0, "invalid breakdown")
    return sum(spans.values())


def verify(row):
    validate(row)
    trace = row["trace"]
    check(0 <= trace["blocked"] <= trace["late"] == sum(w["late"] for w in row["windows"])
          and len(trace["lanes"]) == 20, "late reads")
    totals = trace["stages"]
    check(set(totals) == set(KINDS) and balanced(totals["GET"]) == row["GET_SUM"]["elapsed_ns"]
          and balanced(totals["SET"]) + balanced(totals["PX"]) ==
          row["SET_SUM"]["elapsed_ns"] + row["REFUSED_SUM"]["elapsed_ns"], "trace totals")
    check(totals["GET"]["blocked"] == row["DISPATCH"]["blocked_ns"] and
          totals["GET"]["pacing"] == row["DISPATCH"]["other_ns"] and
          totals["GET"]["probe"] == 0 and
          bool(totals["PX"]["probe"]) == bool(row["info"]["ttl_probes"]), "probe or dispatch totals")
    wait = sum(trace["stage"].values())
    check(wait <= totals["GET"]["blocked"] and bool(wait) == bool(trace["blocked"]), "blocked time")
    for field, names in (("stage", PHASES), ("owner", "0123"), ("kind", KINDS)):
        values = trace[field]
        check(set(values) <= set(names) and all(v > 0 for v in values.values()) and
              sum(values.values()) == wait, "unbalanced attribution")
    owners = layout(row["checked"])
    schedule = stream(row["checked"], row["CAPACITY"]["offered"])
    peaks = Counter()
    for i, lane in enumerate(trace["lanes"]):
        h = lane["head"]
        check(0 <= lane["origin"] < 4 and 0 <= lane["peak_ns"] <= row["GET"]["max_ns"], "invalid lane")
        if not h:
            check(not lane["peak_ns"] and "slot" not in lane, "missing head")
            continue
        j, k = h["slot"], lane["slot"]
        check(0 <= j < k < len(schedule) and j % 20 == k % 20 == i and
              not schedule[k][1] and lane["peak_ns"] > 0, "wrong peak")
        identifier, write = schedule[j]
        kind = "GET" if not write else "PX" if expires(j+1) else "SET"
        expected = "REFUSED" if f"s{j}" in row["REFUSED_SLOTS"] else "SET" if write else "GET"
        ns = h["ns"]
        check(kind == h["op"] and owners[identifier] == h["owner"] and h["outcome"] == expected
              and PERIOD < balanced(ns) <= row[expected]["max_ns"] and not ns["blocked"] and
              (write or not ns["probe"]), "invalid head")
        if j + 20 == k:
            check(sum(ns.values()) == lane["peak_ns"] + PERIOD, "immediate predecessor")
        peaks[max(PHASES, key=ns.get)] += lane["peak_ns"]
        # Shared clock. Check overlap only during residence on the owner.
        a = j * SLOT + ns["pacing"] + ns["admit"] + ns["post"] + ns["inbox"]
        b = j * SLOT + sum(ns.values()) - sum(ns[p] for p in ("release", "return", "send", "client"))
        for name in ("io", "loop"):
            e = h[name]
            if e:
                verify_event(e, 4, name)
                check(e["owner"] == h["owner"] and intersection(e, a, b) > 0, "unrelated progress")
    check(all(v <= trace["stage"].get(k, 0) for k, v in peaks.items()), "peaks exceed delay")
    return wait


def report(rows, compare=False):
    check([r["case"] for r in rows] == (compare_order() if compare else trace_order()), "trial order")
    print("| Run | Refused | PX refused | GET p99 ms | RTT p99 µs | Late GETs blocked | Extra slices | Extra at peak |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    for row in rows:
        verify(row)
        t = row["trace"]
        px = 900 - row["CHURN"]["ttl_writes"]
        more = sum(o["ring_extra_slices"] for o in row["info"]["owners"])
        heads = [lane["head"]["ns"] for lane in t["lanes"] if lane["head"]]
        peak = sum(max(PHASES, key=h.get) == "extra" for h in heads)
        _, _, mode, count, policy, run = row["case"].split("-")
        label = f"{count} {policy}" if compare else mode
        g = row["GET"]
        print(f'| {label} {run} | {row["CAPACITY"]["refused"]} | {px} | {g["p99_ns"]/1e6:,.3f} | '
              f'{g["rtt_p99_ns"]/1e3:,.1f} | {t["blocked"]:,}/{t["late"]:,} | {more:,} | {peak}/{len(heads)} |')


def live_report(rows):
    check([r["case"] for r in rows] == live_order(), "live trial order")
    print("| Run | Refused | GET p99 µs | Extra slices | Runs | Runs ≥250 µs | Longest ms |")
    print("|---|---:|---:|---:|---:|---:|---:|")
    for row in rows:
        validate(row)
        owners = row["info"]["owners"]
        run = "-".join(row["case"].split("-")[-2:])
        slices, runs, slow = (sum(o["ring_extra_" + k] for o in owners)
                               for k in ("slices", "runs", "ge_250us"))
        peak = max(o["ring_extra_max_ns"] for o in owners)
        print(f'| {run} | {row["CAPACITY"]["refused"]} | {row["GET"]["p99_ns"]/1e3:,.1f} | '
              f'{slices:,} | {runs:,} | {slow:,} | {peak/1e6:.3f} |')


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--collect", type=Path, help="directory with verified trace outputs")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--compare", action="store_true", help="use packed and unpacked controls")
    mode.add_argument("--live", action="store_true", help="untraced runs with live cleaner counters")
    parser.add_argument("--results", type=Path)
    args = parser.parse_args()
    if args.collect:
        names = live_order() if args.live else compare_order() if args.compare else trace_order()
        for name in names:
            print(name, file=sys.stderr, flush=True)
            path = args.collect / name
            if args.live:
                row = json.loads((path/"verified").read_text())
                check(row["case"] == name, "wrong case")
                validate(row)
            else:
                row = joined(path)
                verify(row)
            print(json.dumps(row, separators=(",", ":")), flush=True)
    else:
        variant = "live" if args.live else "compare" if args.compare else "trace"
        path = args.results or Path(__file__).resolve().parents[1] / "docs/results" / f"docker-cycle-{variant}.jsonl"
        rows = list(map(json.loads, path.read_text().splitlines()))
        if args.live:
            live_report(rows)
        else:
            report(rows, args.compare)
