# SPDX-License-Identifier: BUSL-1.1
"""Join multicore traces only inside the isolated loopback clock domain."""
import argparse
import json
from pathlib import Path

from durable_report import check
from pressure_report import overlap
from stall_report import parse

CASES = ("trace-2-1", "plain-4-1", "trace-4-1", "plain-2-1",
         "plain-2-2", "trace-4-2", "plain-4-2", "trace-2-2")
ORDER = [f"route-{n}-{mix}-{case}" for n in (2, 4)
         for mix in ("uniform", "hot") for case in CASES]
STAGES = ("blocked", "pacing", "admit", "post", "inbox", "queue", "prepare", "data",
          "flush", "descriptor", "final_flush", "decode", "release", "return", "send", "client")
BUCKETS = ("local_get", "remote_get", "local_set", "remote_set")


def routes(log, n):
    paths, markers, totals = {}, [], []
    cpu = [[] for _ in range(n)]
    cpu_end = []
    gaps = [[] for _ in range(n)]
    copying = [[] for _ in range(n)]
    last = [0] * n
    work = switches = 0
    for line in log.splitlines():
        if line.startswith("ROUTE "):
            lane, seq, origin, owner, *stamps = map(int, line.split()[1:])
            key = lane, seq
            check(key not in paths and len(stamps) == 4 and 0 <= origin < n and 0 <= owner < n,
                  "bad route")
            paths[key] = (origin, owner, *stamps)
        elif line.startswith("OWNER_"):
            tag, kind, a, b, *flags = line.split()
            i, a, b = int(tag[6:]), int(a), int(b)
            check(0 <= i < n and 0 < a <= b, "bad owner interval")
            if kind == "GAP":
                check(len(flags) <= 1 and b - a >= 250000 and (not gaps[i] or gaps[i][-1][1] <= a),
                      "bad owner poll gap")
                if flags:
                    check(int(flags[0]) >= 0, "negative thread clock")
                    cpu[i].append(int(flags[0]))
                gaps[i].append((a, b))
            else:
                check(kind == "MAINT" and len(flags) == 2 and a >= last[i], "owner maintenance")
                active, switched = map(int, flags)
                check(0 <= switched <= active <= 1, "bad owner checkpoint")
                if active:
                    copying[i].append((a, b))
                last[i] = b
                switches += switched
                work += 1
        elif line.startswith("CPU_END "):
            cpu_end.append(line)
        elif line.startswith("OWNERS "):
            markers.append(line)
        elif line.startswith("MAINT_END "):
            totals.append(line)
    check(markers == [f"OWNERS {n}"] and totals == [f"MAINT_END {work}"], "owner trailers")
    if cpu_end or any(cpu):
        check(cpu_end == [f"CPU_END {sum(map(len, gaps))}"] and
              list(map(len, gaps)) == list(map(len, cpu)), "incomplete thread clocks")
    polling = []
    for i, intervals in enumerate(gaps):
        durations = [b - a for a, b in intervals]
        polling.append(dict(gaps=len(durations), total_ns=sum(durations), max_ns=max(durations, default=0),
                            over_10ms=sum(v > 10**7 for v in durations)))
        if cpu_end:
            # Keep raw CPU totals. VM accounting can exceed a short interval.
            pairs = list(zip(durations, cpu[i]))
            long = [(d, c) for d, c in pairs if d > 10**7]
            copying_at = overlap(copying[i])
            other = [overlap(xs) for j, xs in enumerate(gaps) if j != i]
            polling[-1].update(copy_ns=sum(copying_at(a, b) for a, b in intervals),
                               long_copy_ns=sum(copying_at(a, b) for a, b in intervals if b-a > 10**7),
                               concurrent=sum(any(f(a, b) for f in other) for a, b in intervals),
                               long_concurrent=sum(any(f(a, b) for f in other)
                                                   for a, b in intervals if b - a > 10**7),
                               cpu_ns=sum(cpu[i]), over_wall=sum(c > d for d, c in pairs),
                               low_cpu=sum(2*c < d for d, c in pairs),
                               long_low_cpu=sum(2*c < d for d, c in long),
                               long_wall_ns=sum(d for d, _ in long),
                               long_cpu_ns=sum(c for _, c in long))
    return (paths, list(map(overlap, gaps)), list(map(overlap, copying)),
            sum(map(len, gaps)), work, switches, polling)


def stages(r, path, start, previous):
    origin, owner, posted, dequeued, released, received = path
    if origin == owner:
        check(not any(path[2:]), "local route with transfers")
        posted = dequeued = r.admitted
        released = received = r.ready
    else:
        check(r.admitted <= posted <= dequeued <= r.issued and
              r.ready <= released <= received <= r.output, "handoff order")
    # The socket may have delivered the last byte before send() returned.
    # Clip only the send interval to the verified client response.
    boundary = min(r.output, start + r.finish)
    occupied = max(0, previous - r.scheduled)
    spans = (occupied, r.sent - r.scheduled - occupied, r.admitted - (start + r.sent),
             posted - r.admitted, dequeued - posted, r.issued - dequeued,
             (r.submitted or r.ready) - r.issued, r.data - r.submitted,
             r.flush - r.data if r.flush else 0, r.descriptor - r.flush,
             r.ready - r.descriptor if r.descriptor else 0,
             r.ready - r.data if r.data and not r.flush else 0,
             released - r.ready, received - released, boundary - received,
             start + r.finish - boundary)
    check(min(spans) >= 0 and sum(spans) == r.finish - r.scheduled, "request timing balance")
    return spans


def event(r, path, spans, gaps, copying):
    origin, owner, posted, dequeued, released, received = path
    begin = dequeued or r.admitted
    return dict(seq=r.seq, op=r.op, owner=owner, elapsed=r.finish-r.scheduled,
                ns=dict(zip(STAGES, spans)), owner_gap=gaps[owner](begin, r.ready),
                owner_copy=copying[owner](begin, r.ready),
                inbox_gap=gaps[owner](posted, dequeued), return_gap=gaps[origin](released, received),
                inbox_copy=copying[owner](posted, dequeued),
                return_copy=copying[origin](released, received))


def join(client, server, n, *, require_async=False, by_second=False):
    rows, bad_gaps, stats = parse(client, server, grouped=True)
    starts = [int(s.split()[1]) for s in client.splitlines() if s.startswith("LOOPBACK_START ")]
    check(not bad_gaps and len(starts) == 1 and starts[0] > 0, "missing local time origin")
    if require_async:
        check(all(r.submitted for r in rows), "missing asynchronous operation")
    paths, gaps, copying, stalls, work, switches, polling = routes(server, n)
    check(len(paths) == len(rows), "wrong number of routes")
    stride = stats["plan"]["clients"]
    lanes = [dict(origin=None, first_late=None, first_block=None, peak_start=None,
                  peak_ns=0, peak_seq=None, blocking=0) for _ in range(stride)]
    chains = [None] * stride
    samples = {k: [] for k in BUCKETS}
    forwarded, gets = [0] * n, [0] * n
    clipped = 0
    if by_second:
        for item in lanes:
            item["later_start"] = None
    for i, r in enumerate(rows):
        j = r.lane - 1
        item = lanes[j]
        path = paths.get((r.lane, r.seq))
        check(path is not None, "missing route")
        origin, owner = path[:2]
        if r.seq == 0:
            item["origin"] = origin
        check(item["origin"] == origin, "connection changed owner")
        forwarded[owner] += origin != owner
        gets[owner] += r.op == "GET"
        clipped += r.output > starts[0] + r.finish
        previous = rows[i - stride].finish if r.seq else 0
        spans = stages(r, path, starts[0], previous)
        key = ("local_" if origin == owner else "remote_") + r.op.lower()
        samples[key].append(spans)
        if not item["first_late"] and r.op == "GET" and r.finish - r.scheduled >= 250000:
            item["first_late"] = event(r, path, spans, gaps, copying)
        # One outstanding request per lane. Follow a continuous sequence of
        # occupied arrivals to its first blocker, even when it was a SET.
        if i + stride < len(rows) and r.finish > rows[i + stride].scheduled:
            item["blocking"] += 1
            if previous <= r.scheduled:
                chains[j] = event(r, path, spans, gaps, copying)
                if by_second and r.scheduled >= 10**9 and not item["later_start"]:
                    item["later_start"] = chains[j]
            if not item["first_block"]:
                item["first_block"] = chains[j]
            delay = r.finish - rows[i + stride].scheduled
            if delay > item["peak_ns"]:
                item.update(peak_ns=delay, peak_seq=r.seq, peak_start=chains[j])
    groups = {}
    for key, records in samples.items():
        size = len(records)
        sums, high = {}, {}
        for stage, durations in zip(STAGES, zip(*records)):
            sums[stage] = sum(durations)
            high[stage] = sorted(durations)[(size * 99 - 1) // 100]
        groups[key] = dict(count=size, sum_ns=sums, p99_ns=high,
                           late=sum(sum(s) >= 250000 for s in records))
    result = dict(paired=len(rows), lanes=lanes, groups=groups, forwarded=forwarded,
                  gets=gets, gaps=stalls, maintenance=work, switches=switches, clipped=clipped)
    if by_second:
        # Keep the full schedule. Split by scheduled time rather than
        # completion so a stall cannot move requests into a later window.
        rate = stats["plan"]["rate"]
        result["polling"] = polling
        result["windows"] = []
        for begin in range(0, len(rows), rate):
            window = rows[begin:begin + rate]
            delays = sorted(r.finish - r.scheduled for r in window if r.op == "GET")
            count = len(delays)
            result["windows"].append(dict(
                gets=count, late=sum(d >= 250000 for d in delays),
                p99=delays[(99 * count - 1) // 100], elapsed=sum(delays),
                in_window=sum(r.finish <= (begin // rate + 1) * 10**9 for r in window)))
    return stats, result


def load(path):
    row = json.loads((path / "result").read_text())
    check(row["case"] == path.name, "wrong case")
    client, server = [(path / name).read_text() for name in ("client", "server")]
    if "-trace-" in path.name:
        stats, row["trace"] = join(client, server, row["info"]["shards"], require_async=True,
                                   by_second=path.name.startswith(("accept-", "pause-", "work-", "sync-", "probe-")))
        row.update(stats)
    else:
        check("SERVER " not in server and "TRACE_END" not in server and "CLIENT " not in client,
              "unmarked trace")
        for line in client.splitlines():
            name, *fields = line.split()
            if name.startswith("keys="):
                fields.insert(0, name)
                name = "plan"
            check(name not in row, "duplicate client totals")
            row[name] = {k: int(v) for k, v in (f.split("=") for f in fields)}
    return row


def verify_trace(row):
    t, meta = row["trace"], row["info"]
    n, lanes = meta["shards"], t["lanes"]
    check(t["paired"] == 192000 and len(lanes) == 16 and t["maintenance"] >=
          t["switches"] >= meta["checkpoints"] and min(t["gaps"], t["clipped"]) >= 0,
          "trace coverage")
    check(t["gets"] == [o["async_gets"] for o in meta["owners"]], "per-owner GETs")
    # The unmarked preload ran over exactly one connection. Its own shard
    # received no transfers and each other shard received its entire key set.
    forwards = t["forwarded"]
    check(len(forwards) == n and sum(forwards) > 0, "missing transfer counts")
    delta = [o["forwarded"] - f for o, f in zip(meta["owners"], forwards)]
    check(delta.count(0) == 1 and all(d in (0, o["keys"]) for d, o in zip(delta, meta["owners"])),
          "transfer count mismatch")
    groups = t["groups"]
    check(set(groups) == set(BUCKETS), "missing route class")
    check(sum(groups[k]["count"] for k in ("remote_get", "remote_set")) == sum(forwards),
          "forwarded sample totals")
    for op in ("GET", "SET"):
        parts = [groups[tag + op.lower()] for tag in ("local_", "remote_")]
        check(sum(part["count"] for part in parts) == row[op]["samples"], "route sample totals")
        for i, part in enumerate(parts):
            check(0 <= part["late"] <= part["count"] and part["count"] > 0, "sample budget")
            for name in ("sum_ns", "p99_ns"):
                values = part[name]
                check(set(values) == set(STAGES) and min(values.values()) >= 0, "stage accounting")
                if not i:
                    check(not any(values[k] for k in ("post", "inbox", "release", "return")),
                          "unexpected transfer")
        sums = {k: sum(part["sum_ns"][k] for part in parts) for k in STAGES}
        totals = row[op + "_SUM"]
        check(sum(sums.values()) == totals["elapsed_ns"] and
              sums["blocked"] + sums["pacing"] == totals["dispatch_ns"], "elapsed balance")
        if op == "GET":
            check(sums["blocked"] == row["DISPATCH"]["blocked_ns"], "blocked duration")
    for lane in lanes:
        check(0 <= lane["origin"] < n and 0 <= lane["blocking"] < 12000, "lane bounds")
        active = lane["blocking"] > 0
        check(active == bool(lane["first_block"]) == bool(lane["peak_start"]) ==
              (lane["peak_ns"] > 0) == (lane["peak_seq"] is not None), "missing chain")
        for kind in ("first_late", "first_block", "peak_start"):
            event = lane[kind]
            if not event:
                continue
            times = event["ns"]
            check(0 <= event["owner"] < n and 0 <= event["seq"] < 12000 and
                  set(times) == set(STAGES) and min(times.values()) >= 0 and
                  sum(times.values()) == event["elapsed"], "event service times")
            if kind == "first_late":
                check(event["op"] == "GET" and event["elapsed"] >= 250000, "late GET")
            else:
                check(event["op"] in ("GET", "SET") and event["elapsed"] > 500000 and
                      not times["blocked"], "backlog onset")
            for suffix in ("gap", "copy"):
                check(0 <= event["inbox_" + suffix] <= times["inbox"] and
                      0 <= event["return_" + suffix] <= times["return"] and
                      0 <= event["owner_" + suffix] <= event["elapsed"], "bad overlapping intervals")
        if active:
            check(lane["first_block"]["seq"] <= lane["peak_start"]["seq"] <= lane["peak_seq"] < 11999,
                  "backlog ordering")


def verify(row):
    _, width, mix, mode, _, _ = row["case"].split("-")
    n = int(width)
    meta = row["info"]
    plan = dict(keys=4096, value_bytes=8192, clients=16, rate=32000, seconds=6)
    if mix == "hot":
        plan.update(hot_keys=128, hot_percent=90)
    check(row["plan"] == plan and row["checked"] == meta["keys"] == 4096 and
          meta["shards"] == n and meta["durability"] == "durable", "workload or recovery")
    check(meta["read_depth"] == meta["group_sets"] == 8 and
          meta["cache_mib"] == meta["rejected_commands"] == meta["reactor_inbox_depth"] == 0 and
          all(meta[k] == 1 for k in ("async_writes", "async_checkpoint", "defer_mirrors",
                                     "overlap_reads", "work_budgets")), "runtime options")
    owners = meta["owners"]
    check([o["cpu"] for o in owners] == [2, 4, 6, 8][:n] and
          all(not o["inflight"] and o["async_gets"] and o["async_commits"] for o in owners),
          "affinity or owner counters")
    check(sum(o["keys"] for o in owners) == 4096 and
          sum(o["forwarded"] for o in owners) == meta["reactor_forwarded"] and
          sum(o["async_gets"] for o in owners) == row["GET"]["samples"] == 163122 and
          sum(o["async_commits"] for o in owners) + meta["checkpoints"] == meta["commit_generations"]
          and meta["checkpoints"] >= n, "owner totals")
    check(row["SET"]["samples"] == 28878 and 0 < row["LOAD"]["in_window"] <=
          row["LOAD"]["completed"] == 192000 and row["LOAD"]["drain_ns"] >= 0, "arrival schedule")
    for op in ("GET", "SET"):
        total = row[op + "_SUM"]
        check(total["elapsed_ns"] == total["dispatch_ns"] + total["rtt_ns"], "arrival balance")
        check(0 < row[op]["p50_ns"] <= row[op]["p99_ns"] <= row[op]["p999_ns"], "percentiles")
    check((mode == "trace") == ("trace" in row), "trace control")
    if mode == "trace":
        verify_trace(row)


def report(rows):
    check([row["case"] for row in rows] == ORDER, "missing or reordered trials")
    print("| Owners | Mix | Trace | Client CPUs | Pass | GET P99 | SET P99 | Dispatch P99 | RTT P99 | In window | Ops/s |")
    print("|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for row in rows:
        verify(row)
        _, width, mix, mode, cores, repeat = row["case"].split("-")
        g, s = row["GET"], row["SET"]
        vals = [g["p99_ns"], s["p99_ns"], g["dispatch_p99_ns"], g["rtt_p99_ns"]]
        rate = 192000 * 1e9 / (6e9 + row["LOAD"]["drain_ns"])
        print(f"| {width} | {mix} | {mode} | {cores} | {repeat} | " +
              " | ".join(f"{v / 1000:,.1f}" for v in vals) + f" | {row['LOAD']['in_window']:,} | {rate:,.0f} |")
    print()
    print("| Case | Connections per core | Forwarded GETs | Inbox | Owner queue | Data | Return | Send | First blocker | Peak chain start |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---|---|")
    for row in rows:
        if "trace" not in row:
            continue
        t = row["trace"]
        remote = t["groups"]["remote_get"]
        v = remote["p99_ns"]
        lanes = t["lanes"]
        counts = " / ".join(str(sum(l["origin"] == i for l in lanes)) for i in range(len(t["gets"])))
        peak = max(lanes, key=lambda lane: lane["peak_ns"])
        def label(item):
            e = peak[item]
            if not e:
                return "none"
            route = "local" if peak["origin"] == e["owner"] else "remote"
            phase = max(e["ns"], key=e["ns"].get)
            return f"{route} {e['op']} {phase} {e['ns'][phase] / 1000:,.1f}"
        print(f"| {row['case'][6:]} | {counts} | {remote['count']:,} | " +
              " | ".join(f"{v[k]/1000:,.1f}" for k in ("inbox", "queue", "data", "return", "send")) +
              f" | {label('first_block')} | {label('peak_start')} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("source", type=Path, help="directory with trials or verified JSON lines")
    cli.add_argument("--save", type=Path)
    args = cli.parse_args()
    if args.source.is_dir():
        rows = []
        for case in ORDER:
            row = load(args.source / case)
            verify(row)
            rows.append(row)
    else:
        rows = [json.loads(line) for line in args.source.read_text().splitlines()]
    report(rows)
    if args.save:
        with args.save.open("x") as f:
            for row in rows:
                print(json.dumps(row, separators=(",", ":")), file=f)
