# SPDX-License-Identifier: BUSL-1.1
"""Join same-host client arrivals, owner work and circular reclamation intervals."""
import argparse
from bisect import bisect_right
from collections import Counter
from itertools import accumulate
import json
from pathlib import Path

from durable_report import check
from fill_report import RINGS, SPANS, TICKS, read, report, validate
from stall_report import CAUSES, parse, loopback_intervals

TARGET = 250_000
PHASES = ("plan", "source", "drain", "stage", "data", "flush", "descriptor", "final")
PARTS = ("blocked", "dispatch", "before", "queue", "prepare", "read", "encode", "output", "after")


def time_in(intervals):
    # Integrate the number of open intervals. Multiple clients can be queued
    # at once, so a microsecond can contribute several request-microseconds.
    edges = Counter()
    for a, b in intervals:
        if a < b:
            edges[a] += 1
            edges[b] -= 1
    times = sorted(edges)
    depth = list(accumulate(edges[t] for t in times))
    area = list(accumulate(((b-a)*n for a, b, n in zip(times, times[1:], depth)), initial=0))

    def through(t):
        j = bisect_right(times, t) - 1
        return area[j] + (t-times[j])*depth[j] if j >= 0 else 0

    return lambda a, b: through(b) - through(a)


def parts(r, previous, base):
    free = max(previous.finish if previous else 0, r.scheduled)
    end = base + r.finish
    sent = min(r.output, end)
    a = r.submitted or r.ready
    b = r.data or r.ready
    split = dict(blocked=free-r.scheduled, dispatch=r.sent-free,
                 before=r.admitted-base-r.sent, queue=r.issued-r.admitted,
                 prepare=a-r.issued, read=b-a, encode=r.ready-b,
                 output=sent-r.ready, after=end-sent)
    if r.op == "SET":
        split.pop("encode")
        split["data"] = split.pop("read")
        split.update(flush=r.flush-r.data, descriptor=r.descriptor-r.flush, final=r.ready-r.descriptor)
    check(min(split.values()) >= 0 and sum(split.values()) == r.finish-r.scheduled,
          "request partition")
    return split


def slice_rows(server, coalesce=False):
    for _, *row in owner_slices(server, 1, coalesce):
        yield tuple(row)


def owner_slices(server, owners, coalesce=False, *, mixed=False, wide=False):
    check(not wide or coalesce, "wide cleaner requires combined writes")
    maximum = 21 if wide else 12
    count, trailer = 0, None
    previous = [(0, 0, 0, 0)] * owners
    for line in server.splitlines():
        if line.startswith("RECLAIM_END "):
            check(trailer is None, "duplicate cleaner trailer")
            trailer = int(line.split()[1])
        elif line.startswith("RECLAIM "):
            owner, epoch, extra, retired, written, n, *pairs = map(int, line.split()[1:])
            check(0 <= owner < owners, "cleaner owner")
            last_wall, last_cpu, last_epoch, last_extra = previous[owner]
            check(trailer is None and epoch > last_epoch and
                  (extra == 0 or (extra == last_extra+1 <= 16 and epoch == last_epoch+1)),
                  "cleaner order")
            unit = 1 if mixed else 3
            commands = ((written+11)//12 <= n <= min(3 if wide else 2, written//unit) if coalesce
                        else written == 3*n)
            check(0 <= written <= retired <= maximum and written % unit == 0 and commands and
                  retired in range(unit, maximum+1, unit) and len(pairs) == 2*(8+n), "cleaner geometry")
            wall, cpu = pairs[::2], pairs[1::2]
            check(wall[0] > 0 and wall[0] >= last_wall and cpu[0] >= last_cpu and
                  wall == sorted(wall) and cpu == sorted(cpu), "cleaner clocks")
            previous[owner] = wall[-1], cpu[-1], epoch, extra
            count += 1
            yield owner, epoch, extra, retired, written, wall, cpu
    check(count == trailer and count > 0, "missing or truncated cleaner trace")


def detail(row, i, clients, base):
    r = row[i]
    return dict(lane=r.lane, seq=r.seq, op=r.op,
                ns=parts(r, row[i-clients] if i >= clients else None, base))


def inspect(client, server, trial):
    rows, gaps, stats = parse(client, server, capacity=True)
    windows = loopback_intervals(client, rows)
    base = int(next(line.split()[1] for line in client.splitlines()
                    if line.startswith("LOOPBACK_START ")))
    clients = stats["plan"]["clients"]
    late = [i for i, r in enumerate(rows) if r.op == "GET" and r.finish-r.scheduled >= TARGET]
    queued = time_in((rows[i].admitted, rows[i].issued) for i in late)
    gap_time = time_in(gaps)
    durations = Counter(dict.fromkeys(PARTS, 0))
    largest = Counter(dict.fromkeys(PARTS, 0))
    for i in late:
        ns = detail(rows, i, clients, base)["ns"]
        durations.update(ns)
        largest[max(ns, key=ns.get)] += 1

    # Start of the chain on the lane containing the worst scheduled GET.
    worst = max((i for i, r in enumerate(rows) if r.op == "GET"),
                key=lambda i: rows[i].finish-rows[i].scheduled)
    start = worst
    while start >= clients and rows[start-clients].finish > rows[start].scheduled:
        start -= clients

    # The fixture has one writer, no grouping and no TTLs. Every epoch
    # after preload has one timed SET or one reclamation publication.
    writes = sorted((r.issued, r.ready) for r in rows if r.op == "SET")
    check(all(a[1] <= b[0] for a, b in zip(writes, writes[1:])), "concurrent foreground writers")
    fg = sum(queued(a, b) for a, b in writes)
    phase = {k: dict(calls=0, wall=0, cpu=0, peak=0, peak_cpu=0, slow=0, queued=0, gap=0)
             for k in PHASES}
    info = trial["info"]
    count = issued = retired = written = extra = total = 0
    for epoch, more, old, moved, wall, cpu in slice_rows(server, info.get("coalesce_reclaim", False)):
        while issued < len(writes) and writes[issued][1] <= wall[0]:
            issued += 1
        check(issued == len(writes) or writes[issued][0] >= wall[-1],
              "foreground mutation during reclamation")
        count += 1
        check(epoch == 1 + trial["checked"] + count + issued, "cleaner generation")
        # A shutdown can complete a slice started after the INFO snapshot.
        if count > info["checkpoints"]:
            check(issued == len(writes), "early snapshot")
            continue
        retired += old
        written += moved
        extra += int(more > 0)
        total += wall[-1] - wall[0]
        labels = PHASES[:4] + ("data",)*(len(wall)-8) + PHASES[5:]
        for j, k in enumerate(labels):
            a, b = wall[j], wall[j+1]
            dt, used = b-a, cpu[j+1]-cpu[j]
            s = phase[k]
            s["calls"] += 1
            s["wall"] += dt
            s["cpu"] += used
            s["queued"] += queued(a, b)
            s["gap"] += gap_time(a, b)
            s["slow"] += int(dt >= TARGET)
            if dt > s["peak"]:
                s["peak"], s["peak_cpu"] = dt, used
    check(count >= info["checkpoints"], "missing cleaner completions")
    return dict(paired=len(rows), late=len(late), ns=dict(durations), largest=dict(largest),
                intervals=windows["counts"], worst=detail(rows, worst, clients, base),
                onset=detail(rows, start, clients, base), blocked_depth=(worst-start)//clients,
                slices=count, retired=retired, written=written, extra=extra, phases=phase,
                wall=total, foreground=fg, gaps=len(gaps), gap_ns=sum(b-a for a, b in gaps))


def collect(path):
    trial = read(path)
    validate(trial)
    if "-trace-" in path.name or path.name.startswith(("tick-", "pair-")):
        trial["trace"] = inspect((path/"client").read_text(), (path/"server").read_text(), trial)
    else:
        check(not (path/"server").exists(), "unexpected trace in control")
    return trial


def verify(r):
    validate(r)
    check(("trace" in r) == ("-plain-" not in r["case"]), "wrong trial mode")
    if "trace" not in r:
        return
    t, info = r["trace"], r["info"]
    s, queued = t["phases"], t["ns"]["queue"]
    # The first span suite predates the separate CPU option.
    clock = bool(info.get("trace_reclaim_cpu", "-trace-" in r["case"]))
    check(set(t["intervals"]) == set(CAUSES), "interval names")
    check(t["paired"] == r["CAPACITY"]["offered"] and
          0 <= t["late"] == sum(t["largest"].values()) == sum(t["intervals"].values())
          <= r["GET"]["samples"], "paired or late count")
    check(set(t["largest"]) == set(t["ns"]) == set(PARTS) and
          min(*t["ns"].values(), *t["largest"].values(), *t["intervals"].values()) >= 0 and
          t["late"]*TARGET <= sum(t["ns"].values()) <= r["GET_SUM"]["elapsed_ns"] and
          t["ns"]["blocked"] <= r["DISPATCH"]["blocked_ns"] and
          t["ns"]["dispatch"] <= r["DISPATCH"]["other_ns"] and
          sum(t["ns"][k] for k in PARTS[2:]) <= r["GET_SUM"]["rtt_ns"], "late split")
    worst, onset = t["worst"], t["onset"]
    for event in (worst, onset):
        names = set(PARTS)
        if event["op"] == "SET":
            names = names - {"read", "encode"} | {"data", "flush", "descriptor", "final"}
        check(event["op"] in ("GET", "SET", "REFUSED") and set(event["ns"]) == names and
              min(event["ns"].values()) >= 0, "chain times")
    check(worst["op"] == "GET" and 1 <= worst["lane"] == onset["lane"] <= r["plan"]["clients"]
          and 0 <= onset["seq"] <= worst["seq"] < t["paired"]//r["plan"]["clients"] and
          0 <= t["blocked_depth"] == worst["seq"] - onset["seq"]
          and not onset["ns"]["blocked"] and
          sum(worst["ns"].values()) == r["GET"]["max_ns"], "worst chain")
    check(t["slices"] >= info["checkpoints"] and t["written"] == info["ring_relocated_pages"]
          and t["retired"] == info["checkpoint_retired_pages"] and
          t["extra"] == info["ring_extra_slices"], "publication accounting")
    check(set(s) == set(PHASES) and
          sum(m["wall"] for m in s.values()) == t["wall"] and
          0 < t["wall"] <= r["elapsed_ns"] and
          bool(sum(m["cpu"] for m in s.values())) == clock and
          sum(m["cpu"] for m in s.values()) <= t["wall"]*1.01 and
          0 <= sum(m["gap"] for m in s.values()) <= t["gap_ns"] and
          t["gap_ns"] >= t["gaps"]*TARGET >= 0 and 0 <= t["foreground"] and
          t["foreground"] + sum(m["queued"] for m in s.values()) <= queued, "phase coverage")
    commands = info.get("ring_async_writes", info["ring_async_extents"])
    for k, m in s.items():
        check(min(m.values()) >= 0 and
              m["calls"] == (commands if k == "data" else info["checkpoints"])
              and m["slow"] <= m["calls"] and m["slow"]*TARGET <= m["wall"] and
              bool(m["slow"]) == (m["peak"] >= TARGET) and
              m["peak_cpu"] <= m["cpu"] and m["peak"] <= m["wall"] and
              m["gap"] <= m["wall"] and m["queued"] <= r["plan"]["clients"]*m["wall"],
              "phase totals")


def tables(rows):
    for r in rows:
        verify(r)
    suite = rows[0]["case"].split("-")[0]
    report(rows, {"tick": TICKS, "pair": RINGS["pair"], "span": SPANS}[suite])
    traced = [(r["case"][10:], r["trace"]) for r in rows if "trace" in r]
    print()
    print("| Case | Late GETs | Prior reply | Other dispatch | To admission | Queue | Prepare | Read | Encode | Output | Return |")
    print("|---|" + "---:|"*10)
    for name, t in traced:
        print(f"| {name} | {t['late']:,} | " +
              " | ".join(f"{t['largest'][k]:,}" for k in PARTS) + " |")
    print()
    print("| Case | Late queue ms | Cleaner ms | Foreground SET ms | Other ms | Worst GET ms | Earlier replies | First command | Largest interval |")
    print("|---|" + "---:|"*6 + "---|---|")
    for name, t in traced:
        q, fg = t["ns"]["queue"], t["foreground"]
        gc = sum(m["queued"] for m in t["phases"].values())
        longest = sum(t["worst"]["ns"].values())
        onset = t["onset"]
        print(f"| {name} | {q/1e6:,.1f} | {gc/1e6:,.1f} | {fg/1e6:,.1f} | {(q-gc-fg)/1e6:,.1f} | "
              f"{longest/1e6:,.1f} | {t['blocked_depth']:,} | {onset['op']} | "
              f"{max(onset['ns'], key=onset['ns'].get)} |")
    if suite == "pair":
        for variant in ("split", "join"):
            print(f"\n#### {variant.title()} relocation commands")
            stages([t for name, t in traced if f"-{variant}-" in name], False)
        return
    for cpu in (True, False):
        group = [t for name, t in traced if ("-wall-" not in name) == cpu]
        if group:
            stages(group, cpu)


def stages(group, cpu):
    print()
    print("| Stage | Calls | Wall ms | Owner CPU ms | At least 250 µs | Max µs | CPU at max µs | Queue overlap ms | Poll gap overlap ms |")
    print("|---|" + "---:|"*8)
    for k in PHASES:
        samples = [t["phases"][k] for t in group]
        totals = Counter()
        for sample in samples:
            totals.update(sample)
        m = max(samples, key=lambda x: x["peak"])
        used = f"{totals['cpu']/1e6:,.1f}" if cpu else "–"
        peak = f"{m['peak_cpu']/1e3:,.1f}" if cpu else "–"
        print(f"| {k} | {totals['calls']:,} | {totals['wall']/1e6:,.1f} | "
              f"{used} | {totals['slow']:,} | {m['peak']/1e3:,.1f} | "
              f"{peak} | {totals['queued']/1e6:,.1f} | {totals['gap']/1e6:,.1f} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("input", type=Path)
    cli.add_argument("--save", type=Path)
    mode = cli.add_mutually_exclusive_group()
    mode.add_argument("--pair", action="store_true", help="compare split and combined writes")
    mode.add_argument("--tick", action="store_true", help="compare wall and CPU stamps")
    args = cli.parse_args()
    order = RINGS["pair"] if args.pair else TICKS if args.tick else SPANS
    rows = ([collect(args.input / name) for name in order] if args.input.is_dir()
            else [json.loads(line) for line in args.input.read_text().splitlines()])
    if args.pair or args.tick:
        check([r["case"] for r in rows] == order, "reclamation experiment mismatch")
    tables(rows)
    if args.save:
        with args.save.open("x") as f:
            for row in rows:
                print(json.dumps(row, separators=(",", ":")), file=f)
