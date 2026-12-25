# SPDX-License-Identifier: BUSL-1.1
"""Match a spare Linux CPU and independent host wakeups to client and owner stalls."""
import argparse
from bisect import bisect_left, bisect_right
from hashlib import sha256
import json
from pathlib import Path

from durable_report import check
import worker_report as workers

ORDER = ((2, True), (2, False), (5, False), (5, True))


def clocks(samples):
    # Every guest mark must fall inside its host exchange. Propagate
    # feasible host intervals at rate ratios [0.95, 1.05] without rounding.
    check(samples, "missing echoes")
    lower, upper = samples[0][0]*100, samples[0][2]*100
    prev, done = samples[0][1], samples[0][0]
    for i, (sent, mark, received) in enumerate(samples):
        delta = mark-prev
        check(done <= sent < received and (delta > 0 or i == 0), "echo order")
        lower = max(lower + 95*delta, sent*100)
        upper = min(upper + 105*delta, received*100)
        check(lower <= upper, "echo clocks incompatible with rate allowance")
        prev, done = mark, received


def ceiling(delta):
    return (delta*(105 if delta >= 0 else 95)+99)//100


def measure(start, end, samples, ticks):
    clocks(samples)
    check(samples[0][1] < start < end < samples[-1][1], "incomplete echo coverage")
    check(all(a < b for a, b in zip(ticks, ticks[1:])) and
          all(any(p < t < q for p, _, q in samples) for t in ticks), "unbracketed host wakeup")
    # Guest markers are in the same clock domain as the six threads.
    # No cross-clock assumption is needed to place them or to count
    # the complete host turnarounds between consecutive markers.
    marks = [g for _, g, _ in samples if start < g < end]
    gaps = [b-a for a, b in zip([start, *marks], [*marks, end])]
    # For host wakeups, count only the interior that remains certain
    # allowing 5% rate variation in either direction and arbitrary offset.
    latest_start = min(q + ceiling(start-g) for _, g, q in samples)
    earliest_end = max(p - ceiling(g-end) for p, g, _ in samples)
    wake = sorted(t for t in [*ticks, *(x for p, _, q in samples for x in (p, q))]
                  if latest_start < t < earliest_end)
    return dict(guest=len(marks), turns=max(0, len(marks)-1), silent_ns=max(gaps),
                host=len(wake), host_span_ns=wake[-1]-wake[0] if wake else 0)


def join(progress, origin, raw):
    return join_intervals(progress["common"], origin, raw, progress["sha256"],
                          min(w["first"] for w in progress["workers"]),
                          max(w["last"] for w in progress["workers"]))


def join_intervals(intervals, origin, raw, digest, first_required, last_required):
    source = json.loads(raw)
    samples = source["samples"]
    clocks(samples)
    anchor = samples[0][0]
    samples = [(a-anchor, g-origin, b-anchor) for a, g, b in samples]
    marks = [g for _, g, _ in samples]
    ticks = [t-anchor for t in source["ticks"]]
    check(ticks == sorted(set(ticks)) and marks[0] < first_required and marks[-1] > last_required,
          "incomplete host trace")
    events = []
    for a, b in intervals:
        first = max(0, bisect_left(marks, a)-3)
        last = min(len(samples), bisect_right(marks, b)+3)
        subset = samples[first:last]
        wakes = ticks[bisect_right(ticks, subset[0][0]):bisect_left(ticks, subset[-1][2])]
        events.append(dict(first=first, samples=subset, ticks=wakes,
                           stats=measure(a, b, subset, wakes)))
    return dict(sha256=sha256(raw).hexdigest(), worker_sha256=digest,
                exchanges=len(samples), events=events)


def collect(folder):
    item = workers.collect(folder)
    path = folder/"host.json"
    if path.exists():
        root = folder/item["row"]["case"]
        with (root/"client").open("rb") as f:
            start = next(line for line in f if line.startswith(b"CLIENT "))
        with (root/"client-io.bin").open("rb") as f:
            client = workers.endpoints.CLIENT
            origin = client.unpack(f.read(client.size))[1]-int(start.split()[5])
        item["host"] = join(item["progress"], origin, path.read_bytes())
    return item


def verify(item, trial, enabled):
    check(("host" in item) == enabled and item["row"]["cache_trial"] == trial and
          "progress" in item, "unexpected host trial")
    workers.endpoints.verify(item)
    workers.verify_detail(item)
    progress = item["progress"]
    if not enabled:
        return
    host = item["host"]
    verify_intervals(progress["common"], host, progress["sha256"])


def verify_intervals(intervals, host, digest):
    check(host["worker_sha256"] == digest and len(bytes.fromhex(host["sha256"])) == 32
          and len(host["events"]) == len(intervals), "changed host or worker recording")
    seen = {}
    for (a, b), e in zip(intervals, host["events"], strict=True):
        check(0 <= e["first"] <= host["exchanges"]-len(e["samples"]), "echo indices")
        for i, s in enumerate(e["samples"], e["first"]):
            check(seen.setdefault(i, s) == s, "inconsistent shared echo")
        check(e["stats"] == measure(a, b, e["samples"], e["ticks"]), "incorrect progress")
    if seen:
        clocks([seen[i] for i in sorted(seen)])


def report(items):
    check(len(items) == 4 and len({i["row"]["digest"] for i in items}) == 1, "unmatched trials")
    print("| Run | Host probe | GET p99 ms | RTT p99 µs | Joint intervals | No server milestone | "
          "Spare CPU active | Host active at 5% | Longest joint ms |")
    print("|---:|---|---:|---:|---:|---:|---:|---:|---:|")
    for n, (item, (trial, enabled)) in enumerate(zip(items, ORDER, strict=True), 1):
        verify(item, trial, enabled)
        r, p = item["row"], item["progress"]
        peak = max((b-a for a, b in p["common"]), default=0)
        quiet = sum(not any(m.values()) for m in p["milestones"])
        extra = "— | —"
        if enabled:
            stats = [e["stats"] for e in item["host"]["events"]]
            extra = f'{sum(s["guest"] > 0 for s in stats)} | {sum(s["host"] > 0 for s in stats)}'
        print(f'| {n} | {"On" if enabled else "Off"} | {r["GET"]["p99_ns"]/1e6:,.2f} | '
              f'{r["GET"]["rtt_p99_ns"]/1000:,.1f} | {len(p["common"])} | {quiet} | '
              f'{extra} | {peak/1e6:.3f} |')
    print()
    print("| Run | Exchanges | At least two guest marks | No guest mark but host active | "
          "Quiet server and active guest | Longest joint interval without a guest mark ms | Host activity span there ms |")
    print("|---:|" + "---:|"*6)
    for n, item in enumerate(items, 1):
        if "host" not in item:
            continue
        data = item["host"]
        stats = [e["stats"] for e in data["events"]]
        quiet = sum(not any(m.values()) and s["guest"] > 0
                    for m, s in zip(item["progress"]["milestones"], stats, strict=True))
        outside = sum(s["guest"] == 0 and s["host"] > 0 for s in stats)
        # Compare host and guest progress across the same entire interval.
        silent = [i for i, s in enumerate(stats) if not s["guest"]]
        values = "— | —"
        if silent:
            longest = max((stats[i] for i in silent), key=lambda s: s["silent_ns"])
            values = f'{longest["silent_ns"]/1e6:.3f} | {longest["host_span_ns"]/1e6:.3f}'
        print(f'| {n} | {data["exchanges"]:,} | {sum(s["turns"] > 0 for s in stats)} | '
              f'{outside} | {quiet} | {values} |')
    print()
    print("| Run | Reads ≥47.186 ms | At least 80% waiting | No guest mark, quiet server, host active | "
          "Host events in longest joint interval |")
    print("|---:|" + "---:|"*4)
    for n, item in enumerate(items, 1):
        slow = item["endpoints"]["original"]
        p = item["progress"]
        columns = "— | —"
        if "host" in item and p["common"]:
            samples = [e["stats"] for e in item["host"]["events"]]
            quiet = sum(not any(m.values()) and not s["guest"] and s["host"] > 0
                        for m, s in zip(p["milestones"], samples, strict=True))
            peak = max(range(len(samples)), key=lambda j: p["common"][j][1]-p["common"][j][0])
            columns = f'{quiet} | {samples[peak]["host"]}'
        print(f'| {n} | {slow["count"]:,} | {slow["dominated"]:,} | {columns} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path, nargs="+")
    source.add_argument("--results", type=Path)
    args = cli.parse_args()
    if args.collect:
        for folder in args.collect:
            print(json.dumps(collect(folder), separators=(",", ":")), flush=True)
    else:
        report([json.loads(line) for line in args.results.read_text().splitlines()])
