# SPDX-License-Identifier: BUSL-1.1
"""Read the optional one-core SPDK target trace after a clean target exit."""
import json
from pathlib import Path
import struct
import sys

from durable_report import check
from owner_watch import LIMIT, validate as validate_owners

THRESHOLD = 250_000
HEADER = struct.Struct("=8Q")
GAP = struct.Struct("=3Q")
MAX_EVENTS = 262144
TRACE = Path("/dev/shm/tower-target")
ORIGIN = Path("/dev/shm/tower-origin")


def mark_origin(origin):
    with ORIGIN.open("x") as f:
        print(origin, file=f)


def validate(trace, duration):
    check(set(trace) == {"first", "last", "visits", "cpu", "threshold", "gaps"} and
          trace["cpu"] == 1 and trace["threshold"] == THRESHOLD and
          trace["first"] <= 0 < duration <= trace["last"] and
          len(trace["gaps"]) <= MAX_EVENTS and trace["visits"] > len(trace["gaps"]),
          "incomplete target coverage")
    previous = trace["first"]
    for a, b, cpu in trace["gaps"]:
        check(previous <= a < duration and 0 < b <= trace["last"] and b-a >= THRESHOLD
              and cpu >= 0, "invalid target interval")
        previous = b


def decode(raw, origin, duration):
    check(len(raw) >= HEADER.size, "short target header")
    version, threshold, first, last, visits, count, lost, cpu = HEADER.unpack_from(raw)
    check(version == 1 and not lost and 0 < first <= origin and count <= MAX_EVENTS
          and visits >= count and len(raw) == HEADER.size + count * GAP.size,
          "invalid or overflowed target recording")
    gaps = []
    previous = first
    for a, b, bound in GAP.iter_unpack(raw[HEADER.size:]):
        check(previous <= a < b <= last and b-a >= threshold, "malformed target gap")
        if a < origin + duration and b > origin:
            gaps.append([a-origin, b-origin, bound])
        previous = b
    trace = dict(first=first-origin, last=last-origin, visits=visits, cpu=cpu,
                 threshold=threshold, gaps=gaps)
    validate(trace, duration)
    return trace


def calibration(row):
    trace = row["target_watch"]
    begin, resume, duration = row["stop"], row["resume"], row["duration"]
    validate(trace, duration)
    validate_owners(row["owner_watch"], 1, duration)
    check(0 < begin < resume < duration and resume-begin >= 150_000_000, "missing controlled stop")
    check(any(min(resume, b)-max(a, begin) >= 130_000_000 and cpu*4 < b-a
              for a, b, cpu in trace["gaps"]), "missed target stop")
    first, second = [e for e in row["owner_watch"][0]["io"] if e[0] == "R"]
    check(first[2] - first[1] >= 99_000_000 and first[2] <= second[1] < begin < resume < second[2]
          and min(first[3], second[3]) > 100 and max(first[5], second[5]) < 90_000_000,
          "server stopped or target delay absent")


def finish(folder):
    # The target has terminated. Only relative times leave this container.
    row = json.loads((folder/"before-target-stop").read_text())
    control = folder.name == "progress-cal-targetwatch"
    duration = row["duration"] if control else 300_000_000_000 + row["LOAD"]["drain_ns"]
    if "arrays" in row:
        from mget_report import watch_duration
        duration = watch_duration(row["arrays"], row["LOAD"]["drain_ns"])
    row["target_watch"] = decode(TRACE.read_bytes(), int(ORIGIN.read_text()), duration)
    if control:
        calibration(row)
    else:
        check(row["case"] == folder.name and "owner_watch" in row, "wrong target fixture")
    with (folder/"verified").open("x") as f:
        print(json.dumps(row, separators=(",", ":")), file=f)
    if "arrays" in row:
        # The next isolated RAM target in this container also uses exclusive creation.
        TRACE.unlink()
        ORIGIN.unlink()
    print("verified target poller", folder.name, len(row["target_watch"]["gaps"]), "intervals")


def overlap_test(group, minimum):
    from pulse_report import overlaps
    spans = [(a, b) for a, b in group if b-a >= minimum]
    starts = [a for a, _ in spans]
    return lambda a, b: overlaps(starts, spans, a, b, minimum)


def associate(trace, owners, exchanges, client, duration):
    from pulse_report import intersect
    # Use the same time range for command and request overlaps. The final
    # drain is checked for coverage but excluded from this breakdown.
    gaps = [(max(a, 0), min(b, duration)) for a, b, _ in trace["gaps"]]
    any_gap = overlap_test(gaps, THRESHOLD)
    long_gap = overlap_test(gaps, LIMIT)
    all_owners = [(0, duration)]
    for owner in owners:
        all_owners = intersect(all_owners, [(a, b) for _, a, b, _ in owner["phases"]])
    simultaneous = intersect(intersect(all_owners, client), gaps)
    commands = {mode: [0, 0, 0] for mode in ("Below 5 ms", "At least 5 ms")}
    for owner in owners:
        for _, a, b, _, _, gap in owner["io"]:
            counts = commands["Below 5 ms" if gap < LIMIT else "At least 5 ms"]
            counts[0] += 1
            counts[1] += any_gap(a, b)
            counts[2] += long_gap(a, b)
    groups = {k: [0, 0, 0] for k in ("At least 5 ms", "250 µs to under 5 ms", "Under 250 µs")}
    for _, _, sent, end, _, reads, wait in exchanges:
        key = ("At least 5 ms" if long_gap(sent, end) else
               "250 µs to under 5 ms" if any_gap(sent, end) else "Under 250 µs")
        totals = groups[key]
        totals[0] += 1
        totals[1] += reads
        totals[2] += wait
    return simultaneous, commands, groups


def clock_counts(trace, shared, phase, duration):
    from pulse_report import MINUTE, SECOND
    # Compare start phases with the preselected client control band.
    # Count each interval once, irrespective of how many seconds it spans.
    for title, spans in (("Target", trace["gaps"]), ("All eight threads", shared)):
        counts = [0] * 60
        for a, b, *_ in spans:
            if 0 <= a < duration and b-a >= LIMIT:
                counts[((phase+a) % MINUTE) // SECOND] += 1
        yield title, sum(counts), counts[13], max(counts[:13] + counts[14:])


def report(row):
    from pulse_report import analyze, backlog_floor, SECOND
    trace = row["target_watch"]
    _, _, client, _ = analyze(row)
    duration = row["plan"]["seconds"] * SECOND
    simultaneous, commands, groups = associate(trace, row["owner_watch"], row["WATCH"]["exchanges"],
                                               client, duration)
    print()
    peak, when = backlog_floor(row["plan"], row["WATCH"]["exchanges"], row["windows"])
    print("| Reporter CPU | Largest boundary sample | Peak backlog at least | Time of bound (s) |")
    print("|---|---:|---:|---:|")
    print(f'| {row["plan"].get("report_cpu", "Shared")} | {max(w["backlog"] for w in row["windows"]):,} | '
          f'{peak:,} | {when/1e9:.6f} |')
    print()
    print("| Target gap | Intervals | Low CPU | Total ms | Longest ms |")
    print("|---|---:|---:|---:|---:|")
    for title, floor, ceiling in (("250 µs to under 5 ms", THRESHOLD, LIMIT), ("At least 5 ms", LIMIT, None)):
        events = [(b-a, cpu) for a, b, cpu in trace["gaps"]
                  if b-a >= floor and (ceiling is None or b-a < ceiling)]
        lengths = [ns for ns, cpu in events]
        print(f"| {title} | {len(events):,} | {sum(cpu*10 <= ns for ns, cpu in events):,} | "
              f"{sum(lengths)/1e6:,.3f} | {max(lengths, default=0)/1e6:,.3f} |")
    lengths = [b-a for a, b in simultaneous]
    print(f"| All eight threads | {len(lengths):,} | — | {sum(lengths)/1e6:,.3f} | {max(lengths, default=0)/1e6:,.3f} |")
    print()
    print("| Gaps ≥5 ms | Starts | In second 13 | Most starts in another second |")
    print("|---|---:|---:|---:|")
    for title, count, hits, other in clock_counts(trace, simultaneous, row["WATCH"]["phase_ns"], duration):
        print(f"| {title} | {count:,} | {hits:,} | {other:,} |")
    print()
    print("| Longest owner check gap | Slow NVMe commands | Target overlap ≥250 µs | Target overlap ≥5 ms |")
    print("|---|---:|---:|---:|")
    for label, (total, any_gap, long_gap) in commands.items():
        print(f"| {label} | {total:,} | {any_gap:,} | {long_gap:,} |")
    print()
    print("| Longest target overlap after send | Slow exchanges | Late GETs behind them | Wait (s) |")
    print("|---|---:|---:|---:|")
    for label, (total, reads, wait) in groups.items():
        print(f"| {label} | {total:,} | {reads:,} | {wait/1e9:,.3f} |")


if __name__ == "__main__":
    finish(Path(sys.argv[1]))
