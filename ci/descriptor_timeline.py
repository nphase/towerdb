# SPDX-License-Identifier: BUSL-1.1
"""Check descriptor delays against the uncompressed four-owner virtual SSD timeline."""
import argparse
from bisect import bisect_left
from hashlib import sha256
from heapq import nlargest
import json
from pathlib import Path

from descriptor_load import calendar
from cycle_report import timeline_order, validate
from descriptor_pulses import (CLASSES_SIZE, LENGTH, PLAN_SIZE, PUBLICATION, PULSE, ROUNDS,
                               TIMING, client, verify_client)
from durable_report import check
from expiry_decisions import ROW
from publication_classes import check_decisions, decisions, owner_publications
from write_order import ORIGINAL


def observe(row, raw, pulses):
    """Find the first eligible descriptor independently in each original interval."""
    check(len(raw) == CLASSES_SIZE and len(pulses) == PLAN_SIZE, "bad recording size")
    source = calendar(row["case"])
    owners = [owner_publications(row, raw, owner, info)
              for owner, info in enumerate(row["info"]["owners"])]
    origin = min(prefix[2999][3] for _, prefix in owners)
    start = row["start_ns"]
    trace = PULSE.iter_unpack(pulses)
    intervals, results = [], []
    for (records, prefix), windows in zip(owners, source["windows"], strict=True):
        times = [p[3]-origin for p in prefix]
        check(times[-1] >= 8*10**9, "incomplete coverage")
        counts = [0]*3
        requested, extra, longest = 0, 0, 0
        seen = set()
        for a, b in windows:
            index = bisect_left(times, a)
            t = times[index]
            entry = next(trace)
            if t >= b:
                check(not any(entry), "hold in empty interval")
                continue
            p = prefix[index]
            check(entry == (origin, index+1, p[3], b-t, p[4]) and
                  p[4] >= origin+b and p[5] >= p[4], "incorrect timed hold or missing barrier")
            seen.add(index)
            intervals.append((p[3]-start, p[4]-start))
            counts[p[0]-1] += 1
            requested += b-t
            late = p[4]-origin-b
            longest = max(longest, late)
            extra += late
        for _ in range(len(windows), ROUNDS*LENGTH):
            check(not any(next(trace)), "unexpected hold after source intervals")
        check(seen == {i for i, p in enumerate(records) if p[3] != p[4]}, "unaccounted hold")
        results.append(dict(trigger=times[2999], counts=counts, requested_ns=requested,
                            extra_ns=extra, max_extra_ns=longest))
    return dict(origin=origin-start, owners=results, requested_ns=sum(r["requested_ns"] for r in results),
                trace=sha256(pulses).hexdigest(), publications=sha256(raw).hexdigest()), intervals


def after_replay(row, raw, timing, samples):
    """Check for a new backlog after all imposed holds and preserved time gaps."""
    until = row["holds"]["origin"]+ROUNDS*10**9
    trace = list(TIMING.iter_unpack(timing[8:]))
    late = [j for j, (_, end, _, _) in enumerate(trace) if j*62500 >= until and
            (j%20+j//20)%20 not in (0, 7, 14) and end-j*62500 >= ORIGINAL]
    if not late:
        return dict(n=0)
    # The latest fresh command per connection before the first slow GET.
    # Preserve missing boundaries if the queue carried over from replay.
    caught = []
    for lane in range(20):
        j = next((j for j in reversed(range(lane+20, late[0], 20))
                  if trace[j-20][1] <= j*62500 and j*62500 >= until), None)
        if j is not None:
            caught.append([j, trace[j-20][1]])
    left = min([j*62500 for j, _ in caught], default=until) if len(caught) == 20 else until
    right = max(trace[j][1] for j in late)
    start = row["start_ns"]
    last = max((p[4]-start for p in PUBLICATION.iter_unpack(raw) if p[4] > p[3]), default=0)
    # Include every recorded request phase, descriptor observation, release,
    # final flush and both endpoints of the longest client check gap.
    phases = {x[1]*20+x[0]-1: x for x in ROW.iter_unpack(samples)}
    times = [ts-start for x in phases.values() for ts in x[5:21] if left <= ts-start <= right]
    times.extend(ts-start for p in PUBLICATION.iter_unpack(raw) for ts in p[3:] if left <= ts-start <= right)
    times.extend(ts for a, b, c, d in trace for ts in (a, b, c-d, c) if left <= ts <= right)
    times.sort()
    breaks = nlargest(3, ((b-a, a, b) for a, b in zip(times, times[1:]) if b > a))
    gaps = []
    for _, a, b in breaks:
        pending = []
        for j, (sent, end, stop, ns) in enumerate(trace):
            if sent <= a < b <= end:
                x = phases[j]
                stage = sum(x[k] <= start+a for k in (5, 6, 11, 12))
                pending.append([j, x[4], stage, sent, end, stop-ns, stop])
        gaps.append(dict(start=a, end=b, pending=pending))
    return dict(n=len(late), prior=sum(trace[j-20][1]-j*62500 >= ORIGINAL for j in late),
                first=late[0], last=late[-1], released=last, caught=caught, gaps=gaps)


def check_after(row):
    post = row["after"]
    outside = row["client"]["windows"][-1]
    check(0 <= post["n"] <= outside["extreme"], "unexpected later GETs")
    if not post["n"]:
        return
    until = row["holds"]["origin"]+ROUNDS*10**9
    check(until <= post["first"]*62500 <= post["last"]*62500 < 12*10**9 and
          post["n"] <= post["last"]-post["first"]+1 and
          0 <= post["prior"] <= min(post["n"], outside["prior"]) and
          0 <= post["released"] <= until+max(o["max_extra_ns"] for o in row["holds"]["owners"]),
          "invalid post-replay counts")
    lanes = set()
    for j, previous in post["caught"]:
        check(until <= j*62500 and (j-20)*62500 < previous <= j*62500 and
              j < post["first"] and j%20 not in lanes, "invalid catch-up")
        lanes.add(j%20)
    length = 1 << 64
    for gap in post["gaps"]:
        a, b = gap["start"], gap["end"]
        check(until <= a < b and b-a <= length, "invalid pause")
        length = b-a
        lanes = set()
        for j, owner, stage, sent, end, x, y in gap["pending"]:
            check(0 <= j < 192000 and 0 <= owner < 4 and 0 <= stage <= 4 and
                  j*62500 <= sent <= a < b <= end and sent <= x < y <= end and
                  (x <= a or x >= b) and (y <= a or y >= b) and j%20 not in lanes,
                  "inconsistent pending request")
            lanes.add(j%20)


def verify(row):
    validate(row)
    data = row["holds"]
    source = calendar(row["case"])
    check(0 < data["origin"] < 4*10**9 and len(data["owners"]) == 4 and
          all(len(bytes.fromhex(data[k])) == 32 for k in ("trace", "publications")) and
          min(o["trigger"] for o in data["owners"]) == 0, "invalid calendar recording")
    for result, windows in zip(data["owners"], source["windows"], strict=True):
        counts = result["counts"]
        n = sum(counts)
        maximum = sum(sorted((b-a for a, b in windows), reverse=True)[:n])
        check(len(counts) == 3 and min(counts) >= 0 and n <= len(windows) and
              n <= result["requested_ns"] <= maximum and
              0 <= result["max_extra_ns"] <= result["extra_ns"] <= n*result["max_extra_ns"],
              "impossible hold totals")
    check(data["requested_ns"] == sum(o["requested_ns"] for o in data["owners"]), "hold budget mismatch")
    verify_client(row, bool(data["requested_ns"]))
    check_decisions(row)
    check_after(row)
    replay = row["decisions"]["budget"]
    check(all(replay[k] == row["client"]["during"][k] for k in ("n", "extreme", "prior", "p99_ns")),
          "replay differs from full measurement")


def collect(path):
    row = json.loads((path/"verified").read_text())
    check(row["case"] == path.name, "wrong case")
    raw = (path/"classes.bin").read_bytes()
    timing = (path/"timings.bin").read_bytes()
    row["holds"], intervals = observe(row, raw, (path/"pulses.bin").read_bytes())
    row["client"] = client(row, timing, row["holds"]["origin"], intervals)
    samples = (path/"expiry.bin").read_bytes()
    row["decisions"] = decisions(row, samples, timing, raw)
    row["after"] = after_replay(row, raw, timing, samples)
    verify(row)
    return row


def verify_all(rows):
    check([r["case"] for r in rows] == timeline_order(), "missing or reordered timeline")
    for r in rows:
        verify(r)


def table(rows):
    yield "| Source | Pass | Matched | Requested ms | Overrun ms | Full p99 ms | Eight seconds p99 ms | ≥47.186 ms | Prior wait ≥47.186 ms |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|---:|"
    for r in rows:
        earlier = calendar(r["case"])
        name = earlier["run"] or "None"
        owners = r["holds"]["owners"]
        n = sum(sum(o["counts"]) for o in owners)
        actual = r["holds"]["requested_ns"]/1e6
        extra = sum(o["extra_ns"] for o in owners)/1e6
        full, window = r["GET"], r["client"]["during"]
        yield (f"| {name} | {r['case'][-1]} | {n:,} | {actual:.3f} | {extra:.3f} | "
               f"{full['p99_ns']/1e6:.3f} | {window['p99_ns']/1e6:.3f} | "
               f"{window['extreme']:,} | {window['prior']:,} |")


def replays(rows):
    yield "| Source | Pass | Observed | Earlier | Own | Both | Zero SET RTT | Worst GET in 12 s |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|"
    for r in rows:
        name = calendar(r["case"])["run"] or "None"
        sims = r["decisions"]["replay"]
        values = [sims[k]["p99_ns"] for k in ("observed", "prior", "own", "both", "instant_set")]
        yield (f"| {name} | {r['case'][-1]} | " + " | ".join(f"{n/1e6:.3f}" for n in values) +
               f" | {r['GET']['max_ns']/1e6:.3f} |")


def inputs():
    yield "| Source | Descriptor pages | Start s | Windows | Duration ms |"
    yield "|---|---:|---:|---:|---:|"
    for case in timeline_order()[1:7]:
        source = calendar(case)
        slots = [b-a for g in source["windows"] for a, b in g]
        yield (f"| {source['run']} | {source['pages']} | {source['offset']//10**9} | "
               f"{len(slots):,} | {sum(slots)/1e6:.3f} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path)
    source.add_argument("--results", type=Path)
    args = cli.parse_args()
    runs = ([collect(args.collect/case) for case in timeline_order()] if args.collect
            else list(map(json.loads, args.results.read_text().splitlines())))
    verify_all(runs)
    if args.collect:
        for record in runs:
            print(json.dumps(record, separators=(",", ":")))
    else:
        print("\n".join(inputs()))
        print()
        print("\n".join(table(runs)))
        print()
        print("\n".join(replays(runs)))
