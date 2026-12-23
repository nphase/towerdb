# SPDX-License-Identifier: BUSL-1.1
"""Match recorded write completions to foreground and maintenance work on each owner."""
from bisect import bisect_left
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import sys

from durable_report import check
from owner_watch import snapshot
from pcie_trace import REQUEST


def classify(groups, events, slices, begin, stop):
    pubs = sorted((data, min(g), flush, desc, ready, len(g))
                  for (data, flush, desc, ready), g in groups.items())
    check(all(a[4] <= b[1] for a, b in zip(pubs, pubs[1:])), "overlapping publications")
    ends = [p[4] for p in pubs]
    maintained = [times[-1] for _, times in slices]
    for kind, start, end, *_ in events:
        check(kind in ("B", "D") and start < end, "invalid command")
        if end <= begin or start >= stop:
            continue
        # Submit is stamped after the first write is sent. Match the
        # callback to the same owner's interval before advancing stages.
        i = bisect_left(ends, end)
        j = bisect_left(maintained, end)
        foreground = i < len(pubs) and pubs[i][1] <= end
        background = j < len(slices) and slices[j][0] != "X" and slices[j][1][2] <= start
        check(foreground != background, "ambiguous or missing publication")
        if foreground:
            data, _, flush, desc, _, size = pubs[i]
            check((not i or ends[i-1] <= start) and
                  (end <= data if kind == "B" else data <= start and flush <= end <= desc),
                  "wrong SET publication stage")
            source = "group" if size > 1 else "single"
        else:
            source = {"C": "clean", "E": "expiry"}[slices[j][0]]
        yield source + ("_data" if kind == "B" else "_descriptor"), start, end


def queued_at_start(raw, starts):
    """Count admitted requests awaiting issue on the destination owner."""
    deltas = [[0] * (len(times)+1) for times in starts]
    if any(starts):
        for q in REQUEST.iter_unpack(raw):
            times, diff = starts[q[4]], deltas[q[4]]
            check(q[5] <= q[6], "issue before admission")
            diff[bisect_left(times, q[5])] += 1
            diff[bisect_left(times, q[6])] -= 1
    queues = []
    for diff in deltas:
        depth, counts = 0, []
        for n in diff:
            depth += n
            check(0 <= depth <= 20, "invalid queue estimate")
            counts.append(depth)
        check(not depth, "unmatched interval")
        queues.append(counts[:-1])
    return queues


def summarize(item, raw, watch):
    row, trace = item["row"], item["tcp"]
    check(sha256(raw).hexdigest() == trace["trace_sha256"] and len(raw) == REQUEST.size * trace["requests"],
          "different request recording")
    owners = row["info"]["owners"]
    commits = [{} for _ in owners]
    origin, stop = 2**64, 0
    for q in REQUEST.iter_unpack(raw):
        origin = min(origin, q[5])
        stop = max(stop, q[12])
        if q[2] != 2:
            continue
        _, _, _, _, owner, _, issued, submit, data, flush, desc, ready = q[:12]
        check(0 < issued <= submit <= data <= flush <= desc <= ready, "invalid SET interval")
        # One owner serializes publications. All members share all four
        # completions, but their individual submit timestamps can differ.
        batch = commits[owner].setdefault((data, flush, desc, ready), [])
        batch.append(submit)
    io = trace["io"]
    slices, writes = [], []
    with watch.open("rb") as f:
        check(sha256(f.read()).hexdigest() == io["observer_sha256"], "different observer recording")
        snapshot(f.fileno(), len(owners), origin, stop-origin, timing=True, slices=slices, writes=writes)
    widths, late, slow = Counter(), Counter(), Counter()
    durations = Counter()
    starts, first = [], []
    for groups, info, events, work, intervals in zip(commits, owners, writes, slices, io["intervals"], strict=True):
        check(sum(len(g)-1 for g in groups.values()) == info["joined_sets"], "different group membership")
        widths.update(map(len, groups.values()))
        matched = []
        starts.append([])
        for label, a, b in classify(groups, events, work, origin, stop):
            late[label] += 1
            if b-a >= 5_000_000:
                starts[-1].append(a)
                if not matched:
                    first.append([label, a-origin, b-origin])
                slow[label] += 1
                durations[label] += b-a
                matched.append(["B" if label.endswith("_data") else "D", a-origin, b-origin])
        check(matched == [t[:3] for t in intervals], "different slow writes")
    for tag in ("data", "descriptor"):
        check(sum(n for k, n in late.items() if k.endswith("_"+tag)) == io[tag], "wrong write total")
    check(sum(n*c for n, c in widths.items()) == row["SET"]["samples"] and
          max(widths) <= row["info"]["group_sets"], "missing SETs or invalid group size")
    queues = queued_at_start(raw, starts)
    return dict(run=row["cache_trial"], trace_sha256=trace["trace_sha256"],
                widths=[widths[i] for i in range(1, 9)],
                observer_sha256=io["observer_sha256"], late=late, slow=slow,
                slow_ns=durations, first=first, queued_first=[q[0] for q in queues if q],
                queued_histogram=[sum(q.count(i) for q in queues) for i in range(21)])


if __name__ == "__main__":
    source = Path(__file__).resolve().parents[1]/"docs/results/gce-reply-tcp.jsonl"
    for item in map(json.loads, source.read_text().splitlines()):
        if "tcp" in item:
            path = Path(sys.argv[1])/item["row"]["case"]
            result = summarize(item, (path/"requests.bin").read_bytes(), path/"observers.bin")
            print(json.dumps(result, sort_keys=True), flush=True)
