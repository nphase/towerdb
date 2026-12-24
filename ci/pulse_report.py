# SPDX-License-Identifier: BUSL-1.1
"""Compare socket progress with a CPU that only samples the client clock."""
from bisect import bisect_right
from collections import deque
from durable_report import check

SECOND = 10**9
MINUTE = 60 * SECOND
LIMIT = 16_384
THRESHOLD = 5_000_000


def verify_progress(p, trace):
    count, lanes, rate = p["poll_workers"], p["clients"], p["rate"]
    n = rate * p["seconds"]
    check(set(trace) == {"observer", "workers", "threshold_ns", "phase_ns", "exchanges"} and
          trace["threshold_ns"] == THRESHOLD and type(trace["phase_ns"]) is int and
          0 <= trace["phase_ns"] < MINUTE and
          p["watch_cpu"] >= 0 and len(trace["workers"]) == count and
          len(trace["exchanges"]) <= LIMIT and 1 <= count <= lanes and n%lanes==0, "watch configuration")
    if "report_cpu" in p:
        check(p["report_cpu"] >= 0 and p["report_cpu"] != p["watch_cpu"], "invalid reporter CPU")
    observer = trace["observer"]
    for progress in [observer, *trace["workers"]]:
        gaps = progress["gaps"]
        prior = progress["first"]
        check(set(progress) == {"first", "last", "visits", "gaps"} and
              all(type(progress[k]) is int for k in ("first","last","visits")) and
              len(gaps) <= LIMIT and progress["visits"] > len(gaps) and
              -SECOND <= prior <= progress["last"] <= observer["last"], "clock coverage")
        for a, b in gaps:
            check(type(a) is int and type(b) is int and prior <= a < b <= progress["last"] and
                  b - a >= THRESHOLD, "invalid sample gap")
            prior = b
    check(observer["first"] <= 0, "observer missed schedule start")
    for worker, rec in enumerate(trace["workers"]):
        assigned = len(range(worker, lanes, count))
        final_slot = n - lanes + worker + count * (assigned - 1)
        check(rec["visits"] >= 2 * assigned * (n // lanes) and
              rec["last"] >= final_slot * SECOND // rate, "short worker coverage")


def verify_watch(p, trace, rows):
    count, lanes, rate = p["poll_workers"], p["clients"], p["rate"]
    check(lanes==20,"mixed watch needs twenty sockets")
    verify_progress(p, trace)
    n = rate * p["seconds"]
    finish = p["seconds"] * SECOND + rows["LOAD"]["drain_ns"]
    previous, late, blocked = -1, 0, 0
    horizons = [-1] * lanes
    last_reply = [0] * lanes
    for slot, ready, sent, end, followers, reads, wait in trace["exchanges"]:
        lane = slot % lanes
        rec = trace["workers"][lane % count]
        due = slot * SECOND // rate
        check(previous < slot < n and slot >= horizons[lane] and
              max(due, last_reply[lane]) <= ready <= sent <= end <= min(finish, rec["last"]) and
              rec["first"] <= sent and end - ready >= THRESHOLD, "invalid slow exchange")
        write = (lane + slot // lanes) % lanes in (0, 7, 14)
        maximum = max(rows["SET"]["max_ns"], rows["REFUSED"]["max_ns"]) if write else rows["GET"]["max_ns"]
        check(end - due <= maximum and (slot >= lanes or ready == due), "exchange budget")
        last = slot + followers * lanes
        # The mix rotates every 20 rounds. Count eligible reads even in a long queue.
        blocks, tail = divmod(followers, lanes)
        eligible = blocks * 17 + sum((lane + slot // lanes + j) % lanes not in (0, 7, 14)
                                     for j in range(1, tail + 1))
        check(0 <= followers and last < n and 0 <= reads <= eligible and wait >= 0 and
              bool(reads) == bool(wait) and wait <= reads * rows["GET"]["max_ns"] and
              (not followers or end > (slot + lanes) * SECOND // rate), "invalid follower totals")
        previous, horizons[lane], last_reply[lane] = slot, last, end
        late += reads
        blocked += wait
    totals = rows["GET_LATE"]
    check(late <= totals["blocked"] and blocked <= totals["blocked_ns"], "excess backlog attribution")


def intersect(left, right):
    """Common intervals with at least 5 ms of continuous overlap."""
    i = j = 0
    result = []
    while i < len(left) and j < len(right):
        a, b = left[i]
        c, d = right[j]
        if min(b, d) - max(a, c) >= THRESHOLD:
            result.append((max(a, c), min(b, d)))
        i += b <= d
        j += d <= b
    return result


def overlaps(starts, gaps, start, end, minimum=THRESHOLD):
    # Gaps are ordered, disjoint, and each at least minimum long. The
    # last one starting by end - minimum also has the latest end.
    if end - start < minimum:
        return False
    i = bisect_right(starts, end - minimum) - 1
    return i >= 0 and gaps[i][1] >= start + minimum


def analyze(row):
    trace = row["WATCH"]
    verify_watch(row["plan"], trace, row)
    return classify(row["plan"], trace)


def classify(plan, trace):
    """Group slow exchanges from a verified trace by worker and observer overlap."""
    stop = plan["seconds"] * SECOND
    scheduled = [(0, stop)]
    observer = intersect(scheduled, trace["observer"]["gaps"])
    workers = [intersect(scheduled, w["gaps"]) for w in trace["workers"]]
    joint = observer
    for worker in workers:
        joint = intersect(joint, worker)
    starts = [[a for a, _ in group] for group in [joint, *workers]]
    # Charge each slow exchange and its subsequent waiting to one class.
    classes = [dict(heads=0, reads=0, wait=0) for _ in range(3)]
    for slot, ready, sent, end, followers, reads, wait in trace["exchanges"]:
        idx = slot % plan["clients"] % len(workers)
        if overlaps(starts[0], joint, ready, end):
            group = classes[0]
        elif overlaps(starts[idx + 1], workers[idx], ready, end):
            group = classes[1]
        else:
            group = classes[2]
        group["heads"] += 1
        group["reads"] += reads
        group["wait"] += wait
    return observer, workers, joint, classes


def backlog_floor(plan, exchanges, windows):
    """Lower bound from recorded reply times and strict per-lane ordering.

    Just before a reply, every later due slot on its lane is unfinished.
    Between recorded replies the bound can only increase with arrivals.
    Boundary samples independently give the exact count at whole seconds.
    """
    lanes, rate = plan["clients"], plan["rate"]
    n = rate * plan["seconds"]
    queues = [deque() for _ in range(lanes)]
    ends = set()
    for slot, _, _, end, *_ in exchanges:
        lane = queues[slot % lanes]
        check(not lane or (lane[-1][0] < slot and lane[-1][1] <= end), "non-FIFO replies")
        lane.append((slot, end))
        ends.add(end)

    def pending(at, last_slot):
        result = 0
        for lane in queues:
            while lane and lane[0][1] <= at:
                lane.popleft()
            if lane and lane[0][0] <= last_slot:
                result += 1 + (last_slot-lane[0][0]) // lanes
        return result

    # A boundary counts completions *through* that second but excludes
    # the new arrival due exactly at it. Process equal times in that order.
    checks = [(end-1, 1, None) for end in ends]
    checks.extend((w["second"] * SECOND, 0, w["backlog"]) for w in windows)
    peak, where = 0, 0
    for at, is_reply, observed in sorted(checks):
        if is_reply:
            # due(slot) = floor(slot * SECOND / rate), including non-divisors.
            last = min(n - 1, ((at + 1)*rate - 1) // SECOND)
            count = pending(at, last)
        else:
            last = at // SECOND * rate - 1
            check(pending(at, last) <= observed, "missing backlog at second boundary")
            count = observed
        if count > peak:
            peak, where = count, at
    return peak, where


def control_phase(row):
    # Independent clock-only runs put their longest pauses in [13 s,14 s).
    # Keep every sample in the latency results. Count even the fraction of
    # a one-second window outside this band as exposed if the two intersect.
    trace = row["WATCH"]
    phase = trace["phase_ns"]
    buckets = [0] * 60
    hits = reads = wait = 0
    for _, ready, _, _, _, followers, ns in trace["exchanges"]:
        second = (phase + ready) % MINUTE // SECOND
        buckets[second] += 1
        if second == 13:
            hits += 1
            reads += followers
            wait += ns
    affected = []
    for w in row["windows"]:
        start = (phase + (w["second"] - 1) * SECOND) % MINUTE
        if 12 * SECOND < start < 14 * SECOND:
            affected.append(w)
    total = sum(w["late"] for w in row["windows"])
    inside = sum(w["late"] for w in affected)
    outside = total - inside
    # Charge every late GET in an overlapping window to slow RTT first.
    # This leaves a conservative floor even without per-request RTT logs.
    stats = row["GET_LATE"]
    rtt_floor = max(0, stats["rtt_only"] + stats["both"] - inside)
    return dict(hits=hits, other=max(buckets[:13] + buckets[14:]), reads=reads, wait=wait,
                windows=len(affected), outside=outside, rtt_floor=rtt_floor, percent=100 * outside / row["GET"]["samples"])


def route_name(row):
    if row["route"] == "mtls":
        return "Native"
    return "Poll" if row["proxy"]["busy"] else "Wait"


def report(rows):
    label = "Path" if any(r["route"] == "mtls" for r in rows) else "Proxy"
    print()
    print(f"| {label} | Clock gaps | Worker gaps | Shared gaps | Total shared ms | Slow exchanges | Late followers | Follower wait (s) |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    details = []
    for row in rows:
        mode = route_name(row)
        observer, workers, joint, classes = analyze(row)
        counts = " / ".join(str(len(w)) for w in workers)
        duration = sum(b - a for a, b in joint) / 1e6
        heads = " / ".join(f'{c["heads"]:,}' for c in classes)
        reads = " / ".join(f'{c["reads"]:,}' for c in classes)
        wait = " / ".join(f'{c["wait"]/1e9:,.2f}' for c in classes)
        print(f"| {mode} | {len(observer)} | {counts} | {len(joint)} | {duration:,.2f} | {heads} | {reads} | {wait} |")
        trace = row["WATCH"]
        for minute in range(5):
            intervals = [(a, b) for a, b in joint if a // MINUTE == minute]
            start = phase = length = sockets = "—"
            if intervals:
                a, b = max(intervals, key=lambda gap: gap[1] - gap[0])
                start = f"{a/1e9:.3f}"
                phase = f"{(a+trace['phase_ns']) % MINUTE/1e9:.3f}"
                length = f"{(b-a)/1e6:,.2f}"
                active = {s % 20 for s, ready, sent, end, *_ in trace["exchanges"]
                          if min(b, end) - max(a, ready) >= THRESHOLD}
                sockets = len(active)
            windows = row["windows"][minute*60:(minute+1)*60]
            worst = max(windows, key=lambda w: w["p99_ns"])
            details.append(f'| {mode} | {minute+1} | {start} | {phase} | {length} | {sockets} | '
                           f'{worst["second"]} | {worst["p99_ns"]/1e6:,.3f} |')
    print()
    print(f"| {label} | Minute | Shared gap start (s) | Clock second | Shared gap (ms) | Sockets | Worst second | GET p99 then (ms) |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    print(*details, sep="\n")
    print()
    print(f"| {label} | Starts in second 13 | Most starts in another second | Late followers | Follower wait (s) | Overlapping windows | Late GETs elsewhere | Share of all GETs | Slow RTT floor elsewhere |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for row in rows:
        mode = route_name(row)
        phase = control_phase(row)
        print(f'| {mode} | {phase["hits"]:,} | {phase["other"]:,} | {phase["reads"]:,} | '
              f'{phase["wait"]/1e9:,.2f} | {phase["windows"]} | {phase["outside"]:,} | {phase["percent"]:.2f}% | {phase["rtt_floor"]:,} |')
