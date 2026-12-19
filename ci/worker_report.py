# SPDX-License-Identifier: BUSL-1.1
"""Match per-socket delays to individual visits on each polling thread."""
import argparse
from bisect import bisect_right
from hashlib import sha256
import json
from pathlib import Path
import struct

from durable_report import check
import endpoint_report as endpoints
from pcie_trace import later_wait
from pulse_report import intersect

HEADER = struct.Struct("<4Q")
STEP = struct.Struct("<5Q")
CAPACITY = 65536
STRIDE = HEADER.size+CAPACITY*STEP.size
LIMIT = 1_000_000
KINDS = "IWRC"


def workers(raw, origin):
    check(len(raw) == 2*STRIDE+8*endpoints.LOAD, "wrong worker recording size")
    result = []
    for worker in range(2):
        pos = worker*STRIDE
        first, last, marks, count = HEADER.unpack_from(raw, pos)
        check(0 < first < last and marks >= 3*(endpoints.LOAD//2) and count <= CAPACITY,
              "incomplete worker recording")
        events = []
        previous = first
        for i in range(count):
            kind, slot, a, b, cpu = STEP.unpack_from(raw, pos+HEADER.size+i*STEP.size)
            check(previous <= a and a+LIMIT <= b <= last and slot < endpoints.LOAD and slot%2 == worker
                  and kind in KINDS.encode(), "invalid client worker step")
            events.append((a-origin, b-origin, chr(kind), slot, cpu))
            previous = b
        result.append(dict(first=first-origin, last=last-origin, marks=marks, steps=events))
    return result


def pieces(steps, ends, start, stop):
    """Clip disjoint worker steps to one observed delay on the same thread."""
    j = bisect_right(ends, start)
    while j < len(steps) and steps[j][0] < stop:
        a, b, kind, slot, cpu = steps[j]
        yield max(start, a), min(stop, b), kind, slot, cpu, a, b
        j += 1


def observe_charges(costs, cohort, slot, start, stop, steps, ends, gap):
    """Charge waiting while a reply has been sent but plaintext hasn't been observed."""
    lane = slot%20
    args = cohort.due[lane], cohort.sums[lane], slot*62500
    total = later_wait(*args, start, stop)
    if not total:
        return
    costs["all"] += total
    lo, hi = max(start, gap[0]), min(stop, gap[1])
    if hi > lo:
        costs["gap"] += later_wait(*args, lo, hi)
    for x, y, kind, prior, cpu, a, b in pieces(steps, ends, start, stop):
        wait = later_wait(*args, x, y)
        costs[kind] += wait
        costs["steps"] += wait
        if prior%20 != lane:
            costs["other"] += wait
        if 5*cpu <= b-a:
            costs["low_cpu"] += wait


def stall_cost(intervals, due, previous):
    """Total wait, time inside joint intervals and time after the last overlap."""
    direct = last = 0
    for a, b in intervals:
        if previous > due and due < b and previous > a:
            direct += min(previous, b) - max(a, due)
            last = b
    if not direct:
        return 0, 0, 0, 0
    return 1, previous-due, direct, max(0, previous-last)


def stall_summary(slots, waited, common):
    costs = [stall_cost(common, slot*62500, waited[slot]) for slot in slots if slot in waited]
    return dict(zip(("touched", "wait", "during", "after"),
                    (sum(c[i] for c in costs) for i in range(4)), strict=True))


def response_spans(matches, slot, gap, start, stop, both, owners):
    return dict(gap=max(0, min(gap[1], stop)-max(gap[0], start)),
                steps=sum(y-x for x, y, *_ in matches),
                low_cpu=sum(y-x for x, y, _, _, cpu, u, v in matches if 5*cpu <= v-u),
                other=sum(y-x for x, y, _, i, *_ in matches if i%20 != slot%20),
                other_worker=overlap(both, start, stop), owners=overlap(owners, start, stop))


def server_progress(root, origin, item, common):
    """Count milestones strictly inside each common interval on the same clock."""
    if not common:
        return []
    raw = (root/"requests.bin").read_bytes()
    check(sha256(raw).hexdigest() == item["trace"]["trace_sha256"], "changed server milestones")
    starts = [a for a, _ in common]
    fields = ("admitted", "issued", "ready", "sent")
    counts = [dict.fromkeys(fields, 0) for _ in common]
    for request in endpoints.REQUEST.iter_unpack(raw):
        for label, idx in zip(fields, (5, 6, 11, 12), strict=True):
            at = request[idx]-origin
            j = bisect_right(starts, at)-1
            if j >= 0 and starts[j] < at < common[j][1]:
                counts[j][label] += 1
    return counts


def analyze(folder, item):
    e = item["endpoints"]
    root = folder/item["row"]["case"]
    raw = (root/"worker-io.bin").read_bytes()
    client = (root/"client").read_bytes()
    front = (root/"client-io.bin").read_bytes()
    back = (root/"server-io.bin").read_bytes()
    check(all(sha256(data).hexdigest() == e[name+"_sha256"] for data, name in
              ((client, "client"), (front, "client_io"), (back, "server_io"))), "different client or TLS trace")
    lines = (line.split() for line in client.splitlines() if line.startswith(b"CLIENT "))
    origin = endpoints.CLIENT.unpack_from(front)[1]-int(next(lines)[5])
    recordings = workers(raw, origin)
    steps = [v["steps"] for v in recordings]
    ends = [[s[1] for s in work] for work in steps]
    both = intersect(*[[(a, b) for a, b, *_ in work] for work in steps])
    common = intersect(both, e["common"])
    waited = {}
    by_slot = {}
    for work in steps:
        for a, b, kind, slot, cpu in work:
            by_slot.setdefault(slot, []).append((a, b, kind))
    counts = dict.fromkeys(("ms", "gap", "steps", "low_cpu", "other", "other_worker", "owners"), 0)
    cohorts = endpoints.groups(client, e["common"])
    charges = {k: dict.fromkeys(("all", "gap", "steps", "other", "low_cpu", *KINDS), 0) for k in cohorts}
    blocked = {k: dict.fromkeys(("steps", "low_cpu", "other_worker"), 0) for k in cohorts}
    previous = [0]*20
    max_reply = None
    lines = (line.split() for line in client.splitlines() if line.startswith(b"CLIENT "))
    total = 0
    for slot, parts in zip(range(endpoints.LOAD), lines, strict=True):
        lane, thread = slot%20, slot%2
        due, a, b = map(int, parts[4:])
        c = endpoints.CLIENT.unpack_from(front, slot*endpoints.CLIENT.size)
        s = endpoints.SERVER.unpack_from(back, slot*endpoints.SERVER.size)
        gap_end, = struct.unpack_from("<Q", raw, 2*STRIDE+slot*8)
        gap_start = gap_end-c[4]
        check(c[1] == origin+a and recordings[thread]["first"] <= a <= gap_start < gap_end <= b
              <= recordings[thread]["last"], "missing client visit or wrong schedule")
        for x, y, kind in by_slot.get(slot, ()):
            if kind == "I":
                check(x < due, "idle after arrival")
            elif kind == "C":
                check(x == b, "wrong completion")
            else:
                check(a <= x < y <= b, "transfer outside exchange")
        work, finish = steps[thread], ends[thread]
        if previous[lane] > due:
            for name, cohort in cohorts.items():
                if slot in cohort.slots:
                    waited[slot] = previous[lane]
                    for x, y, _, _, cpu, u, v in pieces(work, finish, due, previous[lane]):
                        blocked[name]["steps"] += y-x
                        if 5*cpu <= v-u:
                            blocked[name]["low_cpu"] += y-x
                    blocked[name]["other_worker"] += overlap(both, due, previous[lane])
        previous[lane] = b
        start, stop = s[12]-origin, c[18]-origin
        if stop <= start:
            continue
        length = stop-start
        total += length
        if stop > due+1_250_000:
            for name, cohort in cohorts.items():
                observe_charges(charges[name], cohort, slot, start, stop, work, finish, (gap_start, gap_end))
        if length < LIMIT:
            continue
        matches = list(pieces(work, finish, start, stop))
        spans = response_spans(matches, slot, (gap_start, gap_end), start, stop, both, e["common"])
        counts["ms"] += 1
        for k, value in spans.items():
            counts[k] += 5*value >= 4*length
        if not max_reply or length > max_reply["length"]:
            max_reply = dict(slot=slot, start=start, stop=stop, length=length, gap=[gap_start, gap_end],
                             spans=spans, matches=matches)
    check(total == sum(e[op]["total"]["to_plaintext"] for op in ("GET", "SET")), "different response timings")
    return dict(sha256=sha256(raw).hexdigest(), source=e["client_io_sha256"],
                counts=counts, charges=charges, blocked=blocked, peak=max_reply, both=both,
                workers=recordings, common=common, milestones=server_progress(root, origin, item, common),
                joint={k: stall_summary(c.slots, waited, common) for k, c in cohorts.items()})


def overlap(intervals, start, stop):
    return sum(max(0, min(stop, b)-max(start, a)) for a, b in intervals)


def verify_detail(item):
    row, e = item["row"], item["endpoints"]
    check(row["socket_trace"] == "tls" and ("worker_gaps" in row) == ("progress" in item),
          "incorrect worker recording mode")
    if "progress" not in item:
        return
    r = item["progress"]
    check(len(bytes.fromhex(r["sha256"])) == 32 and r["source"] == e["client_io_sha256"] and
          len(r["workers"]) == 2, "wrong or missing worker trace")
    for w, record in enumerate(r["workers"]):
        previous = record["first"]
        check(previous <= w*62500 + row["GET"]["max_ns"] and record["marks"] >= endpoints.LOAD*3//2
              and record["last"] >= (endpoints.LOAD-2+w)*62500 and len(record["steps"]) <= CAPACITY,
              "worker coverage")
        for a, b, kind, slot, cpu in record["steps"]:
            check(previous <= a and a+LIMIT <= b <= record["last"] and kind in tuple(KINDS) and cpu >= 0
                  and 0 <= slot < endpoints.LOAD and slot%2 == w, "worker order")
            if kind == "I":
                check(a < slot*62500, "idle at or after planned dispatch")
            else:
                check(a >= slot*62500, "transfer before due time")
            previous = b
    check(list(map(tuple, r["both"])) == intersect(*[[(a, b) for a, b, *_ in w["steps"]] for w in r["workers"]]),
          "incorrect concurrent worker intervals")
    check(list(map(tuple, r["common"])) == intersect(r["both"], e["common"]), "wrong joint intervals")
    check(len(r["milestones"]) == len(r["common"]) and all(
        set(m) == {"admitted", "issued", "ready", "sent"} and 0 <= min(m.values()) <= max(m.values()) <= endpoints.LOAD
        for m in r["milestones"]), "wrong joint server progress")
    n = r["counts"]
    check(set(n) == {"ms", "gap", "steps", "low_cpu", "other", "other_worker", "owners"} and
          0 <= min(n.values()) <= max(n.values()) == n["ms"] <=
          sum(item["trace"]["large"][op]["samples"] for op in ("GET", "SET")) and
          max(n["low_cpu"], n["other"], n["other_worker"]) <= n["steps"], "worker delay counts")
    for name in ("tail", "original"):
        t = e[name]
        joint = r["joint"][name]
        check(0 <= joint["touched"] <= t["shared_reads"] and
              0 <= joint["during"] <= min(t["shared_ns"], r["blocked"][name]["other_worker"]) and
              0 <= joint["after"] <= joint["wait"]-joint["during"] and joint["wait"] <= t["blocked"] and
              joint["during"] <= joint["touched"]*sum(b-a for a, b in r["common"]) and
              bool(joint["touched"]) == bool(joint["during"]) == bool(joint["wait"]), "joint wait balance")
        charges, blocked = r["charges"][name], r["blocked"][name]
        check(min(*charges.values(), *blocked.values()) >= 0 and
              charges["all"] == sum(t[op]["to_plaintext"] for op in ("GET", "SET")) and
              max(charges["other"], charges["low_cpu"]) <= charges["steps"] ==
              sum(charges[k] for k in KINDS) <= charges["all"] and charges["gap"] <= charges["all"] and
              max(blocked["other_worker"], blocked["low_cpu"], charges["steps"]) <= blocked["steps"]
              <= t["blocked"] and charges["low_cpu"] <= blocked["low_cpu"], "worker wait balance")
    p = r["peak"]
    check(bool(p) == bool(n["ms"]), "missing millisecond peak")
    if p:
        slot, start, stop, length = (p[k] for k in ("slot", "start", "stop", "length"))
        work = r["workers"][slot%2]["steps"]
        lo, hi = p["gap"]
        check(0 <= slot < endpoints.LOAD and slot*62500 <= start and LIMIT <= length == stop-start
              and slot*62500 <= lo < hi and max(stop, hi)-slot*62500 <= max(row["GET"]["max_ns"], row["SET"]["max_ns"]),
              "wrong peak identity")
        matches = list(pieces(work, [event[1] for event in work], start, stop))
        check(matches == list(map(tuple, p["matches"])) and
              p["spans"] == response_spans(matches, slot, (lo, hi), start, stop, r["both"], e["common"]),
              "wrong worker overlap")


def collect(folder):
    item = endpoints.collect(folder)
    if "worker_gaps" in item["row"]:
        item["progress"] = analyze(folder, item)
        item["run"] = "worker"+str(item["row"]["cache_trial"])
    verify_detail(item)
    return item


def longest_joint(progress):
    if not progress["common"]:
        return None
    i = max(range(len(progress["common"])), key=lambda j: progress["common"][j][1]-progress["common"][j][0])
    a, b = progress["common"][i]
    active = []
    for worker in progress["workers"]:
        match, = [s for s in worker["steps"] if s[0] <= a < b <= s[1]]
        active.append(match)
    return a, b, active, progress["milestones"][i]


def report(items):
    check([item["run"] for item in items] == ["worker2", "tls2", "tls5", "worker5"] and
          len({i["row"]["digest"] for i in items}) == 1 and
          len({i["endpoints"]["client_io_sha256"] for i in items}) == 4, "missing or repeated trials")
    print("| Run | GET p99 µs | RTT p99 µs | SET p99 µs | GET p99.9 ms | "
          "GETs ≥47.186 ms | ≥80% blocked | Missed seconds |")
    print("|---|" + "---:|"*7)
    for i, item in enumerate(items):
        endpoints.verify(item)
        verify_detail(item)
        row, e = item["row"], item["endpoints"]
        check(row["cache_trial"] == (2 if i < 2 else 5) and
              ("progress" in item) == (i in (0, 3)), "unmatched control")
        print(f'| {item["run"]} | {row["GET"]["p99_ns"]/1000:,.1f} | {row["GET"]["rtt_p99_ns"]/1000:,.1f} | '
              f'{row["SET"]["p99_ns"]/1000:,.1f} | {row["GET"]["p999_ns"]/1e6:,.3f} | '
              f'{e["original"]["count"]:,} | {e["original"]["dominated"]:,} | '
              f'{endpoints.exact_deadlines(row)["missed_seconds"]} |')
    print()
    print("| Run | Steps ≥1 ms | Low CPU | After send ≥1 ms | Socket gap | Worker steps | "
          "Other socket | Low CPU steps | Both workers | Four owners |")
    print("|---|" + "---:|"*9)
    for item in (items[0], items[3]):
        r = item["progress"]
        steps = [step for w in r["workers"] for step in w["steps"]]
        low = sum(cpu*5 <= b-a for a, b, _, _, cpu in steps)
        counts = r["counts"]
        print(f'| {item["run"]} | {len(steps):,} | {low:,} | ' +
              " | ".join(f"{counts[k]:,}" for k in ("ms", "gap", "steps", "other", "low_cpu", "other_worker", "owners")) + " |")
    print()
    print("| Run | Blocked s | Worker steps s | Low CPU s | Both workers s | "
          "After send s | In socket gap s | In worker steps s | On other sockets s | Low CPU after send s |")
    print("|---|" + "---:|"*9)
    for item in (items[0], items[3]):
        r = item["progress"]
        b, c = r["blocked"]["tail"], r["charges"]["tail"]
        values = (item["endpoints"]["tail"]["blocked"], b["steps"], b["low_cpu"], b["other_worker"],
                  c["all"], c["gap"], c["steps"], c["other"], c["low_cpu"])
        print(f'| {item["run"]} | ' + " | ".join(f"{num/1e9:,.3f}" for num in values) + " |")

    print()
    print("| Run | Six-thread intervals | No server milestones | Longest ms | Overlapping reads | Their blocked s | "
          "Direct overlap s | After last overlap s |")
    print("|---|" + "---:|"*7)
    for item in (items[0], items[3]):
        r = item["progress"]
        t = r["joint"]["tail"]
        longest = max((b-a for a, b in r["common"]), default=0)
        quiet = sum(not any(m.values()) for m in r["milestones"])
        print(f'| {item["run"]} | {len(r["common"])} | {quiet} | {longest/1e6:,.3f} | {t["touched"]:,} | '
              f'{t["wait"]/1e9:,.3f} | {t["during"]/1e9:,.3f} | {t["after"]/1e9:,.3f} |')

    print()
    print("| Run | Longest joint interval starts at s | Worker | Step | Slot | Step ms | CPU upper ms |")
    print("|---|---:|---:|---|---:|---:|---:|")
    for item in (items[0], items[3]):
        longest = longest_joint(item["progress"])
        if longest is None:
            continue
        at, _, active, _ = longest
        for worker, (a, b, kind, slot, cpu) in enumerate(active):
            print(f'| {item["run"]} | {at/1e9:.6f} | {worker} | {kind} | {slot:,} | '
                  f'{(b-a)/1e6:,.3f} | {cpu/1e6:,.3f} |')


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
