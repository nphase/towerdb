# SPDX-License-Identifier: BUSL-1.1
"""Check all publication commands and intersect them with slow reads' preceding replies."""
import argparse
from array import array
from bisect import bisect_right
from hashlib import sha256
import json
from pathlib import Path

from durable_report import check
from owner_watch import BUDGET, EVENT, LIMIT, NS, PUBLICATION_HEADER, PUBLICATION_LIMIT, PUBLICATION_STRIDE
from pcie_trace import REQUEST, later_wait
from slow_chain import FLOOR, PERIOD

TYPES = "BDF"


def commands(events, begin, series, groups, stop):
    """Match every complete second to the independent write and flush counters."""
    bins = [[0]*8 for _ in series]
    previous = commits = stage = first = 0
    completed = []
    counts = dict.fromkeys(TYPES, 0)
    long = {k: dict(ms=0, floor=0, stalled=0, tight=0, maximum=0, gap=0) for k in TYPES}
    for k, a, b, checks, gap_end, gap in events:
        check(0 <= k <= 255 and k in b"BDF" and a > 0 and previous <= a <= gap_end-gap < gap_end <= b and checks > 0
              and b-a <= (checks+1)*gap, "invalid publication callback")
        previous = b
        if not first:
            first = a
        kind = chr(k)
        counts[kind] += 1
        if b-a >= LIMIT:
            v = long[kind]
            v["ms"] += 1
            v["floor"] += b-a >= FLOOR
            v["tight"] += gap < 50_000
            v["stalled"] += 5*gap >= 4*(b-a)
            if b-a > v["maximum"]:
                v.update(maximum=b-a, gap=gap)
        i = b//NS-begin
        if 0 <= i < len(series):
            for j, v in enumerate((1, b-a >= BUDGET, gap >= BUDGET, b-a >= LIMIT)):
                bins[i][4*(kind == "F")+j] += v
        # A publication without data can still advance the log head.
        if kind == "B":
            check(stage == 0, "data after first flush")
        else:
            check(kind == "FDF"[stage], "wrong barrier or descriptor order")
            if stage == 0:
                flushed = b
            elif stage == 1:
                descriptor = b
            else:
                completed.append((flushed, descriptor, b))
                commits += 1
                first = 0
            stage = (stage+1)%3
    check(not first or first >= stop, "interrupted publication during measured traffic")
    check(bins == [s[4:12] for s in series], "unbalanced write or flush counters")
    # Each distinct foreground commit has three matching callbacks. A group
    # can serve several SETs. Maintenance and preload have no client stamp.
    ends = [x[2] for x in completed]
    prior = -1
    for data, flush, descriptor, ready in sorted(groups):
        i = bisect_right(ends, ready)-1
        check(i > prior, "missing or reused publication")
        f, d, z = completed[i]
        check(data <= f <= flush <= d <= descriptor <= z <= ready, "wrong publication boundaries")
        prior = i
    return dict(counts, long=long, commits=commits, foreground=len(groups), partial=bool(first),
                whole=[sum(values) for values in zip(*bins)])


def charges(events, requests, cohort, rate):
    """Lower bounds on overlap during earlier commands on this storage owner."""
    result = {op: dict(work=0, B=0, D=0, F=0, gap=0, frequent=0) for op in ("GET", "SET")}
    ends = [e[2] for e in events]
    for slot, op, start, end, earliest in requests:
        target = result[op]
        lane, due = slot%20, slot*PERIOD
        args = cohort.due[lane], cohort.sums[lane], due

        def overlap(a, b):
            # A later placement cannot reduce the number of waiting reads.
            right = earliest + (b-start)*(100-rate)//100
            return later_wait(*args, right-(b-a)*(100-rate)//100, right)

        target["work"] += overlap(start, end)
        i = bisect_right(ends, start)
        while i < len(events) and events[i][1] < end:
            k, a, b, _, gap_end, gap = events[i]
            value = overlap(max(a, start), min(b, end))
            target[chr(k)] += value
            if gap < 50_000:
                target["frequent"] += value
            else:
                left, right = max(gap_end-gap, start), min(gap_end, end)
                if left < right:
                    target["gap"] += overlap(left, right)
            i += 1
    return result


def analyze(folder, item):
    from endpoint_report import groups as cohorts
    from exchange_bounds import Bound
    row, trace = item["row"], item["trace"]
    root = folder/row["case"]
    raw = (root/"requests.bin").read_bytes()
    client = (root/"client").read_bytes()
    check(sha256(raw).hexdigest() == trace["trace_sha256"] and
          sha256(client).hexdigest() == trace["client_sha256"], "recording mismatch")
    tail = cohorts(client, ())["tail"]
    count = row["LOAD"]["completed"]
    admits, ready = array("q", [0])*count, array("q", [0])*count
    roles, owners = bytearray(count), bytearray(count)
    groups = [set() for _ in range(4)]
    stop = 0
    for x in REQUEST.iter_unpack(raw):
        slot = 20*x[1]+x[0]-1
        check(1 <= x[0] <= 20 and slot < count and not admits[slot] and 0 < x[5] <= x[11] <= x[12],
              "invalid request order")
        roles[slot], owners[slot] = x[2], x[4]
        admits[slot], ready[slot] = x[5], x[11]
        stop = max(stop, x[12])
        if x[2] == 2:
            groups[x[4]].add(x[8:12])
    check(min(admits) > 0, "incomplete requests")
    begin = (min(admits)+NS-1)//NS
    starts, ends = array("q"), array("q")
    lines = (line.split() for line in client.splitlines() if line.startswith(b"CLIENT "))
    for slot, fields in zip(range(count), lines, strict=True):
        check((int(fields[1]), int(fields[2]), int(fields[4])) == (slot%20+1, slot//20, slot*PERIOD),
              "wrong client slot")
        starts.append(int(fields[5]))
        ends.append(int(fields[6]))
    local = row.get("fixture") == "file-nvme-tcp"
    rate = 0 if local else 5
    lo = Bound(admits, starts, rate, 1)
    selected = [[] for _ in range(4)]
    for slot, (a, b) in enumerate(zip(admits, ready)):
        check(lo.at(b) <= (ends[slot]-b)*100, "infeasible clocks")
        later = tail.due[slot%20]
        i = bisect_right(later, slot*PERIOD)
        if i < len(later) and later[i] < ends[slot]:
            op = "SET" if roles[slot] == 2 else "GET"
            selected[owners[slot]].append((slot, op, a, b, a+lo.at(a)//100))
    reports = []
    digest = sha256()
    with (root/"publications.bin").open("rb") as f:
        for i, series in enumerate(trace["storage"]["owners"]):
            chunk = f.read(PUBLICATION_STRIDE)
            check(len(chunk) == PUBLICATION_STRIDE, "short publication recording")
            digest.update(chunk)
            n, lost = PUBLICATION_HEADER.unpack_from(chunk)
            check(0 < n <= PUBLICATION_LIMIT and not lost, "missing or overflowed publication log")
            header = PUBLICATION_HEADER.size
            events = list(EVENT.iter_unpack(memoryview(chunk)[header:header+n*EVENT.size]))
            summary = commands(events, begin, series, groups[i], stop)
            summary["prior"] = charges(events, selected[i], tail, rate)
            reports.append(summary)
            del events
        check(not f.read(1), "extra publication data")
    return dict(sha256=digest.hexdigest(), owners=reports, rate=rate)


def verify(item):
    result, row = item["publications"], item["row"]
    local = row.get("fixture") == "file-nvme-tcp"
    check(len(bytes.fromhex(result["sha256"])) == 32 and len(result["owners"]) == 4 and
          result["rate"] == (0 if local else 5) and row["plan"]["clients"] == 20
          and row["plan"]["rate"] == 16000 and row["LOAD"]["completed"] == 960000,
          "invalid publication trace")
    check(row.get("publication_trace") == 1 or (local and row["info"]["scratch_slot"] == 1),
          "missing publication marker")
    work = dict(GET=0, SET=0)
    for i, t in enumerate(result["owners"]):
        owner = row["info"]["owners"][i]
        recorded = owner["async_commits"]+owner["expiry_commits"]+owner["ring_async_commits"]
        maximum = owner["async_commits"]+sum(total for _, total in item["counts"][i])
        # SIGKILL can land between the last callback and the slice finish stamp.
        check(recorded <= t["commits"] <= maximum+1 and t["foreground"] == item["queue"]["commits"][i]
              and t["foreground"] <= owner["async_commits"], "wrong commit counts")
        check(0 <= t["B"] and t["D"] in (t["commits"], t["commits"]+int(t["partial"]))
              and 2*t["commits"] <= t["F"] <= 2*t["commits"]+int(t["partial"])
              and sum(t[k] for k in TYPES) <= PUBLICATION_LIMIT, "incomplete command counts")
        bins = item["trace"]["storage"]["owners"][i]
        check(t["whole"] == [sum(row[j] for row in bins) for j in range(4, 12)]
              and t["whole"][0] <= t["B"]+t["D"] and t["whole"][4] <= t["F"], "wrong history")
        for k in TYPES:
            v = t["long"][k]
            check(0 <= v["floor"] <= v["ms"] <= t[k] and
                  min(v["tight"], v["stalled"]) >= 0 and v["tight"]+v["stalled"] <= v["ms"] and
                  (v["maximum"] >= LIMIT) == bool(v["ms"]) and
                  (v["maximum"] >= FLOOR) == bool(v["floor"]) and 0 <= v["gap"] <= v["maximum"],
                  "inconsistent long command counts")
        check(t["long"]["B"]["ms"]+t["long"]["D"]["ms"] >= t["whole"][3] and
              t["long"]["F"]["ms"] >= t["whole"][7], "missing long callbacks")
        for op in work:
            prior = t["prior"][op]
            check(min(prior.values()) >= 0 and prior["gap"]+prior["frequent"] <=
                  sum(prior[k] for k in TYPES) <= prior["work"], "overlapping charges")
            work[op] += prior["work"]
    check(work["GET"] <= item["tail"]["reads"] and work["SET"] <= item["tail"]["writes"],
          "command overlap exceeds blocked time")


def collect(folder, case=None):
    import maintenance_report
    item = maintenance_report.collect(folder, case)
    item["publications"] = analyze(folder, item)
    if item["row"].get("fixture"):
        row = item["row"]
        if "rotation_trial" in row:
            item["run"] = "layout"+str(row["rotation_trial"])
        elif "cache_trial" in row:
            item["run"] = "cache"+str(row["cache_trial"])
        else:
            item["run"] = "pilot"
    verify(item)
    return item


def report(items):
    import maintenance_report
    check(items and len({i["publications"]["sha256"] for i in items}) == len(items), "repeated trial")
    print("| Run | Data writes | Descriptors | Flushes | Timed SET groups | GET p99 ms | RTT p99 ms |")
    print("|---|"+"---:|"*6)
    for item in items:
        maintenance_report.verify(item)
        verify(item)
        counts = item["publications"]["owners"]
        latency = item["row"]["GET"]
        fields = [sum(t[k] for t in counts) for k in (*TYPES, "foreground")]
        print(f'| {item["run"]} | '+" | ".join(f"{n:,}" for n in fields)+
              f' | {latency["p99_ns"]/1e6:.3f} | {latency["rtt_p99_ns"]/1e6:.3f} |')
    print("\n| Run | Commands ≥5 ms | Gap ≥80% | All gaps <50 µs | Commands ≥47.186 ms | Longest ms | Its gap ms |")
    print("|---|"+"---:|"*6)
    for item in items:
        values = [o["long"][k] for o in item["publications"]["owners"] for k in TYPES]
        winner = max(values, key=lambda x: x["maximum"])
        fields = [sum(v[k] for v in values) for k in ("ms", "stalled", "tight", "floor")]
        print(f'| {item["run"]} | '+" | ".join(f"{n:,}" for n in fields)+
              f' | {winner["maximum"]/1e6:.3f} | {winner["gap"]/1e6:.3f} |')
    print("\n| Run | Blocked | Work | Data | Descriptor | Flush | Long gaps | Frequent checks |")
    print("|---|"+"---:|"*7)
    for item in items:
        tail = item["tail"]
        charges = [t for o in item["publications"]["owners"] for t in o["prior"].values()]
        values = [tail["blocked"]]+[sum(t[k] for t in charges) for k in ("work", *TYPES, "gap", "frequent")]
        print(f'| {item["run"]} | '+" | ".join(f'{v/tail["elapsed"]:.2%}' for v in values)+" |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path, nargs="+", help="local folders containing the case directory")
    source.add_argument("--pcie", type=Path, nargs="+", help="individual traced PCIe case directories")
    source.add_argument("--results", type=Path)
    args = cli.parse_args()
    if args.results:
        report(list(map(json.loads, args.results.read_text().splitlines())))
    else:
        for folder in args.collect or args.pcie:
            result = collect(folder.parent, folder.name) if args.pcie else collect(folder)
            print(json.dumps(result, separators=(",", ":")), flush=True)
