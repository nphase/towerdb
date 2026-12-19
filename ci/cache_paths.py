# SPDX-License-Identifier: BUSL-1.1
"""Partition partial-cache GET deadlines by the owner's actual decision."""
from array import array

from dispatch_report import TARGET, percentile
from durable_report import check

COUNTERS = {"cached": "cached_gets", "storage": "async_gets", "unplanned": "unplanned_gets"}
FIELDS = ("elapsed", "rtt", "queue", "data")
LATE = ("dispatch_only", "rtt_only", "both", "combined", "dispatch_ns", "rtt_ns")


def tagged(row):
    # Earlier full-cache recordings do not distinguish hits from no-plan reads.
    return 9 <= row.get("cache_trial", 0) <= 12


def path(op, submitted):
    check(op in (1, 4) and not (op == 4 and submitted), "invalid GET source")
    return "cached" if op == 4 else "storage" if submitted else "unplanned"


class ReadPaths:
    def __init__(self):
        self.times = {k: [array("Q") for _ in FIELDS] for k in COUNTERS}
        self.splits = {k: dict(owners=[0]*4, late=0, tipped=0, blocked_ns=0,
                               later_ns=0, **dict.fromkeys(LATE, 0)) for k in COUNTERS}

    def add(self, source, owner, elapsed, rtt, queue, data, blocked, later):
        check(0 <= owner < 4 and 0 <= blocked <= elapsed-rtt and rtt > 0 and
              min(queue, data, later) >= 0 and (source == "storage" or not data), "path timing")
        for a, duration in zip(self.times[source], (elapsed, rtt, queue, data), strict=True):
            a.append(duration)
        s = self.splits[source]
        s["owners"][owner] += 1
        s["blocked_ns"] += blocked
        s["later_ns"] += later
        if elapsed < TARGET:
            return
        s["late"] += 1
        # A per-read arithmetic test. Hold the measured exchange and all
        # other client work fixed. No assumption about a rescheduled server.
        s["tipped"] += elapsed-blocked < TARGET
        dispatch = elapsed-rtt
        s["dispatch_ns"] += dispatch
        s["rtt_ns"] += rtt
        label = ("both" if rtt >= TARGET else "dispatch_only") if dispatch >= TARGET else (
            "rtt_only" if rtt >= TARGET else "combined")
        s[label] += 1

    def summary(self):
        for k, s in self.splits.items():
            s["p99"] = {field: percentile(sorted(a), 9900)
                        for field, a in zip(FIELDS, self.times[k], strict=True)}
        return self.splits


def verify_paths(row, trace):
    check(("paths" in trace) == tagged(row), "GET path trace identity")
    if not tagged(row):
        return
    splits = trace["paths"]
    check(set(splits) == set(COUNTERS), "GET path coverage")
    for k, counter in COUNTERS.items():
        s = splits[k]
        totals = [o[counter] for o in row["info"]["owners"]]
        check(s["owners"] == totals and len(totals) == 4 and min(totals) >= 0 and
              0 < sum(totals) and all(type(s[f]) is int and s[f] >= 0
              for f in (*LATE, "blocked_ns", "later_ns", "late", "tipped")), "GET path counters")
        check(s["late"] == sum(s[f] for f in LATE[:4]) <= sum(totals) and
              s["tipped"] <= s["dispatch_only"] + s["combined"] and
              s["tipped"] <= s["blocked_ns"] and
              s["dispatch_ns"] + s["rtt_ns"] >= TARGET * s["late"], "path deadlines")
        p = s["p99"]
        check(set(p) == set(FIELDS) and 0 < p["rtt"] <= p["elapsed"] <= row["GET"]["max_ns"]
              and min(p.values()) >= 0 and (k == "storage" or p["data"] == 0), "path p99")
        # A histogram bin may straddle the budget. Its lower edge cannot
        # exceed the deadline if at least 99% of samples met the deadline.
        for field, misses in (("elapsed", s["late"]), ("rtt", s["rtt_only"] + s["both"])):
            upper = p[field]
            shift = max(0, upper.bit_length()-10)
            low = (upper >> shift) << shift
            check(upper >= TARGET if 100*misses > sum(totals) else low < TARGET, "path p99 and misses")
    def total(field):
        return sum(s[field] for s in splits.values())
    check(sum(sum(s["owners"]) for s in splits.values()) == row["GET"]["samples"] and
          total("late") == sum(w["late"] for w in row["windows"]) and
          all(total(f) == row["GET_LATE"][f] for f in LATE) and
          total("blocked_ns") == trace["blocked"] and total("later_ns") == trace["behind"]["GET"],
          "unreconciled GET path timing")


def report(items):
    from maintenance_report import verify
    check([(i["row"].get("cache_trial"), "trace" in i) for i in items] ==
          [(10, True), (10, False), (9, False), (9, True)] and
          len({i["row"]["digest"] for i in items}) == 1, "unmatched partial cache controls")
    print("| MiB | Trace | GET p99 µs | GET p99.9 ms | 8 KiB p99 µs | SET p99 µs | "
          "SIZ p99 µs | Late GETs | Prior replies s |")
    print("|---:|---|" + "---:|"*7)
    for item in items:
        verify(item)
        r = item["row"]
        check(r.get("fixture") == "file-nvme-tcp", "local controls only")
        trace = "yes" if "trace" in item else "no"
        print(f'| {r["info"]["cache_mib"]} | {trace} | {r["GET"]["p99_ns"]/1000:,.1f} | '
              f'{r["GET"]["p999_ns"]/1e6:,.3f} | {r["GET_8192"]["p99_ns"]/1000:,.1f} | '
              f'{r["SET"]["p99_ns"]/1000:,.1f} | {r["SIZ"]["p99_ns"]/1000:,.1f} | '
              f'{sum(w["late"] for w in r["windows"]):,} | {r["DISPATCH"]["blocked_ns"]/1e9:,.3f} |')
    print()
    print("| MiB | Path | GETs | GET p99 µs | RTT p99 µs | I/O p99 µs | Late | Late RTT | "
          "Late due to wait | Waiting s | Later GETs waiting s |")
    print("|---:|---|" + "---:|"*9)
    for item in items:
        if "trace" not in item:
            continue
        for k in COUNTERS:
            s = item["trace"]["paths"][k]
            t = s["p99"]
            print(f'| {item["row"]["info"]["cache_mib"]} | {k} | {sum(s["owners"]):,} | '
                  f'{t["elapsed"]/1000:,.1f} | {t["rtt"]/1000:,.1f} | {t["data"]/1000:,.1f} | '
                  f'{s["late"]:,} | {s["rtt_only"]+s["both"]:,} | {s["tipped"]:,} | '
                  f'{s["blocked_ns"]/1e9:,.3f} | {s["later_ns"]/1e9:,.3f} |')


if __name__ == "__main__":
    from pathlib import Path
    import argparse
    from pcie_queue import read

    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("results", type=Path)
    report(read(cli.parse_args().results))
