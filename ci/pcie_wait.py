# SPDX-License-Identifier: BUSL-1.1
"""Bound GET p99 after subtracting waits for earlier replies, from counters alone."""
import json

from durable_report import check
from pcie_tail import validate_windows


def bin_floor(ns):
    shift = max(0, ns.bit_length()-10)
    return ns >> shift << shift


def exceeding(window, threshold, removed):
    """Upper bound on the number strictly above threshold after removing a percentage."""
    # Sorted by descending original latency. Every rank in a tier has the
    # corresponding latency ceiling. RTT outliers may be anywhere in this order.
    n = window["gets"]
    tiers = ((window["max_ns"], n//1000),
             (window["p999_ns"], n//100-n//1000),
             (window["p99_ns"], n-n//100))
    available = window["other_ns"]
    possible = paid = 0
    for limit, count in tiers:
        if limit <= threshold:
            break
        possible += count
        if not removed:
            continue
        # 100 * remaining = (100-removed)*elapsed + removed*(RTT+other).
        # For a non-exceptional RTT, find the smallest integer other
        # dispatch time that could put this rank strictly over the limit.
        cost = max(0, (100*threshold - (100-removed)*limit)//removed + 1 - window["rtt_p99_ns"])
        take = min(count, available//cost) if cost else count
        paid += take
        available -= take*cost
    # Costs increase as ceilings fall. Even the cheapest possible allocation
    # cannot buy more than 'paid' non-exceptions. Grant all RTT exceptions free.
    return min(possible, paid+n//100) if removed else possible


def interval(row, removed):
    """Enclose the exact nearest-rank p99 in integer ns, rounding outwards."""
    check(type(removed) is int and 0 <= removed <= 100, "bad percentage")
    floor, tail = validate_windows(row)
    get = row["GET"]
    check(0 <= get["rtt_p99_ns"] <= get["p99_ns"] and
          row["GET_SUM"]["elapsed_ns"] == row["GET_SUM"]["dispatch_ns"] + row["GET_SUM"]["rtt_ns"]
          and all(0 <= w["other_ns"] + w["blocked_ns"] <= w["gets"]*w["max_ns"]
                  for w in row["windows"]), "bad component times")
    lower = max(bin_floor(get["rtt_p99_ns"]), (100-removed)*floor//100)
    # A reduction never increases any latency. The global p99 is therefore
    # a valid cap even if the window summaries alone cannot establish it.
    lo, hi = -1, get["p99_ns"]
    while hi-lo > 1:
        mid = (hi+lo)//2
        if sum(exceeding(w, mid, removed) for w in row["windows"]) <= tail:
            hi = mid
        else:
            lo = mid
    check(lower <= hi, "inconsistent GET ranks")
    return lower, hi


def misses(row):
    late = row["GET_LATE"]
    check(all(type(late[k]) is int and late[k] >= 0
              for k in ("both", "dispatch_only", "rtt_only", "combined")), "bad miss count")
    rtt = late["rtt_only"] + late["both"]
    all_late = sum(w["late"] for w in row["windows"])
    check(all_late == rtt + late["combined"] + late["dispatch_only"]
          and all_late <= row["GET"]["samples"], "inconsistent deadline counters")
    return rtt, all_late


def no_prior_wait(row):
    low, high = interval(row, 100)
    minimum, maximum = misses(row)
    return dict(p99_lower_ns=low, p99_upper_ns=high, late_lower=minimum, late_upper=maximum)


def controls():
    from pcie_staging import SOURCE
    from queue_origins import recordings, verify

    # Compare against an independent per-request replay, allowing for
    # histogram rounding of the observed solo p99.
    results = (SOURCE.parent/"queue-origins.jsonl").read_text().splitlines()
    for line, item in zip(results, recordings(), strict=True):
        result, row = json.loads(line), item["row"]
        verify(result, item)
        low, high = interval(row, 100)
        measured = result["solo_p99_ns"]
        minimum, maximum = misses(row)
        check(low <= measured and bin_floor(measured) <= high, "replay outside bounds")
        check(minimum <= result["solo_late"] <= maximum, "replayed deadline misses outside bounds")
        yield low, measured, high


def dispatch_bound(group, windows, wait_ns):
    """Minimum GETs waiting at least wait_ns before send, at the group's dispatch p99 or above."""
    d = group["dispatch_p99_ns"]
    floor = bin_floor(d)
    check(0 <= d <= group["p99_ns"] <= group["max_ns"] and group["samples"] > 0
          and wait_ns > 0, "bad dispatch rank")
    # Include the nearest-rank p99 sample itself. Every such GET occurred
    # in a window whose maximum elapsed time reached the dispatch floor.
    count = group["samples"] // 100 + 1
    selected = [w for w in windows if w["max_ns"] >= floor]
    check(sum(w["gets"] for w in selected) >= count, "inconsistent dispatch windows")
    budget = sum(w["other_ns"] for w in selected)
    # A shorter prior wait is at most wait_ns-1 in integer nanoseconds.
    cost = floor - wait_ns + 1
    minimum = max(0, count - budget // cost) if cost > 0 else 0
    return floor, count, budget, minimum


def dispatch_report(row):
    validate_windows(row)
    for parts in (("GET_HIT", "GET_MISS"), ("GET_1024", "GET_4096", "GET_8192")):
        check(sum(row[k]["samples"] for k in parts) == row["GET"]["samples"]
              and max(row[k]["max_ns"] for k in parts) == row["GET"]["max_ns"]
              and all(sum(row[k+"_SUM"][field] for k in parts) == total
                      for field, total in row["GET_SUM"].items()), "inconsistent GET groups")
    yield "| GET group | GETs | Scheduled p99 ms | Before send p99 floor ms | At or above that rank | Waited ≥40 ms for earlier replies, at least |"
    yield "|---|---:|---:|---:|---:|---:|"
    for label, key in (("All", "GET"), ("1 KiB", "GET_1024"), ("4 KiB", "GET_4096"),
                       ("8 KiB", "GET_8192"), ("Hit", "GET_HIT"), ("Miss", "GET_MISS")):
        g = row[key]
        floor, count, _, minimum = dispatch_bound(g, row["windows"], 40_000_000)
        yield (f"| {label} | {g['samples']:,} | {g['p99_ns']/1e6:.6f} | {floor/1e6:.6f} | "
               f"{count:,} | {minimum:,} |")


def report(row):
    yield "| Prior wait subtracted | GET p99 lower bound (ms) | GET p99 upper bound (ms) |"
    yield "| ---: | ---: | ---: |"
    for pct in (0, 25, 50, 75, 90, 99, 100):
        low, high = interval(row, pct)
        yield f"| {pct}% | {low/1e6:.6f} | {high/1e6:.6f} |"


if __name__ == "__main__":
    from pcie_staging import SOURCE
    original = json.loads(SOURCE.read_text())
    print("\n".join(report(original)))
    print("\n".join(dispatch_report(original)))
    print("Deadline misses after full subtraction", misses(original))
    print("Independent comparisons", len(list(controls())))
