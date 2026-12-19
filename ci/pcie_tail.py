# SPDX-License-Identifier: BUSL-1.1
"""Bound prior-reply waits in the slowest 1% using only client window counters."""
from durable_report import check


def bound(row):
    windows, get, dispatch = row["windows"], row["GET"], row["DISPATCH"]
    p99 = get["p99_ns"]
    # Histogram returns the bin ceiling capped at the maximum. All values
    # at or above the p99 rank must reach at least the bottom of that bin.
    shift = max(0, p99.bit_length() - 10)
    floor = p99 >> shift << shift
    size = get["samples"] // 100
    check(size > 0 and 0 < floor <= get["max_ns"] and
          sum(w["gets"] for w in windows) == get["samples"] and
          max(w["max_ns"] for w in windows) == get["max_ns"] and
          [w["second"] for w in windows] == list(range(1, row["plan"]["seconds"]+1)),
          "incomplete client windows")
    check(all(sum(w[k] for w in windows) == dispatch[k] for k in ("blocked_ns", "other_ns"))
          and dispatch["blocked_ns"] + dispatch["other_ns"] == row["GET_SUM"]["dispatch_ns"],
          "inconsistent client waits")
    selected = []
    capacity = exceptions = 0
    for w in windows:
        n = w["gets"]
        check(n > 0 and min(w["blocked_ns"], w["other_ns"]) >= 0 and
              0 <= w["rtt_p99_ns"] <= w["p99_ns"] <= w["p999_ns"] <= w["max_ns"],
              "invalid GET window")
        if w["max_ns"] < floor:
            continue
        selected.append(w)
        # Bound how many of the tail requests could have arrived here.
        cap = n if w["p99_ns"] >= floor else n // 100 if w["p999_ns"] >= floor else n // 1000
        capacity += cap
        # elapsed = blocked + other + RTT. For a request with less than
        # 80% blocked, 5*(other+RTT) > elapsed >= floor. Allow every RTT
        # above its own window p99 to be an exception. All others must
        # spend a strictly positive minimum of that window's other budget.
        minimum = floor // 5 + 1 - w["rtt_p99_ns"]
        exceptions += cap if minimum <= 0 else min(cap, n // 100 + w["other_ns"] // minimum)
    check(capacity >= size, "window ranks cannot account for the overall tail")
    return floor, size, max(0, size-exceptions), selected


def report(row):
    floor, size, minimum, windows = bound(row)
    print(f'At least **{minimum:,} of the slowest {size:,} GETs** spent at least 80% of their '
          f'elapsed time waiting for earlier replies. The p99 bin starts at {floor:,} ns.')
    print()
    print("| Scheduled second | GET p99 ms | Dispatch p99 ms | RTT p99 ms | Longest GET ms | "
          "Blocked GET time s | Other dispatch s | Backlog at end |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|")
    for w in windows:
        values = [w[k]/1e6 for k in ("p99_ns", "dispatch_p99_ns", "rtt_p99_ns", "max_ns")]
        values.extend(w[k]/1e9 for k in ("blocked_ns", "other_ns"))
        print(f'| {w["second"]} | ' + " | ".join(f"{n:.3f}" for n in values) + f' | {w["backlog"]} |')


if __name__ == "__main__":
    import argparse
    import json
    from pathlib import Path
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("result", type=Path)
    report(json.loads(cli.parse_args().result.read_text()))
