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


def stalled_connections(row, second, age_ns):
    """Minimum connections with any unfinished command older than age_ns."""
    p = row["plan"]
    check(p["clients"] == 20 and "key_lanes" not in p and p["rate"] == 16000 and
          p["churn_ms"] == 100 and p.get("mixed_records") == 1 and
          1 <= second <= len(row["windows"]) and age_ns >= 0,
          "requires the original 20-connection schedule")
    target = row["windows"][second-1]["backlog"]
    check(target >= 0, "negative backlog")
    gains = []
    # Each lane is sequential. Count backwards until a command whose
    # latency ceiling proves it had already finished at the boundary.
    for lane in range(20):
        capacity = young = 0
        for slot in range(second*16000 - 20 + lane, -1, -20):
            age = second * 10**9 - slot * 62500
            write = (lane + slot // 20) % 20 in (0, 7, 14)
            ceiling = row["SET"]["max_ns"] if write else row["windows"][slot//16000]["max_ns"]
            if age >= ceiling:
                break
            capacity += 1
            young += age <= age_ns
        # First allow every connection to have all its young arrivals
        # unfinished, then let the largest remaining capacities go first.
        target -= young
        gains.append(capacity - young)
    count = 0
    for extra in sorted(gains, reverse=True):
        if target <= 0:
            break
        target -= extra
        count += 1
    check(target <= 0, "backlog exceeds the latency ceilings")
    return count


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

    print()
    print("| End of second | Due and unfinished | Connections | With work >20 ms old | "
          "With work >40 ms old | With work >47 ms old |")
    print("|---:|---:|---:|---:|---:|---:|")
    for w in windows:
        if w["backlog"] > row["plan"]["clients"]:
            counts = [stalled_connections(row, w["second"], ms*10**6) for ms in (0, 20, 40, 47)]
            print(f'| {w["second"]} | {w["backlog"]} | ' + " | ".join(map(str, counts)) + " |")


def compare(original, repeats):
    """Freeze the affected windows and the original p99 bin before checking repeats."""
    floor, _, _, chosen = bound(original)
    selected = {w["second"] for w in chosen}
    check(selected and len(selected) < len(original["windows"]), "no burst contrast")
    print()
    print("| Run | GET p99 ms | Longest GET ms | Seconds reaching original bin | "
          "Peak backlog | Wait in original burst seconds |")
    print("|---|---:|---:|---:|---:|---:|")
    for label, row in [("First", original), *repeats]:
        p, m = row["plan"], row["info"]
        check({k: v for k, v in p.items() if k not in ("poll_gaps", "stream_slots")} ==
              original["plan"] and row["case"].startswith("cycle-nativeinline") and
              row["digest"] == original["digest"] and not row["CAPACITY"]["refused"] and
              row["route"] == "mtls" and not row["ADMISSION"]["hz"] and m["scratch_pcie"] and
              m["nvme_namespace_pages"] == 131072 and m["checkpoints"] > 0 and
              m["durability"] == "durable", "different control workload")
        bound(row)
        windows = row["windows"]
        peak = max(w["backlog"] for w in windows)
        hits = sum(w["max_ns"] >= floor for w in windows)
        share = sum(w["blocked_ns"] for w in windows if w["second"] in selected)
        print(f'| {label} | {row["GET"]["p99_ns"]/1e6:.3f} | {row["GET"]["max_ns"]/1e6:.3f} | '
              f'{hits} | {peak} | {100*share/row["DISPATCH"]["blocked_ns"]:.1f}% |')


def controls(root):
    import json
    selected = []
    for suffix, slots in [("", (1, 8)), ("-space", (9, 16)), ("-sockets", (17, 24)), ("-minute", (25,))]:
        for line in (root/f"gce-cycle-pcie{suffix}.jsonl").read_text().splitlines():
            row = json.loads(line)
            if row["info"]["scratch_slot"] in slots:
                selected.append((f'Slot {row["info"]["scratch_slot"]}', row))
    check(len(selected) == 7, "missing original controls")
    return selected


if __name__ == "__main__":
    import argparse
    import json
    from pathlib import Path
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("result", type=Path)
    cli.add_argument("--compare", type=Path, help="paired maintenance JSONL")
    args = cli.parse_args()
    original = json.loads(args.result.read_text())
    report(original)
    if args.compare:
        runs = list(map(json.loads, args.compare.read_text().splitlines()))
        compare(original, controls(args.result.parent) + [(i["run"], i["row"]) for i in runs])
