# SPDX-License-Identifier: BUSL-1.1
"""Bound prior-reply waits in the slowest 1% using only client window counters."""
from durable_report import check


def bin_floor(ns):
    shift = max(0, ns.bit_length()-10)
    return ns >> shift << shift


def validate_windows(row):
    windows, get, dispatch = row["windows"], row["GET"], row["DISPATCH"]
    p99 = get["p99_ns"]
    # Histogram returns the bin ceiling capped at the maximum. All values
    # at or above the p99 rank must reach at least the bottom of that bin.
    floor = bin_floor(p99)
    size = get["samples"] // 100
    check(windows and 0 < floor <= p99 <= get["max_ns"] and
          sum(w["gets"] for w in windows) == get["samples"] and
          max(w["max_ns"] for w in windows) == get["max_ns"] and
          [w["second"] for w in windows] == list(range(1, row["plan"]["seconds"]+1)),
          "incomplete client windows")
    check(all(sum(w[k] for w in windows) == dispatch[k] for k in ("blocked_ns", "other_ns"))
          and dispatch["blocked_ns"] + dispatch["other_ns"] == row["GET_SUM"]["dispatch_ns"],
          "inconsistent client waits")
    for w in windows:
        check(w["gets"] > 0 and min(w["blocked_ns"], w["other_ns"]) >= 0 and
              0 <= w["rtt_p99_ns"] <= w["p99_ns"] <= w["p999_ns"] <= w["max_ns"],
              "invalid GET window")
    return floor, size


def window_exceptions(w, floor, cap, other_ns):
    """Upper bound given a dispatch budget for at least this window."""
    # elapsed = blocked + other + RTT. For a request with less than
    # 80% blocked, 5*(other+RTT) > elapsed >= floor. Allow every RTT
    # above its own window p99 to be an exception. All others must
    # spend a strictly positive minimum of the other budget.
    minimum = floor // 5 + 1 - w["rtt_p99_ns"]
    return cap if minimum <= 0 else min(cap, w["gets"] // 100 + other_ns // minimum)


def bound(row):
    floor, size = validate_windows(row)
    check(size > 0, "empty slowest 1%")
    selected = []
    capacity = exceptions = 0
    for w in row["windows"]:
        n = w["gets"]
        if w["max_ns"] < floor:
            continue
        selected.append(w)
        # Bound how many of the tail requests could have arrived here.
        cap = n if w["p99_ns"] >= floor else n // 100 if w["p999_ns"] >= floor else n // 1000
        capacity += cap
        exceptions += window_exceptions(w, floor, cap, w["other_ns"])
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


def one_pause(longest, floor, slots):
    """Upper bounds per lane. The first affected GET must finish after the pause.

    Even if all of its latency was inside the pause, every later GET has
    at least another 1.25 ms of scheduled spacing per slot to discount.
    Try every phase of the repeating SET pattern. Maximize the waiting
    time and the count independently to avoid assuming a particular phase.
    """
    check(0 < floor <= longest and slots > 0, "invalid pause limits")
    best_time = best_count = 0
    for phase in range(20):
        if phase in (0, 7, 14):
            continue
        total = count = 0
        for distance in range(slots):
            duration = longest - distance*1_250_000
            if duration <= 0:
                break
            if (phase + distance) % 20 not in (0, 7, 14):
                total += duration
                count += 5*duration >= 4*floor
        best_time = max(best_time, total)
        best_count = max(best_count, count)
    return best_time, best_count


def contiguous(windows):
    groups = []
    for w in windows:
        if not groups or groups[-1][-1]["second"] + 1 != w["second"]:
            groups.append([])
        groups[-1].append(w)
    return groups


def pause_limits(row):
    floor, _, _, windows = bound(row)
    p = row["plan"]
    check(p["clients"] == 20 and "key_lanes" not in p and p["rate"] == 16000 and
          p["churn_ms"] == 100 and p["mixed_records"] == 1 and
          all(w["gets"] == 13600 and w["sets"] == 2400 for w in windows),
          "requires original serial client schedule")
    result = []
    for group in contiguous(windows):
        longest = max(w["max_ns"] for w in group)
        total, count = one_pause(longest, floor, len(group)*800)
        wait = sum(w["blocked_ns"] for w in group)
        result.append(dict(seconds=[w["second"] for w in group], longest=longest,
                           wait=wait, direct=min(wait, 20*total), reads=20*count))
    return result


def serial_tail(row):
    floor, n, _, windows = bound(row)
    p, load = row["plan"], row["LOAD"]
    check(p["clients"] == 20 and "key_lanes" not in p and p["rate"] == 16000
          and p["churn_ms"] == 100 and p.get("mixed_records") == 1
          and all(w["gets"] == 13600 and w["sets"] == 2400 and not w["refused"]
                  for w in row["windows"])
          and load["completed"] == 16000*p["seconds"] and load["drain_ns"] >= 0,
          "requires complete serial 85/15 schedule")
    return floor, n, windows


def successor_waits(row):
    """Count later GETs forced to wait at least the scheduled p99 bin floor."""
    floor, _, windows = serial_tail(row)
    check(row["LOAD"]["drain_ns"] < floor, "drain could hide a missing successor")
    results = []
    for group in contiguous(windows):
        marked = extra = 0
        for w in group:
            # Mark the largest rank set guaranteeing at least one later
            # GET. The first such follower is distinct for every mark.
            check(w["p99_ns"] <= w["p999_ns"], "inconsistent ranks")
            for duration, count in ((bin_floor(w["p99_ns"]), w["gets"]//100+1),
                                    (bin_floor(w["p999_ns"]), w["gets"]//1000+1), (w["max_ns"], 1)):
                slots = (duration - floor) // 1_250_000
                if slots < 2:
                    continue
                marked += count
                # The last mark in the last marked second guarantees
                # additional followers. No other mark can claim them.
                rounds, rest = divmod(slots, 20)
                extra = 17*rounds + min(sum((phase+i) % 20 not in (0, 7, 14) for i in range(1, rest+1))
                                       for phase in range(20) if phase not in (0, 7, 14)) - 1
                break
        # A guaranteed follower has latency >= floor, so cannot fall in
        # an intervening below-floor second. The drain excludes a missing
        # successor after the last scheduled slot.
        check((marked+extra)*floor <= sum(w["blocked_ns"] for w in group),
              "successors contradict recorded wait")
        results.append((group[0]["second"], group[-1]["second"], marked, extra))
    return results


def successor_report(row):
    print("| Scheduled seconds | Distinct next GETs | Additional GETs | Minimum total |")
    print("|---|---:|---:|---:|")
    for first, last, marked, extra in successor_waits(row):
        label = str(first) if first == last else f"{first}–{last}"
        print(f"| {label} | {marked} | {extra} | {marked+extra} |")


def pending_limits(row):
    """Minimum count of tail GETs due while k earlier tail GETs were unfinished."""
    floor, n, _ = serial_tail(row)
    load = row["LOAD"]
    tick = 1_250_000
    wait = row["DISPATCH"]["blocked_ns"]
    result = []
    for distance in (9, 20, 37):
        remaining = floor-distance*tick
        if remaining <= load["drain_ns"]:
            # The last tail read could lack one or more following slots.
            continue
        charges = [[floor-i*tick for i in range(1, distance+1) if (s+i)%20 not in (0, 7, 14)]
                   for s in range(20) if s not in (0, 7, 14)]
        full = min(map(sum, charges))
        for k in range(1, 5):
            # Charge each tail read through its kth tail successor or the
            # distance limit, whichever comes first. Each subsequent GET
            # pays at most k charges. If there is no kth successor in range
            # the full cost applies. Otherwise at least k GETs pay.
            base = min(sum(c[:k]) for c in charges)
            check(full > base and k*wait >= n*base, "inconsistent tail and waiting totals")
            far = (k*wait - n*base)//(full-base)
            # Pairs at a distance of k in tail order have equally many
            # starts and ends, including on short or empty connections.
            result.append(dict(distance=distance, k=k, remaining_ns=remaining, base_ns=base,
                               full_ns=full, minimum=max(0, n-far)))
    return result


def pending_report(row):
    print("| Slots | Earlier tail GETs | Wait at least ms | Base charge ms | "
          "Full charge ms | Tail GETs at least |")
    print("|---:|---:|---:|---:|---:|---:|")
    for item in pending_limits(row):
        if item["minimum"]:
            print(f'| {item["distance"]} | {item["k"]} | {item["remaining_ns"]/1e6:.6f} | '
                  f'{item["base_ns"]/1e6:.6f} | {item["full_ns"]/1e6:.6f} | {item["minimum"]:,} |')


def set_limits(row, *, optional=False):
    """Minimum inherited waits by distance from the latest SET on the same connection."""
    _, size, _, _ = bound(row)
    p, load, windows = row["plan"], row["LOAD"], row["windows"]
    writes, sums, waits = row["SET"], row["SET_SUM"], row["DISPATCH"]
    tick = 1_250_000
    n = writes["samples"]
    drain = load["drain_ns"]
    check(p["clients"] == 20 and "key_lanes" not in p and p["rate"] == 16000 and
          p["churn_ms"] == 100 and p.get("mixed_records") == 1 and
          all(w["gets"] == 13600 and w["sets"] == 2400 and not w["refused"] for w in windows)
          and n == 2400 * p["seconds"] and load["completed"] == n + row["GET"]["samples"]
          and sums["elapsed_ns"] == sums["dispatch_ns"] + sums["rtt_ns"]
          and 0 <= waits["after_set"] <= n and 0 <= drain, "needs complete serial 85/15 schedule")

    def low(ns):
        shift = max(0, ns.bit_length()-10)
        return ns >> shift << shift

    # A connection's SETs are six or seven ticks apart. Only the three
    # SETs in the final tick could lack an immediately following GET.
    half = n//2
    slow = waits["after_set"] + 3
    median = writes["p50_ns"]
    dispatch = low(writes["dispatch_p99_ns"])
    tail = row["GET"]["p99_ns"]
    check(0 <= median <= writes["p99_ns"] <= writes["p999_ns"] <= writes["max_ns"]
          and 0 <= dispatch <= writes["p99_ns"], "wrong SET ranks")
    if median > tick or slow > half or min(tail, dispatch-5*tick) <= drain:
        # Fast dispatch or a long final drain can preclude this comparison.
        # Direct recordings still measure the waits and the expiry decisions.
        check(optional, "outside median, tail or end-of-run assumptions")
        return []
    # At most slow SETs exceeded one tick. At least half took at most median.
    # Bound sum(min(elapsed, k*tick)) before subtracting it from sum(elapsed).
    short = half*median + (n-half-slow)*tick
    # The first GET after a SET is in the same or following second. Its
    # maximum bounds the SET even if the SET began late. If there is no
    # following GET use the observed drain beyond the last deadline.
    seconds = []
    for i, w in enumerate(windows):
        first = windows[i+1]["max_ns"] if i+1 < len(windows) else drain
        ceiling = tick + max(w["max_ns"], first)
        floor = low(w["set_p99_ns"])
        check(0 <= floor <= ceiling, "SET p99 inconsistent with following GETs")
        seconds.append((floor, ceiling, w["sets"]//100+1))

    results = []
    for k in range(1, 6):
        gap = k*tick
        # A missing kth GET would have been due at or beyond the deadline.
        # Its fictitious wait is at most drain. There are 3*k such slots.
        ack = max(0, sums["elapsed_ns"] - short - slow*gap - 3*k*drain)
        count = n//100 + 1
        sent = count * (dispatch-gap)
        # Exceed the overall GET p99 bin CEILING strictly, including if
        # the GET itself were instantaneous. Never count the same SET twice
        # at a given distance. Add only seconds incapable of containing
        # any SET from the selected whole-run quantile.
        cutoff = tail + gap
        extra = [(cap, num) for floor, cap, num in seconds if floor > cutoff]
        past = sum(num for _, num in extra)
        for field, denom in (("p99_ns", 100), ("p999_ns", 1000)):
            threshold = low(writes[field])
            if threshold > cutoff:
                past = max(past, n//denom+1 + sum(num for cap, num in extra if cap < threshold))
        results.append(dict(k=k, before_send=sent, before_ack=max(sent, ack),
                            at_send=dispatch-gap, reads=count, past=past))
    check(sum(r["before_ack"] for r in results) <= waits["blocked_ns"]
          and sum(r["past"] for r in results) <= size, "impossible inherited waits")
    return results


def set_report(row):
    values = set_limits(row)
    print("| Following GET | Wait by SET send, ms per read | Reads at that bound | "
          "Cumulative wait by send, s | Cumulative wait by ACK, s | Beyond GET p99 by ACK |")
    print("|---|---:|---:|---:|---:|---:|")
    # Round durations down so every displayed minimum remains conservative.
    for r in [*values, dict(k="Total", **{key: sum(v[key] for v in values)
                                         for key in ("reads", "before_send", "before_ack", "past")})]:
        delay = f'{r["at_send"]/1e6:.6f}' if "at_send" in r else ""
        print(f'| {r["k"]} | {delay} | {r["reads"]:,} | {r["before_send"]//10**6/1000:.3f} | '
              f'{r["before_ack"]//10**6/1000:.3f} | {r["past"]:,} |')


def pause_report(row):
    limits = pause_limits(row)
    print("| Scheduled seconds | Longest GET ms | All waiting s | One pause per connection, s | "
          "Direct share at most | GETs at 80% of bin floor, at most |")
    print("|---|---:|---:|---:|---:|---:|")
    for group in limits:
        seconds = "–".join(map(str, group["seconds"]))
        wait, direct = group["wait"], group["direct"]
        print(f'| {seconds} | {group["longest"]/1e6:.3f} | {wait/1e9:,.3f} | {direct/1e9:,.3f} '
              f'| {direct/max(wait, 1):.2%} | {group["reads"]:,} |')
    wait = sum(g["wait"] for g in limits)
    direct = sum(g["direct"] for g in limits)
    reads = sum(g["reads"] for g in limits)
    print(f"| All | | {wait/1e9:,.3f} | {direct/1e9:,.3f} | {direct/max(wait, 1):.2%} | {reads:,} |")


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


def retransmit_counts(row):
    """Both deltas cover at least preload and the entire scheduled client run."""
    from wire_hosts import same_pair
    same_pair([row],required=True)
    p = row["plan"]
    counts = row["client_retransmits"],row["server_retransmits"]
    check(row["route"] == "mtls" and row["tls"] and row["info"]["scratch_pcie"]
          and row["LOAD"]["completed"] == p["seconds"]*p["rate"]
          and min(row["elapsed_ns"],row["server_elapsed_ns"]) >= p["seconds"]*10**9
          and all(type(n) is int and n >= 0 for n in counts), "invalid TCP observation")
    return counts


def guarded_runs(root):
    """Include four short traces and four long controls, counting each region once."""
    import json
    trials = set()
    suites = ("cycle-pcie", "cycle-pcie-space", "cycle-pcie-sockets", "cycle-pcie-minute",
              "pcie-maintenance", "pcie-commands", "rotation", "cache", "partial", "paired-rotation",
              "delivery-cache", "duty", "reclaim-probes", "source", "reply-slots", "reply-tcp")
    files = [root/f"gce-{suite}.jsonl" for suite in suites]
    files.extend(root/"pipeline"/name for name in
                 ("hosts.jsonl","compact.jsonl","sustain.jsonl","probes.jsonl","polls.jsonl"))
    for path in files:
        for record in map(json.loads, path.read_text().splitlines()):
            r = record.get("row", record)
            key = r["case"], r["elapsed_ns"], r["server_elapsed_ns"]
            check(r["checked"] == r["plan"]["keys"] == 58000 and key not in trials,
                  "missing recovery or duplicated SSD measurement")
            trials.add(key)
            yield r


def retransmission_report(original, root):
    """Compare counters for the original failure and the distinct guarded SSD restarts."""
    from pcie_wait import misses
    groups = [[], []]
    guarded = list(guarded_runs(root))
    for r in guarded:
        groups[any(retransmit_counts(r))].append(r)
    check(guarded and all(groups) and "failure" in original and "checked" not in original,
          "incomplete SSD coverage")
    floor = validate_windows(original)[0]
    yield "| Runs | Count | Client Δ | Server Δ | Highest GET p99 ms | Longest GET ms | Max ≥ original floor | p99 ≥ original floor |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|"
    for label,rows in zip(("Original","Guarded, both zero","Guarded, either positive"),
                          ([original],*groups),strict=True):
        client,server = map(sum,zip(*(retransmit_counts(r) for r in rows)))
        reads = [r["GET"] for r in rows]
        yield (f"| {label} | {len(rows)} | {client} | {server} | "
               f"{max(g['p99_ns'] for g in reads)/1e6:.3f} | {max(g['max_ns'] for g in reads)/1e6:.3f} | "
               f"{sum(g['max_ns'] >= floor for g in reads)} | {sum(g['p99_ns'] >= floor for g in reads)} |")
    yield ""
    yield "| Rate/s | Cache MiB | Minutes | Scheduled p99 passed | RTT p99 passed | Fewest RTT misses | Best 1 KiB RTT p99 µs | Best 4 KiB | Best 8 KiB |"
    yield "|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    all_minutes = [r for r in guarded if r["plan"]["seconds"] == 60]
    check(all_minutes and all(r["GET"]["samples"] == r["plan"]["rate"]*51 for r in all_minutes),
          "wrong minute mix")
    def group(r):
        return r["plan"]["rate"],r["info"]["cache_mib"]
    for rate,cache in sorted(set(map(group,all_minutes))):
        minutes = [r for r in all_minutes if group(r) == (rate,cache)]
        budget = rate*51//100
        rtt, scheduled = zip(*(misses(r) for r in minutes))
        best = [min(r[f"GET_{size}"]["rtt_p99_ns"] for r in minutes) for size in (1024, 4096, 8192)]
        yield (f"| {rate:,} | {cache} | {len(minutes)} | {sum(n <= budget for n in scheduled)} | "
               f"{sum(n <= budget for n in rtt)} | {min(rtt):,} | "
               + " | ".join(f"{n/1000:,.1f}" for n in best) + " |")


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
    mode = cli.add_mutually_exclusive_group()
    mode.add_argument("--tcp", action="store_true", help="compare TCP retransmit counters in SSD runs")
    mode.add_argument("--pending", action="store_true", help="bound earlier slow GETs pending at arrival")
    mode.add_argument("--successors", action="store_true", help="bound following GETs delayed by the full p99 floor")
    mode.add_argument("--sets", action="store_true", help="bound waits before earlier SETs were sent and acknowledged")
    mode.add_argument("--pauses", action="store_true", help="bound one interruption per lane per burst")
    cli.add_argument("--compare", type=Path, help="paired maintenance JSONL")
    args = cli.parse_args()
    original = json.loads(args.result.read_text())
    if args.tcp:
        print("\n".join(retransmission_report(original,args.result.parent)))
    elif args.pending:
        pending_report(original)
    elif args.successors:
        successor_report(original)
    elif args.sets:
        set_report(original)
    elif args.pauses:
        pause_report(original)
    else:
        report(original)
    if args.compare:
        runs = list(map(json.loads, args.compare.read_text().splitlines()))
        compare(original, controls(args.result.parent) + [(i["run"], i["row"]) for i in runs])
