# SPDX-License-Identifier: BUSL-1.1
"""Compare scheduled reads, published cleanup and resumed traffic on matched live images."""
import argparse
import json
from pathlib import Path
from statistics import median

import client_placement
from drain_report import load
from durable_report import check
from pcie_wait import bin_floor, dispatch_bound
from read_interval import DUTY_ORDERS, NS, ORDERS
from stream_check import TARGET_NS, fields, meets_deadline


def missed_seconds(windows, blocked):
    """Lower bound on late GETs without direct prior-reply waits in each failing second."""
    for w in windows:
        if meets_deadline(w["gets"], w["late"], w["p99_ns"], w["max_ns"]):
            continue
        # Give this second every late GET that waited in the entire run.
        # Each counted wait also consumes at least one ns from this window.
        waited = min(blocked, w["late"], w["blocked_ns"])
        yield dict(w, allowance=w["gets"]//100, no_wait=w["late"] - waited)


def tail_bounds(failures, delay):
    """Lower bounds with the same requests, schedule and recorded reply times."""
    # A GET waiting at least 10 ms is always late. Treat all 'other'
    # dispatch time in each second as available to its slowest 1%.
    waits = rtt = dispatch = 0
    rtt_gets = dispatch_gets = 0
    costs = []
    for w in failures:
        floor, count, budget, minimum = dispatch_bound(dict(w, samples=w["gets"]), [w], 10_000_000)
        check(floor*count <= budget + w["blocked_ns"], "insufficient window dispatch time")
        check(minimum * 10_000_000 <= w["blocked_ns"], "insufficient window wait time")
        waits += minimum
        if floor >= TARGET_NS:
            dispatch += 1
            dispatch_gets += count
        if bin_floor(w["rtt_p99_ns"]) >= TARGET_NS:
            rtt += 1
            rtt_gets += count
        elif w["no_wait"] <= w["allowance"]:
            costs.append(w["late"] - w["allowance"])
    check(rtt_gets <= delay["rtt_only"] + delay["both"]
          and dispatch_gets <= delay["dispatch_only"] + delay["both"], "too few late GET components")
    check(waits <= delay["blocked"] and waits*10_000_000 <= delay["blocked_ns"],
          "insufficient late GET waits")
    # Credit every late GET with a prior wait as if it would now pass.
    # The same GET cannot be credited in two separate arrival windows.
    remaining = delay["blocked"]
    still_missed = len(failures)
    for cost in sorted(costs):
        if cost > remaining:
            break
        remaining -= cost
        still_missed -= 1
    return dict(rtt=rtt, dispatch=dispatch, still_missed=still_missed, waits=waits)


def tail_table(trials):
    yield "| Run | Failed s | RTT alone ≥ | Dispatch alone ≥ | After removing prior waits ≥ | GETs waiting ≥10 ms, at least | Peak second | GET p99 µs | Dispatch p99 µs | RTT p99 µs |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for t in trials:
        r = t["read_interval"]
        bounds = r["tail_bounds"]
        peak = max(r["failures"], key=lambda w: w["p99_ns"], default=None)
        times = "— | — | — | —"
        if peak:
            times = (f'{peak["second"]} | {peak["p99_ns"]/1000:,.1f} | '
                     f'{peak["dispatch_p99_ns"]/1000:,.1f} | {peak["rtt_p99_ns"]/1000:,.1f}')
        yield (f'| {t["trial"]} | {t["missed"]} | {bounds["rtt"]} | {bounds["dispatch"]} | '
               f'{bounds["still_missed"]} | {bounds["waits"]:,} | {times} |')


def prior_wait_ranges(windows, delay):
    """Bound the late GETs that waited on a previous reply in each scheduled second."""
    # An overlapping GET waits at least one ns. Only late GETs from a
    # second with some such wait can consume the run-wide late count.
    caps = [min(w["late"], w["blocked_ns"]) for w in windows]
    capacity = sum(caps)
    total_ns = sum(w["blocked_ns"] for w in windows)
    count, ns = delay["blocked"], delay["blocked_ns"]
    check(0 <= count <= capacity and count <= ns <= total_ns and bool(count) == bool(ns),
          "impossible late wait totals")
    ranges = []
    for w, cap in zip(windows, caps, strict=True):
        # Even assigning all the other seconds' waits to late GETs
        # can leave some time here. No wait exceeds that GET's latency.
        remaining = max(0, ns - (total_ns - w["blocked_ns"]))
        maximum = w["max_ns"]
        low = max(count - (capacity - cap), (remaining + maximum-1)//maximum)
        high = min(count, cap)
        check(low <= high, "impossible late waits in one second")
        ranges.append((low, high))
    required = sum(lo for lo, _ in ranges)
    check(required <= count, "inconsistent late wait bounds")
    return [(lo, min(hi, count - required + lo)) for lo, hi in ranges]


def read_windows(folder, trial, capture=None):
    """Identify seconds with evidence of at least one new cleanup publication."""
    sample_rows = json.loads((folder/"verified.json").read_text())["read_interval"]["samples"]
    with (folder/"stream.txt").open(encoding="ascii") as log:
        windows = [fields(line.split()[1:]) for line in log if line.startswith("WINDOW ")]
    first, reads, resumed = trial["read_interval"]["phases"]
    rate = windows[0]["gets"] + windows[0]["sets"]
    half = (first["gets"] + first["sets"])//rate
    check(first["sets"] == resumed["sets"] == 3*rate*half//20, "unequal mixed halves")
    bounds = prior_wait_ranges(windows, trial["read_interval"]["delay"])
    if capture:
        selected = windows[capture["first"]-1:capture["last"]]
        trial["selected"] = selected
        if "capture" in trial:
            for detail, w in zip(trial["capture"]["windows"], selected, strict=True):
                low, high = bounds[w["second"]-1]
                check(low <= detail["after_get"] + detail["after_set"] <= high,
                      "recorded waits outside full-run bounds")
                check(detail["late_without_wait"] >= w["late"] - high,
                      "too many recovered deadlines")
    pause = windows[half:-half]
    check(sum(w["gets"] for w in pause) == reads["gets"] and not any(w["sets"] for w in pause),
          "wrong read-only windows")
    elapsed = trial["read_interval"]["confirmed_ns"]
    confirmed = None if elapsed is None else first["last_set_ns"] + elapsed
    last_sample = sample_rows[-1]["start_ns"]
    result = []
    for i, w in enumerate(pause):
        # Both INFO requests must start and finish during this same
        # scheduled second. The counters are cross-owner snapshots.
        begin, end = (half+i)*NS, (half+i+1)*NS
        within = [s for s in sample_rows if begin <= s["start_ns"] <= s["end_ns"] <= end]
        commits = 0
        if len(within) >= 2:
            commits = sum(b["ring_async_commits"] - a["ring_async_commits"]
                          for a, b in zip(within[0]["owners"], within[-1]["owners"], strict=True))
        result.append(dict(w, elapsed=i+1, commits=commits, prior_waits=bounds[half+i],
                           quiet=confirmed is not None and confirmed <= begin and end <= last_sample))
    return result, list(missed_seconds(windows, trial["read_interval"]["delay"]["blocked"]))


def summarize(windows):
    return dict(median_ns=median(w["p99_ns"] for w in windows) if windows else None,
                median_rtt_ns=median(w["rtt_p99_ns"] for w in windows) if windows else None,
                windows=len(windows), lower_bound=sum(w["commits"] for w in windows),
                gets=sum(w["gets"] for w in windows), late=sum(w["late"] for w in windows),
                missed=sum(not meets_deadline(w["gets"], w["late"], w["p99_ns"], w["max_ns"])
                           for w in windows), worst=max((w["p99_ns"] for w in windows), default=None))


def compare(folder, order):
    check(order in ORDERS, "need matched runs at the same trigger")
    trials = load(folder, order)
    match_windows(folder, trials, order)
    for t in trials:
        r = t["read_interval"]
        # A SET carries an eight-byte key and a full value. Include
        # the final drain and count only relocated data as copies.
        logical = (8 + 8192) * r["phases"][2]["sets"]
        r["resumed_ratio"] = r["resumed"] / logical
        r["copy_ratio"] = r["resumed_copied"] * 4096 / logical
        check(not r["quiet"]["lower_bound"] and 0 <= r["copy_ratio"] < r["resumed_ratio"],
              "unbalanced quiet period or resumed traffic")
    return trials


def match_windows(folder, trials, order):
    """Match observed work independently of whether the drain finished."""
    pauses = {}
    capture = next((t["capture"] for t in trials if "capture" in t), None)
    for i in range(0, len(trials), 2):
        pair = trials[i:i+2]
        check(all("read_interval" in t for t in pair) and pair[0]["trial_pct"] == pair[1]["trial_pct"],
              "expected a fixed trigger and continuous reads in both runs")
        if order in client_placement.PRIORITY:
            ordinary, paced = sorted(pair, key=lambda t: "due_sends" in t)
            check(ordinary["client_cpus"] == paced["client_cpus"] and
                  "due_sends" not in ordinary and "due_sends" in paced and
                  all("pacing" in t and "preparation" in t for t in pair), "unmatched send priority")
        elif order in client_placement.PREPARATION:
            ordinary, paced = sorted(pair, key=lambda t: "preparation" in t)
            check(ordinary["client_cpus"] == paced["client_cpus"] and
                  "preparation" not in ordinary and "preparation" in paced and
                  "pacing" in ordinary and "pacing" in paced, "unmatched payload preparation")
        elif order in client_placement.ORDERS:
            ordinary, paced = sorted(pair, key=lambda t: t["client_cpus"] != client_placement.ORIGINAL)
            check("pacing" in ordinary and "pacing" in paced, "need page pacing in both placements")
        elif order in DUTY_ORDERS:
            ordinary, paced = sorted(pair, key=lambda t: t["read_interval"]["duty"]["pct"])
            check("pacing" in ordinary and "pacing" in paced, "need page pacing for both idle drains")
        else:
            ordinary, paced = sorted(pair, key=lambda t: "pacing" in t)
            check("pacing" not in ordinary and "pacing" in paced, "expected one paced run")
        windows, paced_misses = read_windows(folder/paced["trial"], paced, capture)
        control, ordinary_misses = read_windows(folder/ordinary["trial"], ordinary, capture)
        matched = [w["elapsed"] for w in windows if w["commits"]]
        quiet = [w["elapsed"] for w, other in zip(windows, control, strict=True)
                 if w["quiet"] and other["quiet"]]
        if order in DUTY_ORDERS:
            # Distinguish changing the cadence from extending the drain.
            # A second without sampled commits need not be quiet.
            both = [w["elapsed"] for w in control if w["elapsed"] in matched and w["commits"]]
            extra = [w["elapsed"] for w in control if w["elapsed"] in matched and w["quiet"]]
        for t, periods, failures in ((ordinary, control, ordinary_misses), (paced, windows, paced_misses)):
            check(len(failures) == t["missed"], "inconsistent failed windows")
            r = t["read_interval"]
            if order in client_placement.PINNED:
                pauses[t["trial"]] = periods
            r["failures"] = failures
            r["tail_bounds"] = tail_bounds(failures, r["delay"])
            r["matched"] = summarize([w for w in periods if w["elapsed"] in matched])
            r["indices"] = matched
            r["quiet"] = summarize([w for w in periods if w["elapsed"] in quiet])
            r["quiet_indices"] = quiet
            if order in DUTY_ORDERS:
                for name, indices in (("both", both), ("extra", extra)):
                    r[name] = summarize([w for w in periods if w["elapsed"] in indices])
                    r[name]["indices"] = indices
    if pauses:
        # Post hoc, use the same elapsed second across *all* controls
        # and prepared runs. A tie selects the earliest such second.
        peak = max(zip(*(pauses[t["trial"]] for t in trials), strict=True),
                   key=lambda group: sum(w["late"] for w in group))
        for trial, window in zip(trials, peak, strict=True):
            trial["read_interval"]["pause_peak"] = window


def latency(data):
    if not data["windows"]:
        return "— | —"
    return f'{data["median_ns"]/1000:,.1f} | {data["median_rtt_ns"]/1000:,.1f}'


def phase_table(trials):
    yield "| Run | First GET p99 µs | Read-only GET p99 µs | Resumed GET p99 µs | First SET p99 µs | Resumed SET p99 µs |"
    yield "|---|---:|---:|---:|---:|---:|"
    for t in trials:
        first, reads, resumed = t["read_interval"]["phases"]
        cols = [first["p99_ns"], reads["p99_ns"], resumed["p99_ns"],
                first["set_p99_ns"], resumed["set_p99_ns"]]
        yield f'| {t["trial"]} | ' + " | ".join(f"{n/1000:,.1f}" for n in cols) + " |"


def timing_table(trials):
    yield "| Run | GETs ≥250 µs | RTT only | Dispatch only | Both | Sum only | Waited on GET | Waited on SET | Late with prior wait | Slowest GET µs |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for t in trials:
        r = t["read_interval"]
        d = r["delay"]
        peak = max(p["max_ns"] for p in r["phases"])
        yield (f'| {t["trial"]} | {t["late"]:,} | {d["rtt_only"]:,} | {d["dispatch_only"]:,} | '
               f'{d["both"]:,} | {d["combined"]:,} | {d["after_get"]:,} | {d["after_set"]:,} | '
               f'{d["blocked"]:,} | {peak/1000:,.1f} |')


def duty_table(trials):
    yield "| Run | Duty % | Pauses during reads | Requested s across owners | Later pauses | Both cleaning s | Both GET µs | Both RTT µs | Extra cleaning s | Extra GET µs | Extra RTT µs |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for t in trials:
        r = t["read_interval"]
        d, both, extra = r["duty"], r["both"], r["extra"]
        _, during, later = d["periods"]
        yield (f'| {t["trial"]} | {d["pct"] or "off"} | {during["count"]:,} | {during["ns"]/NS:.3f} | '
               f'{later["count"]:,} | {both["windows"]} | {latency(both)} | '
               f'{extra["windows"]} | {latency(extra)} |')


def capture_tables(trials):
    """Report the preselected seconds even if another second had more misses."""
    yield "| Run | Capture | Second | GETs | Late | GET p99 µs | Dispatch p99 µs | RTT p99 µs | Longest GET µs |"
    yield "|---|---|---:|---:|---:|---:|---:|---:|---:|"
    for t in trials:
        for w in t["selected"]:
            mode = "on" if "capture" in t else "off"
            yield (f'| {t["trial"]} | {mode} | {w["second"]} | {w["gets"]:,} | {w["late"]:,} | '
                   f'{w["p99_ns"]/1000:,.1f} | {w["dispatch_p99_ns"]/1000:,.1f} | '
                   f'{w["rtt_p99_ns"]/1000:,.1f} | {w["max_ns"]/1000:,.1f} |')
    yield ""
    yield "| Run | Second | Late | After GET | After SET | Still late without wait | Dispatch after wait ≥250 µs | RTT ≥250 µs | Worker gap ≥250 µs | Late with value generated after ready |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for t in trials:
        for w in t.get("capture", {}).get("windows", []):
            generated = f'{w["generated_after_ready"]:,}' if "preparation" in t else "—"
            yield (f'| {t["trial"]} | {w["second"]} | {w["late"]:,} | {w["after_get"]:,} | '
                   f'{w["after_set"]:,} | {w["late_without_wait"]:,} | {w["long_dispatch_after_wait"]:,} | '
                   f'{w["long_rtt"]:,} | {w["progress_gap"]:,} | {generated} |')


def tables(trials):
    if "selected" in trials[0]:
        yield from capture_tables(trials)
        yield ""
    yield from phase_table(trials)
    yield ""
    yield "| Run | First late | Read-only late | Resumed late | Failing seconds | Peak backlog | Matched seconds | Late in matched seconds | Worst matched p99 µs |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|---:|"
    for t in trials:
        a, b, c = t["read_interval"]["phases"]
        m = t["read_interval"]["matched"]
        worst = f'{m["worst"]/1000:,.1f}' if m["windows"] else "—"
        yield (f'| {t["trial"]} | {a["late"]:,} | {b["late"]:,} | {c["late"]:,} | {t["missed"]} | '
               f'{t["peak_backlog"]:,} | {m["windows"]} | {m["late"]:,} | {worst} |')
    yield ""
    yield "| Run | Cleaning commits during reads | Idle confirmed s | Stale at pause | First bytes | Resumed bytes | Final stale | Final idle s |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|"
    for t in trials:
        r, s = t["read_interval"], t["settlement"]
        yield (f'| {t["trial"]} | {r["read_commits"]:,} | {r["confirmed_ns"]/NS:.2f} | {r["stale"]:,} | '
               f'{r["written"]:,} | {r["resumed"]:,} | {s["stale_pages"]:,} | {s["confirmed_ms"]/1000:.2f} |')
    yield ""
    yield "| Run | Cleaning GET µs | Cleaning RTT µs | Quiet seconds | Quiet GET µs | Quiet RTT µs | Quiet late | Quiet failing seconds | Resumed write ratio | Of which copies |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for t in trials:
        r = t["read_interval"]
        active, quiet = r["matched"], r["quiet"]
        yield (f'| {t["trial"]} | {latency(active)} | {quiet["windows"]} | {latency(quiet)} | '
               f'{quiet["late"]:,} | {quiet["missed"]} | {r["resumed_ratio"]:.2f} | {r["copy_ratio"]:.2f} |')
    yield ""
    yield from timing_table(trials)
    if any(t["missed"] for t in trials):
        yield ""
        yield from tail_table(trials)
        yield ""
        yield "| Run | Second | GETs | Late | Allowed | Late without prior wait, at least | GET p99 µs | Dispatch p99 µs | RTT p99 µs |"
        yield "|---|---:|---:|---:|---:|---:|---:|---:|---:|"
        for t in trials:
            for w in t["read_interval"]["failures"]:
                yield (f'| {t["trial"]} | {w["second"]} | {w["gets"]:,} | {w["late"]:,} | '
                       f'{w["allowance"]:,} | {w["no_wait"]:,} | {w["p99_ns"]/1000:,.1f} | '
                       f'{w["dispatch_p99_ns"]/1000:,.1f} | {w["rtt_p99_ns"]/1000:,.1f} |')
    if "duty" in trials[0]["read_interval"]:
        yield ""
        yield from duty_table(trials)
    if "client_cpus" in trials[0]:
        yield ""
        yield "| Run | Client CPUs | GET p99 µs | RTT p99 µs | SET p99 µs | Late GETs | Failed seconds | First span by s | Failures after span | Controller ratio |"
        yield "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|"
        for t in trials:
            cpus = ", ".join(map(str, t["client_cpus"]))
            span = t["turnover"]
            coverage = f'{span["by_second"]} | {span["missed"]}/{span["seconds"]}' if span else "— | —"
            yield (f'| {t["trial"]} | {cpus} | {t["p99_ms"]*1000:,.1f} | {t["rtt_p99_ms"]*1000:,.1f} | '
                   f'{t["set_p99_ms"]*1000:,.1f} | {t["late"]:,} | {t["missed"]} | {coverage} | '
                   f'{t["controller_write_ratio"]:.2f} |')
        if any("preparation" in t for t in trials):
            yield ""
            yield "| Run | Values generated in advance | Empty on first check | Empty at or after due time | GET dispatch p99 µs | SET p99 µs | Late GETs with prior wait |"
            yield "|---|---:|---:|---:|---:|---:|---:|"
            for t in trials:
                p = t.get("preparation")
                stats = f'{p["total"]:,} | {p["deferred"]:,} | {p["overdue"]:,}' if p else "— | — | —"
                yield (f'| {t["trial"]} | {stats} | {t["dispatch_p99_ms"]*1000:,.1f} | '
                       f'{t["set_p99_ms"]*1000:,.1f} | {t["read_interval"]["delay"]["blocked"]:,} |')
            yield ""
            yield "| Run | Peak read-only second of run | Late GETs | Prior waits among late GETs, lower bound | Upper bound | GET p99 µs | Slowest GET µs | Observed cleanup commits, at least |"
            yield "|---|---:|---:|---:|---:|---:|---:|---:|"
            for t in trials:
                peak = t["read_interval"]["pause_peak"]
                low, high = peak["prior_waits"]
                yield (f'| {t["trial"]} | {peak["second"]} | {peak["late"]:,} | {low:,} | {high:,} | '
                       f'{peak["p99_ns"]/1000:,.1f} | {peak["max_ns"]/1000:,.1f} | {peak["commits"]:,} |')
        if any(t["turnover"] for t in trials):
            yield ""
            yield "| Run | Minimum SETs by deadline | Full spans per owner, at least | GETs after first span | Late after first span | Worst GET p99 after first span µs |"
            yield "|---|---:|---:|---:|---:|---:|"
            for t in trials:
                span, prefix = t["turnover"], t["prefix"]
                tail = "— | — | —"
                if span and span["seconds"]:
                    check(prefix["full_spans"] >= 1, "span timing contradicts acknowledged SETs")
                    tail = f'{span["gets"]:,} | {span["late"]:,} | {span["worst_p99_ns"]/1000:,.1f}'
                yield f'| {t["trial"]} | {prefix["minimum_acked"]:,} | {prefix["full_spans"]} | {tail} |'


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("order", choices=ORDERS)
    args = parser.parse_args()
    print("\n".join(tables(compare(args.folder, args.order))))
