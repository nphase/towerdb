# SPDX-License-Identifier: BUSL-1.1
"""Observe publication and cleanup while the live workload continues reading."""
from concurrent.futures import ThreadPoolExecutor, wait
import time

import client_placement
from durable_report import check
from settle_cleaning import HOLD_NS, check_sample, sample
from live_schedule import Versions

NS = 1_000_000_000
READ_DUTY = 50
DUTY_ORDERS = ("EJ", "JE", "EJJE", "JEEJ")
ORDERS = ("AD", "DA", "ADDA", "DAAD", "HE", "EH", "HEEH", "EHHE", *DUTY_ORDERS, *client_placement.ORDERS)
FIXTURES = ((16000, 16, 4, 3000), (16000, 70, 10, 16000), (16000, 150, 30, 16000),
            (1000000, 150, 30, 3000), (1000000, 150, 30, 16000))


def offsets(seconds):
    # Avoid a management query at the exact 100 ms idle threshold.
    return [25, 180, *range(500, 1000 * seconds, 500)]


def read_pauses(info):
    """Snapshot each owner's requested pauses, including the configured policy."""
    pct = info["reclaim_read_duty_pct"]
    owners = []
    for i in range(4):
        prefix = f"reactor_{i}_ring_reclaim_read_"
        names = (prefix + "pauses", prefix + "pause_ns")
        check(all((k in info) == bool(pct) for k in names), "missing or unexpected read pause counters")
        owners.append([info.get(k, 0) for k in names])
    return dict(pct=pct, owners=owners)


def check_pauses(row, mode):
    """Count pauses within the read interval separately from both mixed periods."""
    evidence = row["read_interval"]
    initial, final = evidence["samples"][0]["owners"], evidence["samples"][-1]["owners"]
    snapshots = [evidence["begin_pauses"], evidence["settled_pauses"], row["end_pauses"]]
    enabled = mode == "J"
    previous = [[0, 0] for _ in range(4)]
    periods = []
    for j, (snap, owners) in enumerate(zip(snapshots, (initial, final, row["settlement"]["verified"]), strict=True)):
        check(snap["pct"] == (READ_DUTY if enabled else 0) and len(snap["owners"]) == 4,
              "unexpected read duty setting")
        count = ns = 0
        for owner, old, current in zip(owners, previous, snap["owners"], strict=True):
            check(len(current) == 2 and all(type(n) is int for n in current), "invalid pause counter")
            added, duration = current[0]-old[0], current[1]-old[1]
            # The first INFO can catch the count and requested time on
            # different polls. Require balanced counters thereafter even
            # when diagnosing a drain that did not confirm idle.
            check(0 <= added and duration >= 0 and (enabled or current == [0, 0]),
                  "regressing or disabled pause counter")
            if j:
                check(current[0] <= owner["ring_async_commits"] and
                      current[0] <= current[1] <= current[0]*10_000_000, "unbalanced settled pause counters")
            count += added
            ns += duration
        periods.append(dict(count=count, ns=ns))
        previous = snap["owners"]
    check(not enabled or periods[1]["count"] > 0, "no read pauses during cleanup")
    return dict(pct=snapshots[0]["pct"], periods=periods)


def observe(workload, client, path, seconds, read_seconds, counters, duty=False):
    # The client and observer share Linux CLOCK_MONOTONIC on this guest.
    # Do not use the timestamps to align independent hosts.
    with ThreadPoolExecutor(max_workers=1) as worker:
        job = worker.submit(workload)
        origin = None
        while not job.done() and origin is None:
            if path.exists():
                with path.open("rb") as log:
                    for line in log:
                        if line.startswith(b"SCHEDULE_NS ") and line.endswith(b"\n"):
                            origin = int(line.split()[1])
                            break
            if origin is None:
                time.sleep(.05)
        if origin is None:
            job.result()
            raise ValueError("missing monotonic client origin")
        begin = origin + (seconds - read_seconds)//2 * NS
        samples = []
        extra = {}
        for offset in offsets(read_seconds):
            # A failed workload can finish long before the first probe.
            # Quiesce and verify its outstanding writes immediately.
            wait([job], timeout=max(0, (begin + offset*1_000_000 - time.monotonic_ns()) / NS))
            if job.done():
                job.result()
                raise ValueError("workload ended during observation")
            start = time.monotonic_ns()
            info = client.info()
            finish = time.monotonic_ns()
            if duty and not samples:
                extra["begin_pauses"] = read_pauses(info)
            owners = sample(info)
            sets = [info[f"reactor_{i}_async_commits"] + info[f"reactor_{i}_joined_sets"]
                    for i in range(4)]
            samples.append(dict(start_ns=start-origin, end_ns=finish-origin, owners=owners, sets=sets))
        if duty:
            extra["settled_pauses"] = read_pauses(info)
        before = time.monotonic_ns()
        written = counters()["bytes_written"]
        after = time.monotonic_ns()
        return job.result(), dict(start_ns=origin, samples=samples, rpc_start_ns=before-origin,
                                  rpc_end_ns=after-origin, written=written, **extra)


def immutable(owners):
    # A GET can still be in flight when all durable work has stopped.
    return [{k: v for k, v in o.items() if k != "inflight"} for o in owners]


def observed_pending(row, stream, half_bounds):
    """Check the sampled prefix before deciding whether cleanup finished."""
    plan = stream["live"]
    read_seconds = plan["read_seconds"]
    check((plan["count"], stream["seconds"], read_seconds, plan["rate"]) in FIXTURES
          and plan["format"] == 4, "wrong interruption schedule")
    duration = (stream["seconds"] - read_seconds)//2
    begin, end = duration * NS, (duration + read_seconds)*NS
    first, reads, resumed = stream["phases"]
    evidence = row["read_interval"]
    check(evidence["start_ns"] == stream["start_ns"] and begin <= reads["first_sent_ns"] < end
          and resumed["first_sent_ns"] >= end, "incorrect phase origin")
    half = Versions(plan["count"], plan["commands"]//2).coverage(plan["ttl_ms"])
    expected = [o["sets"] for o in half_bounds["owners"]]
    samples = evidence["samples"]
    schedule = offsets(read_seconds)
    check(len(samples) == len(schedule) and sum(expected) == first["sets"], "missing owner observations")
    initial = row["settlement"]["initial"]
    final = row["settlement"]["verified"]
    prior, last = initial, begin
    for offset, sample_row in zip(schedule, samples, strict=True):
        owners = sample_row["owners"]
        check_sample(owners)
        a, b = sample_row["start_ns"], sample_row["end_ns"]
        check(type(a) is type(b) is int and last <= a < b and begin + offset*1_000_000 <= a < end
              and all(type(n) is int for n in sample_row["sets"]) and sample_row["sets"] == expected, "wrong sample time or SET prefix")
        for i, owner in enumerate(owners):
            for k in ("pages_written", "commit_generations", "ring_async_commits",
                      "ring_retired_pages", "ring_relocated_pages", "ring_wraps"):
                check(prior[i][k] <= owner[k] <= final[i][k], "regressing owner counter")
            check(initial[i]["keys"] - half_bounds["owners"][i]["ttls"] <= owner["keys"] <= initial[i]["keys"]
                  and 3*(initial[i]["keys"] - half_bounds["owners"][i]["ttls"])
                  <= owner["ring_data_pages"] <= half_bounds["owners"][i]["max_pages"],
                  "impossible owner occupancy")
        last, prior = b, owners

    check(last <= evidence["rpc_start_ns"] < evidence["rpc_end_ns"] < end
          and first["last_reply_ns"] <= samples[0]["start_ns"]
          and reads["first_sent_ns"] < samples[0]["start_ns"] < first["last_set_ns"] + 100_000_000
          and reads["last_reply_ns"] > evidence["rpc_end_ns"], "reads do not bracket cleanup")
    observed = samples[-1]["owners"]
    check(sum(o["keys"] for o in observed) == half["persistent"], "missing first-half expiry")
    return [i for i, o in enumerate(observed) if o["ring_cleanup_pending"] or o["publishing"]]


def verify(row, stream, summary, half_bounds):
    """Require complete publication before attributing writes to the next minute."""
    check(not observed_pending(row, stream, half_bounds), "cleanup still pending before resumption")
    first = stream["phases"][0]
    plan = stream["live"]
    evidence = row["read_interval"]
    samples = evidence["samples"]
    initial = row["settlement"]["initial"]
    stable = samples[-1]["owners"]
    boundary = summary["bounds"]["trigger_pages"]
    expected = [o["sets"] for o in half_bounds["owners"]]
    # The same publication state must persist across two independent
    # observations and through the last sample before writes resume.
    check(evidence["written"] == [o["pages_written"]*4096 for o in stable],
          "controller and owner writes disagree before resumption")
    after_ttl = first["last_set_ns"] + plan["ttl_ms"] * 1_000_000
    same = []
    for s in reversed(samples):
        if s["start_ns"] < after_ttl or immutable(s["owners"]) != immutable(stable):
            break
        same.append(s)
    check(same and same[0]["start_ns"] - same[-1]["end_ns"] >= HOLD_NS,
          "no confirmed quiet period before resumption")
    confirmed = next(s for s in reversed(same) if s["start_ns"] - same[-1]["end_ns"] >= HOLD_NS)
    copied = stale = 0
    for i, owner in enumerate(stable):
        generations = owner["commit_generations"] - initial[i]["commit_generations"]
        retired = owner["ring_retired_pages"]
        relocated = owner["ring_relocated_pages"]
        data = owner["pages_written"] - generations
        commits = owner["ring_async_commits"]
        check(0 < commits < generations and commits <= retired <= 12*commits and
              relocated % 3 == 0 and relocated <= retired
              and initial[i]["ring_data_pages"] + data - retired == owner["ring_data_pages"]
              and 3*owner["keys"] <= owner["ring_data_pages"] < boundary
              and 3*expected[i] <= data - relocated <= 3*expected[i] + half_bounds["owners"][i]["ttls"],
              "unbalanced first-half cleanup")
        copied += relocated
        stale += owner["ring_data_pages"] - 3*owner["keys"]
    written = sum(evidence["written"])
    check(written < summary["write_bytes"] and summary["settlement"]["relocated"] >= copied,
          "incomplete resumed traffic")
    return dict(phases=stream["phases"], confirmed_ns=confirmed["end_ns"] - first["last_set_ns"],
                first_stable_ns=same[-1]["end_ns"] - first["last_set_ns"],
                stale=stale, copied=copied, written=written,
                resumed=summary["write_bytes"] - written,
                resumed_copied=summary["settlement"]["relocated"] - copied,
                read_commits=sum(o["ring_async_commits"] - s["ring_async_commits"]
                                 for o, s in zip(stable, samples[0]["owners"], strict=True)))
