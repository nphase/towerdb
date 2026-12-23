# SPDX-License-Identifier: BUSL-1.1
"""Observe publication and cleanup while the live workload continues reading."""
from concurrent.futures import ThreadPoolExecutor
import time

from durable_report import check
from settle_cleaning import HOLD_NS, check_sample, sample
from live_schedule import Versions

NS = 1_000_000_000
ORDERS = ("AD", "DA", "ADDA", "DAAD", "HE", "EH", "HEEH", "EHHE")
FIXTURES = ((16000, 16, 4, 3000), (1000000, 150, 30, 3000), (1000000, 150, 30, 16000))


def offsets(seconds):
    # Avoid a management query at the exact 100 ms idle threshold.
    return [25, 180, *range(500, 1000 * seconds, 500)]


def observe(workload, client, path, seconds, read_seconds, counters):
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
        for offset in offsets(read_seconds):
            time.sleep(max(0, (begin + offset*1_000_000 - time.monotonic_ns()) / NS))
            if job.done():
                job.result()
                raise ValueError("workload ended during observation")
            start = time.monotonic_ns()
            info = client.info()
            finish = time.monotonic_ns()
            owners = sample(info)
            sets = [info[f"reactor_{i}_async_commits"] + info[f"reactor_{i}_joined_sets"]
                    for i in range(4)]
            samples.append(dict(start_ns=start-origin, end_ns=finish-origin, owners=owners, sets=sets))
        before = time.monotonic_ns()
        written = counters()["bytes_written"]
        after = time.monotonic_ns()
        return job.result(), dict(start_ns=origin, samples=samples, rpc_start_ns=before-origin,
                                  rpc_end_ns=after-origin, written=written)


def immutable(owners):
    # A GET can still be in flight when all durable work has stopped.
    return [{k: v for k, v in o.items() if k != "inflight"} for o in owners]


def verify(row, stream, summary, half_bounds):
    """Require complete publication before attributing writes to the next minute."""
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
    boundary = summary["bounds"]["trigger_pages"]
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

    # The same publication state must persist across two independent
    # observations and through the last sample before writes resume.
    check(last <= evidence["rpc_start_ns"] < evidence["rpc_end_ns"] < end
          and first["last_reply_ns"] <= samples[0]["start_ns"]
          and reads["first_sent_ns"] < samples[0]["start_ns"] < first["last_set_ns"] + 100_000_000
          and reads["last_reply_ns"] > evidence["rpc_end_ns"], "reads do not bracket cleanup")
    stable = samples[-1]["owners"]
    check(sum(o["keys"] for o in stable) == half["persistent"]
          and not any(o["ring_cleanup_pending"] or o["publishing"] for o in stable),
          "cleanup still pending before resumption")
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
