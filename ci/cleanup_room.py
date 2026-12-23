# SPDX-License-Identifier: BUSL-1.1
"""Sample settled, matched cleaner trials at a client window boundary."""
from concurrent.futures import ThreadPoolExecutor
import time

from durable_report import check
from settle_cleaning import check_sample, sample
from stream_check import TARGET_NS, fields


def observe(workload, client, path, seconds):
    """Read only a complete, flushed WINDOW. Keep failures in the workload visible."""
    mid = seconds // 2
    marker = f'WINDOW second={mid} '.encode()
    following = f'WINDOW second={mid + 1} '.encode()
    with ThreadPoolExecutor(max_workers=1) as worker:
        job = worker.submit(workload)
        while not job.done():
            # Ignore an incomplete last line if a write straddles this read.
            data = path.read_bytes() if path.exists() else b""
            if marker in data[:data.rfind(b"\n") + 1]:
                started = time.monotonic_ns()
                info = client.info()
                elapsed = time.monotonic_ns() - started
                before_next = following not in path.read_bytes()
                owners = sample(info)
                sets = [info[f"reactor_{i}_async_commits"] + info[f"reactor_{i}_joined_sets"]
                        for i in range(len(owners))]
                return job.result(), dict(second=mid, owners=owners, sets=sets,
                                          elapsed_ns=elapsed, before_next=before_next)
            time.sleep(.02)
        job.result()
        raise ValueError("missed the midpoint sample")


def split(row, path, stream, summary):
    """Keep exact client halves separate from the asynchronous owner counters."""
    seconds = stream["seconds"]
    mid = seconds // 2
    record = row["midpoint"]
    check((stream["live"]["count"], seconds) in ((16000, 12), (1000000, 120))
          and record["second"] == mid and record["elapsed_ns"] > 0
          and type(record["before_next"]) is bool, "wrong midpoint")
    owners = record["owners"]
    check_sample(owners)
    sets = record["sets"]
    check(len(sets) == 4 and all(type(n) is int and n >= 0 for n in sets), "invalid SET sample")
    initial = row["settlement"]["initial"]
    end = row["settlement"]["verified"]
    written = copied = 0
    for i, o in enumerate(owners):
        plan = summary["bounds"]["owners"][i]
        check(sets[i] <= plan["sets"]
              and initial[i]["keys"] - plan["ttls"] <= o["keys"] <= initial[i]["keys"]
              and 3*(initial[i]["keys"] - plan["ttls"]) <= o["ring_data_pages"] <= plan["max_pages"]
              and o["ring_relocated_pages"] % 3 == 0, "impossible mid-run occupancy")
        # INFO reads counters at different instants. Reconcile the final
        # publication exactly, but only test monotonicity during traffic.
        for k in ("pages_written", "commit_generations", "ring_async_commits",
                  "ring_retired_pages", "ring_relocated_pages", "ring_wraps"):
            check(initial[i][k] <= o[k] <= end[i][k], "regressing mid-run counter")
        written += o["pages_written"] * 4096
        copied += o["ring_relocated_pages"]
    with path.open(encoding="ascii") as f:
        windows = [fields(line.split()[1:]) for line in f if line.startswith("WINDOW ")]
    check(len(windows) == seconds and sum(w["late"] for w in windows) == summary["late"],
          "missing read windows")

    def reads(group):
        return dict(gets=sum(w["gets"] for w in group), late=sum(w["late"] for w in group),
                    missed=sum(w["p99_ns"] >= TARGET_NS for w in group),
                    worst_ns=max(w["p99_ns"] for w in group),
                    peak=max(w["backlog"] for w in group))

    return dict(first=reads(windows[:mid]), second=reads(windows[mid:]),
                observed_sets=sum(sets), before_next=record["before_next"],
                cleaning_owners=sum(o["ring_async_commits"] > 0 for o in owners),
                written=written, later=summary["write_bytes"] - written,
                copied=copied, later_copied=summary["settlement"]["relocated"] - copied)
