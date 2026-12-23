# SPDX-License-Identifier: BUSL-1.1
"""Reconcile the component times of each late GET with the client's second windows."""
from collections import Counter

from durable_report import check
from slow_chain import FLOOR
from stream_check import fields, TARGET_NS

OUTSIDE = ("admit", "release", "return", "send", "client")
PARTS = ("prior", "pacing", "queue", "read", "other_server", *OUTSIDE)


def verify_misses(path, stream, stages, tail):
    rows = tail["misses"]
    observations = tail["observations"]
    rate = stream["commands"] // stream["seconds"]
    check(len(rows) == stream["late_gets"], "incomplete deadline recording")
    seconds = [[] for _ in range(stream["seconds"])]
    counts, sums, peaks, largest = Counter(), Counter(), Counter(), Counter()
    long_prior = 0
    last = -1
    for row in rows:
        check(len(row) == 1 + len(PARTS) and all(type(x) is int and x >= 0 for x in row),
              "invalid deadline sample")
        slot, *durations = row
        check(last < slot < stream["commands"] and (slot // 20 + slot % 20) % 20 not in (0, 7, 14),
              "out of order or non-GET slot")
        last = slot
        parts = dict(zip(PARTS, durations, strict=True))
        peak = max(durations)
        largest[PARTS[durations.index(peak)] if durations.count(peak) == 1 else "tie"] += 1
        total = sum(durations)
        check(total >= TARGET_NS, "on-time request included")
        long_prior += total >= FLOOR and 5*parts["prior"] >= 4*total
        dispatch = parts["prior"] + parts["pacing"]
        parts["outside"] = sum(parts[k] for k in OUTSIDE)
        parts.update(scheduled=total, dispatch=dispatch, rtt=total-dispatch,
                     server=total-dispatch-parts["outside"])
        seconds[slot // rate].append(total)
        for k, duration in parts.items():
            counts[k] += duration >= TARGET_NS
            sums[k] += duration
            peaks[k] = max(peaks[k], duration)
    for k in ("scheduled", "prior", "queue", "read", "other_server", "outside", "dispatch", "rtt", "server"):
        # Any component reaching the deadline implies a late GET, so
        # ALL such observations must be present in this subset.
        o = observations[k]
        check(counts[k] == o["late"] and sums[k] <= o["ns"] and peaks[k] <= o["maximum"]
              and (not counts[k] or peaks[k] == o["maximum"]), "deadline component mismatch")
    for k in ("pacing", *OUTSIDE):
        stage = stages["stages"]["GET"][k]
        check(counts[k] == stage["late"] and sums[k] <= stage["ns"], "late socket timing mismatch")
    check(long_prior == tail["prior_dominated"], "wrong long prior wait count")
    windows = (fields(line.split()[1:]) for line in (path/"stream.txt").read_text().splitlines()
               if line.startswith("WINDOW "))
    for w, observed in zip(windows, seconds, strict=True):
        check(len(observed) == w["late"] and (not observed or max(observed) == w["max_ns"]),
              "late GETs disagree with scheduled second")
    return {k: largest[k] for k in (*PARTS, "tie")}
