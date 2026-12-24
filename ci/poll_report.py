# SPDX-License-Identifier: BUSL-1.1
"""Validate scheduled latency, worker cost and restart evidence for every policy."""
from pathlib import Path
import sys

from compact_report import ARCHIVE as INDEX, check, fields, mixed, read, table
from offline_report import prestart
from dense_report import activity, dispatch_share
from client_placement import masks
from live_schedule import POLL_POLICIES
from capture_paths import SSD_FLOOR
from pcie_wait import dispatch_bound
from read_interval_report import missed_seconds, prior_wait_ranges, tail_bounds

ARCHIVE = INDEX.parent/"poll-policy"
ORDER = "SRIBBIRS"


def prior_floor(get, windows, late):
    """Bound ≥47.186 ms waits using disjoint seconds and the whole-minute dispatch rank."""
    bounds = prior_wait_ranges(windows, late)
    timely = sum(w["blocked_ns"] for w in windows) - late["blocked_ns"]
    total = 0
    for w, (_, count) in zip(windows, bounds, strict=True):
        # Give this second every timely wait in the minute. Charge each
        # possible late wait just under the threshold, then cover the
        # remaining time with the largest possible latency ceilings first.
        short = SSD_FLOOR - 1
        remaining = w["blocked_ns"] - timely - count * short
        needed = 0
        n = w["gets"]
        for ceiling, ranks in ((w["max_ns"], n//1000), (w["p999_ns"], n//100-n//1000),
                               (w["p99_ns"], n-n//100)):
            if remaining <= 0 or ceiling <= short:
                break
            extra = ceiling - short
            take = min(ranks, (remaining+extra-1)//extra)
            remaining -= take * extra
            needed += take
        check(remaining <= 0 and needed <= count, "prior wait contradicts GET ranks")
        rank = dispatch_bound(dict(w, samples=n), [w], SSD_FLOOR)[3]
        total += max(needed, rank)
    minimum = max(total, dispatch_bound(get, windows, SSD_FLOOR)[3])
    check(minimum <= late["blocked"] and minimum * SSD_FLOOR <= late["blocked_ns"],
          "prior wait contradicts late GETs")
    return minimum


def reply_bounds(path, r, get):
    lines = path.read_text().splitlines()
    late, = [fields(s.split()[1:]) for s in lines if s.startswith("GET_LATE ")]
    windows = [fields(s.split()[1:]) for s in lines if s.startswith("WINDOW ")]
    d = r["deadlines"]
    check(sum(w["late"] for w in windows) == d["late"] and
          sum(w["gets"] for w in windows) == d["gets"] == 153000 and
          sum(r["owner_counts"]["sets"]) == 27000 and
          r["preparation"]["total"] == r["commands"] == 180000, "wrong mix")
    failures = list(missed_seconds(windows, late["blocked"]))
    check(len(failures) == d["missed_seconds"], "wrong missed seconds")
    return dict(late=late, prior=prior_floor(get, windows, late), bounds=tail_bounds(failures, late))


def runs(folder):
    expected = {f"{i}-{mode}" for i, mode in enumerate(ORDER, 1)}
    check({p.name for p in folder.iterdir() if p.is_dir()} == expected, "wrong set of trials")
    topology = None
    data = []
    for name, r, get, peak in mixed(folder, ORDER):
        arm = folder/name
        row = read(arm/"verified.json")
        prestart(arm, row, r)
        check(not row["joining"] and r["pinned_cpus"] == row["poll_cpus"] ==
              masks(row["poll_topology"], prepare=True)["G"], "worker placement")
        check(topology is None or topology == row["poll_topology"], "topology changed")
        topology = row["poll_topology"]
        poll = r["poll_policy"]
        check(poll["mode"] == POLL_POLICIES["SRIB".index(name[-1])], "wrong policy")
        workers = poll["workers"]
        p = {key: sum(w[key] for w in workers) for key in workers[0] if not key.startswith("max_")}
        p["longest"] = max(w["max_late_ns"] for w in workers)
        p["slowest"] = max(w["max_wait_ns"] for w in workers)
        p["retries"] = p["want_read"] + p["want_write"]
        p["waits"] = p["idle_waits"] + p["reply_waits"]
        check(p["retries"] and (name[-1] == "S" or p["waits"] > 0)
              and (name[-1] != "B" or (p["idle_waits"] and p["reply_waits"])),
              "missing worker activity")
        data.append(dict(name=name, r=r, p=p, d=r["deadlines"], get=get, peak=peak,
                         **reply_bounds(arm/"stream.txt", r, get),
                         activity=activity(row), share=dispatch_share(arm/"stream.txt"),
                         sets=sum(r["owner_counts"]["sets_in_window"])))
    return data


def ms(ns):
    return f"{ns/1e6:.3f}"


def us(ns):
    return f"{ns/1000:.1f}"


def report(data):
    table(["Run", "CPU µs/op", "Retries/op", "Idle waits", "Socket waits", "Ready", "Late wakes",
           "Max late ms", "Max wait ms"],
          [(a["name"], us(p["cpu_ns"]/a["r"]["commands"]), f'{p["retries"]/a["r"]["commands"]:.2f}',
            p["idle_waits"], p["reply_waits"], p["ready"], p["late_wakes"], ms(p["longest"]), ms(p["slowest"]))
           for a in data for p in [a["p"]]])
    table(["Run", "GET p99 µs", "GET p99.9 ms", "SET p99 µs", "GETs late", "Seconds missed",
           "Peak backlog", "Final backlog", "SETs by cutoff", "Drain ms"],
          [(a["name"], us(g["p99_ns"]), ms(g["p999_ns"]), us(d["set_p99_ns"]), d["late"],
            d["missed_seconds"], a["peak"], d["final_backlog"], a["sets"], ms(d["drain_ns"]))
           for a in data for g, d in [(a["get"], a["d"])]])
    table(["Run", "Dispatch p99 µs", "RTT p99 µs", "Max GET ms", "Dispatch share", "Prior reply wait s",
           "Late GETs blocked", "Payloads overdue"],
          [(a["name"], us(g["dispatch_p99_ns"]), us(g["rtt_p99_ns"]), ms(g["max_ns"]),
            a["share"], f'{late["blocked_ns"]/1e9:.3f}', late["blocked"],
            a["r"]["preparation"]["overdue"]) for a in data for g, late in [(a["get"], a["late"])]])
    pairs = [(a, data[0 if i < 4 else -1]) for i, a in enumerate(data) if i not in (0, 7)]
    table(["Run", "Waited ≥47.186 ms", "Seconds missed on dispatch", "On RTT", "After removing prior waits"],
          [(a["name"], a["prior"], b["dispatch"], b["rtt"], b["still_missed"])
           for a in data for b in [a["bounds"]]])
    table(["Run vs spin", "CPU change", "Retry change", "GET p99 Δ µs", "Late GET Δ", "Seconds missed Δ"],
          [(a["name"]+" vs "+b["name"], f'{a["p"]["cpu_ns"]/b["p"]["cpu_ns"]-1:+.1%}',
            f'{a["p"]["retries"]/b["p"]["retries"]-1:+.1%}', us(a["get"]["p99_ns"]-b["get"]["p99_ns"]),
            a["d"]["late"]-b["d"]["late"], a["d"]["missed_seconds"]-b["d"]["missed_seconds"])
           for a, b in pairs])
    table(["Run", "Target reads", "Reads ≥5 ms", "Of those, polls <250 µs apart", "SET groups",
           "Cleanups", "Relocated pages", "Bytes per SET payload byte"],
          [(a["name"], *a["activity"]) for a in data])


if __name__ == "__main__":
    report(runs(Path(sys.argv[1]) if len(sys.argv) > 1 else ARCHIVE))
