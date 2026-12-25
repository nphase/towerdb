# SPDX-License-Identifier: BUSL-1.1
"""Reconcile each SET, cleaner publication and cold restart with its controller counts."""
from pathlib import Path
import sys

from compact_report import ARCHIVE as COMPACT, check, mixed, read, rows, table
from dense_report import activity
from flush_report import PAGES
from fua_report import traffic
from live_schedule import Versions, writes
from nvme_activity import queue_activity
from reclaim_reads_report import cleaning_plan
import recovery_audit
from route_capacity import trigger
from settle_cleaning import verify_settlement
from stream_check import fields, verify

ARCHIVE = COMPACT.parent/"join-cleanup"


def publication(row, joining):
    check(row["joining"] is joining, "incorrect mode")
    owners = row["owners"]
    joined = probes = followers = 0
    names = {"reclaim_sets", "reclaim_set_probes"}
    for o in owners:
        check(names.intersection(o) == (names if joining else set()), "missing counters")
        n, reads = (o.get(k, 0) for k in ("reclaim_sets", "reclaim_set_probes"))
        check(0 <= n <= o["ring_async_commits"] and 0 <= reads <= o["ring_async_commits"]+1,
              "too many combined writes or checks")
        joined += n
        probes += reads
        followers += o["joined_sets"]
    groups, cleaner, moved, expiry, after, ratio = traffic(row)
    check(joining == (joined > 0) and groups+followers+joined == 27000,
          "missing acknowledged SETs")
    activity(row)
    _, writes, flushes, *_ = queue_activity(1, row["initial"], row["final"])
    minimum = 2*(groups+cleaner+expiry)
    check(flushes >= minimum and writes >= groups+cleaner+expiry and after >= 0, "lost publication")
    # Distinguish less copying from a larger amount of data left for
    # later cleanup. Inspect the descriptors before any recovery writes.
    images = row["audit"]["start"]
    persistent = row["recovered"]["owner_counts"]["persistent"]
    check(len(images) == len(persistent) == 4 and
          all(3*n <= 3*i["indexed"] <= i["pages"] <= row["pages_per_owner"]-2
              for i, n in zip(images, persistent)), "invalid cold coverage")
    excess = sum(i["pages"] for i in images) - 3*sum(persistent)
    return (joined, probes, groups, followers, cleaner, expiry, minimum, flushes, moved, excess, f"{ratio:.2f}")


def deadlines(path, r, get, peak):
    lines = path.read_text().splitlines()
    def entry(prefix):
        line, = [s for s in lines if s.startswith(prefix+" ")]
        return fields(line.split()[1:])
    d, total, write = entry("DISPATCH"), entry("GET_SUM"), entry("SET")
    late = entry("GET_LATE")
    check(d["blocked_ns"]+d["other_ns"] == total["dispatch_ns"] and
          total["dispatch_ns"]+total["rtt_ns"] == total["elapsed_ns"] and
          get["samples"] == 153000 and write["samples"] == 27000 and
          write["p99_ns"] == r["deadlines"]["set_p99_ns"], "wrong client totals")
    def ms(n):
        return f"{n/1e6:,.3f}"
    latency = (ms(r["get_p99_ns"]), ms(get["dispatch_p99_ns"]), ms(get["rtt_p99_ns"]),
               ms(write["p99_ns"]), ms(write["rtt_p99_ns"]), r["deadlines"]["missed_seconds"])
    waiting = (r["late_gets"], late["rtt_only"], d["after_get"], d["after_set"], f'{d["blocked_ns"]/1e9:,.3f}',
               f'{100*d["blocked_ns"]/total["elapsed_ns"]:.2f}%', peak,
               sum(writes(i, c) for i, c in enumerate(r["completed_per_lane"])),
               ms(r["deadlines"]["drain_ns"]))
    return latency, waiting


def bursts(results, *, checked=120):
    check([(r["seastar"], r["cached"]) for r in results] ==
          [(a, b) for a in (False, True) for b in (False, True)], "missing runtime")
    for r in results:
        check(r["sets"] == 1200 == r["groups"]+r["followers"]+r["shared"] and
              r["checked"] == checked and 0 < r["shared"] <= r["cleanups"] and
              0 <= r["probes"] <= r["cleanups"]+1 and r["wraps"] >= 2, "invalid burst")
        yield ("Seastar" if r["seastar"] else "native", "yes" if r["cached"] else "no",
               r["shared"], r["probes"], r["groups"], r["followers"], r["cleanups"], r["wraps"])


def settled(row, *, trial_pct=75, thresholds=None):
    live = row["recovered"]["live"]
    routes = row["load"]["routing"]
    check(row["trial_pct"] == trial_pct and routes["ring_start_pct"] == 75 and
          row["pages_per_owner"] == routes["pages_per_shard"] == PAGES, "unexpected cleanup policy")
    coverage = Versions(live["count"], live["commands"]).coverage(live["ttl_ms"])
    result = verify_settlement(row, coverage, cleaning_plan(live, routes, 3000), thresholds=thresholds)
    check(len(row["owners"]) == len(row["audit"]["start"]) == len(row["nvme"]) == 4,
          "missing idle owner")
    for i, sample in enumerate(row["settlement"]["verified"]):
        owner, cold, device = row["owners"][i], row["audit"]["start"][i], row["nvme"][i]
        check(all(owner[k] == v for k, v in sample.items() if k in owner)
              and sample["commit_generations"] == cold["generation"] and sample["keys"] == cold["indexed"]
              and 0 <= cold["pages"] - sample["ring_data_pages"] <= 2, "idle owner changed on recovery")
        check(all(device[k+"_pending"] == 0 for k in ("read", "data", "descriptor", "flush"))
              and device["descriptor_commands"] == cold["generation"]-row["settlement"]["initial"][i]["commit_generations"]
              and device["flush_commands"] == 2*device["descriptor_commands"]
              and device["data_commands"]+device["descriptor_commands"] == row["final"]["num_write_ops"][i]
              and device["read_commands"] == row["final"]["num_read_ops"][i]-row["initial"]["num_read_ops"][i],
              "unbalanced commands on owner " + str(i))
    flushes = queue_activity(1, row["initial"], row["final"])[2]
    check(flushes == 2*result["descriptors"], "barriers pending at idle")
    def ratio(n):
        return f'{n/(coverage["sets"]*8192):.2f}'
    freed = result["retired"] - result["relocated"]
    check(freed > 0, "no net progress during turnover")
    return (f'{result["observed_ms"]:,.3f}', result["later_commits"], result["later_bytes"],
            result["stale_pages"], freed, f'{result["relocated"]/freed:.2f}',
            ratio(result["published_bytes"]), ratio(sum(row["controller_bytes"])))


def report(folder, order, idle=False):
    # The first reverse series lost its final audit counters on failure.
    # Include the entire recorded workload in latency comparisons, while
    # keeping it out of publication counts and recovery pass totals.
    last = folder/"4-J"
    historic = folder.name == "reverse" and order == "JSSJ" and (last/"failure.txt").is_file()
    runs = list(mixed(folder, order[:-1] if historic else order))
    timings = [(name, "pass", *deadlines(folder/name/"stream.txt", r, g, peak)) for name, r, g, peak in runs]
    if historic:
        check(not (last/"verified.json").exists() and
              "ValueError: unexpected recovery activity" in (last/"failure.txt").read_text(), "lost audit failure")
        path = last/"stream.txt"
        s = verify(path, deadlines=True)
        check(s["digest"] == runs[0][1]["digest"] and s["commands"] == 180000,
              "wrong failed-run schedule")
        get, = [fields(line.split()[1:]) for line in path.read_text().splitlines() if line.startswith("GET ")]
        timings.append(("4-J", "failed", *deadlines(path, s, get, s["peak_backlog"])))
    table(["Run", "Audit", "GET p99 ms", "Before send p99 ms", "GET RTT p99 ms", "SET p99 ms",
           "SET RTT p99 ms", "Seconds over budget"],
          ((name, status, *latency) for name, status, latency, _ in timings))
    table(["Run", "Late GETs", "RTT only", "Behind GET", "Behind SET", "Prior wait s", "Share of GET time",
           "Peak backlog", "SETs by cutoff", "Drain ms"],
          ((name, *waiting) for name, _, _, waiting in timings))
    table(["Run", "Shared SETs", "Probe reads", "Separate groups", "Followers", "Cleanups", "Expiry",
           "Flushes at INFO", "Target flushes", "Relocated pages", "Excess pages", "Write ratio"],
          ((name, *publication(read(folder/name/"verified.json"), name.endswith("J"))) for name, *_ in runs))
    if idle:
        table(["Run", "Quiet after ms", "Later cleanups", "Later bytes", "Stale pages",
               "Net pages freed", "Pages copied per freed page", "Exit ratio", "Idle ratio"],
              ((name, *settled(read(folder/name/"verified.json"))) for name, *_ in runs))


def boundary(records):
    check(len(records) == 2, "missing cleanup boundary")
    counts = dict(persistent=[1, 0, 0, 0], expired=[0]*4)
    for at, row in enumerate(records):
        audit, written = row["audit"], row["written"]
        used = trigger(PAGES, 95)-1+at
        empty = dict(generation=1, indexed=0, pages=0)
        generation = 1+(used+2)//3
        check(row["checked"] == 1 and row["failure"] is bool(at) and
              audit["start"] == [dict(generation=generation, indexed=1, pages=used)]+[empty]*3 and
              audit["end"] == [dict(generation=generation+at, indexed=1, pages=used-12*at)]+[empty]*3 and
              written == [at*4096, 0, 0, 0] and
              audit["state"] == dict(ring_start_pct=95, expiry_budget=1, keys=1, storage_refusals=0,
                                     checkpoints=at, commit_generations=generation+3+at, pages_written=at),
              "unexpected cleanup at boundary")
        try:
            recovery_audit.validate(audit, written, counts)
        except ValueError as error:
            check(at and str(error) == "cleaning during cold verification", "wrong audit diagnosis")
        else:
            check(not at, "missed background cleanup")
        yield (used, audit["end"][0]["pages"], written[0], "rejected" if at else "pass")


def results(root):
    print("### Cold cleanup threshold\n")
    table(["Owner pages before", "Pages after", "Bytes written", "Idle audit"], boundary(rows(root/"boundary.jsonl")))
    print("### Pipelined ordering and cross-runtime restart\n")
    table(["Writer", "Key cache", "Shared SETs", "Probe reads", "Separate groups", "Followers",
           "Cleanups", "Wraps"], bursts(rows(root/"burst.jsonl")))
    print("### First series\n")
    report(root/"minute", "SJJS")
    print("### Reverse order\n")
    report(root/"reverse", "JSSJ")
    if (root/"repeat").exists():
        print("### Repeated reverse order\n")
        report(root/"repeat", "JSSJ")
    if (root/"idle").exists():
        print("### Waiting for cleanup to finish\n")
        report(root/"idle", "SJJS", idle=True)


if __name__ == "__main__":
    results(Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else ARCHIVE)
