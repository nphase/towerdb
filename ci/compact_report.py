# SPDX-License-Identifier: BUSL-1.1
"""Reconcile the two DRAM layouts with route counts, physical reads and cold checks."""
from functools import lru_cache
import json
from pathlib import Path
import sys

from route_capacity import LIMIT, parse, plan
from capacity_plan import slot_bytes
from cycle_ledger import shard
from durable_report import check
from flush_report import complete, hashes, read, KEYS
from insert_report import validate_loads
from stream_check import fields

ROOT = Path(__file__).resolve().parents[1]
ARCHIVE = ROOT/"docs/results/compact-index"
FULL = ROOT/"docs/results/routes-100b.json"
POP = 262144
N = 250_000_000
PHASES = ("insert", "lookup", "miss", "erase", "refill", "verify")


def rows(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def indexes(routes, runs):
    check(routes["count"] == N and routes["first"] == LIMIT-N and routes["workers"] == 4,
          "incorrect population")
    check([run["index"] for run in runs] == ["standard", "compact"], "index order")
    for run in runs:
        size = plan(routes["bins"], 64, compact=run["index"] == "compact")
        check(all(run[k] == routes[k] for k in ("first", "count", "workers", "hash_sum")) and
              run["counts"] == size["counts"] and run["bytes"] == size["slot_bytes"], "routing or allocation")
        for step in PHASES:
            s = run[step]
            n = N//8 if step in ("erase", "refill") else N
            hits = n if step in ("lookup", "erase", "verify") else 0
            check(s["searches"] == n and s["hits"] == hits and n <= s["probes"] <= n*s["maximum"]
                  and 0 <= s["extra"] <= s["probes"]-hits and s["swap_kib"] == 0
                  and s["anon_kib"]*1024 >= run["bytes"], "incomplete phase")
            check((0 < s["deleted"] <= n) if step == "erase" else s["deleted"] == 0,
                  "marker accounting")
            check(all(s[k] == runs[0][step][k] for k in ("probes", "maximum", "deleted")),
                  "changed probe paths")
        check(run["insert"]["extra"] == run["lookup"]["extra"], "changed candidate count")
    return runs


@lru_cache(maxsize=1)
def counts():
    totals = [0]*4
    for i in range(LIMIT-POP, LIMIT):
        totals[shard(i.to_bytes(8, "little"), 4)] += 1
    return totals


def live(runs, dense=False, word=False):
    keys = counts()
    validate_loads(runs, ["MSETNX"]*2, POP, 4096, 8, 4*max(keys)+8)
    for mode, run in enumerate(runs):
        for reopen, stage in enumerate((run["load"], run["verify"])):
            alternate = bool(mode ^ reopen)
            compact = alternate and not word
            short = alternate if word else dense and not alternate
            single = word and not alternate
            check(stage["compact"] is compact and stage.get("dense", False) is short
                  and stage.get("word", False) is single
                  and (not single or stage["aligned_bits"] == 16)
                  and stage["slot_bytes"] == slot_bytes(max(keys), compact, short, single)
                  and stage["combine"] is (not reopen) and stage["target_cpus"] == [1] and
                  stage["snapshot"]["keys"] == keys, "layout mismatch")
            check(all(len(stage[k]) == 4 and all(type(v) is int and v >= 0 for v in stage[k])
                      for k in ("nvme_reads", "opening_reads", "closing_reads", "mset_commands",
                                "mset_extents", "mset_commits", "controller_writes")), "controller totals")
            diff = [b-a for a, b in zip(stage["opening_reads"], stage["closing_reads"])]
            if dense or word:
                check(stage["tag_bits"] == 16, "unexpected short fixture tag")
                if reopen:
                    check(stage["misses"] == POP and len(stage["hit_reads"]) == 4 and
                          all(n*2 <= hits <= total for hits, n, total in zip(stage["hit_reads"], keys, diff)),
                          "cold hit and miss counts")
            check(diff == stage["nvme_reads"] and
                  all(actual >= 2*reopen*n for actual, n in zip(diff, keys)), "missing reads")
            groups = [0]*4 if reopen else stage["client"]["msetnx_by_owner"]
            commands = stage["mset_commands"]
            check(stage["mset_extents"] == ([0]*4 if reopen else keys) and
                  stage["mset_commits"] == groups and
                  all(g <= c <= n*(1-reopen) for g, c, n in zip(groups, commands, keys)) and
                  stage["controller_writes"] == [c+g+1-reopen for c, g in zip(commands, groups)],
                  "publication counts")
    return runs


def aliases(runs, field="compact"):
    check([(s["seastar"], s[field]) for s in runs] ==
          [(a, b) for a in (False, True) for b in (False, True)], "missing runtime or layout")
    for run in runs:
        check(run["reads"] == ([1, 2, 3, 3] if run[field] else [1, 1, 1, 0])
              and run["checked"] == 4 and run["expiries"] == 1 and run["overwrites"] == 400
              and run["wraps"] >= 2 and min(run["relocated"], run["cleanings"]) > 0, "collision coverage")


def mixed(folder, order="SCCS"):
    baseline = None
    for i, mode in enumerate(order, 1):
        name = f"{i}-{mode}"
        arm = folder/name
        row = read(arm/"verified.json")
        path = arm/"stream.txt"
        r = complete(row, path, 60)
        load = row["load"]
        check(row["compact"] is (mode == "C") and row.get("dense", False) is (mode == "D")
              and row.get("word", False) is (mode == "W")
              and row["index_bytes"] == slot_bytes(max(KEYS), mode == "C", mode == "D", mode == "W")
              and load["routing"]["observed_keys"] == KEYS and load["routing"]["ring_start_pct"] == 75
              and load["first"] == LIMIT-sum(KEYS) and load["written"] == sum(KEYS)
              and load["payload_bytes"] == sum(KEYS)*8192 and
              len(row["hashes"]) == len(set(row["hashes"])) == 4 and hashes(row["hashes"]), "changed fixture")
        source = row["hashes"], load, r["digest"], r["live"]["seed_sha256"]
        check(baseline is None or baseline == source, "different starting images or final schedule")
        baseline = source
        lines = path.read_text().splitlines()
        get, = [fields(s.split()[1:]) for s in lines if s.startswith("GET ")]
        windows = [fields(s.split()[1:]) for s in lines if s.startswith("WINDOW ")]
        check(len(windows) == 60 and windows[-1]["backlog"] == r["deadlines"]["final_backlog"],
              "lost cutoff")
        yield name, r, get, max(w["backlog"] for w in windows)


def table(header, data):
    print("| " + " | ".join(header) + " |")
    print("|---|" + "---:|"*(len(header)-1))
    for line in data:
        print("| " + " | ".join(f"{x:,}" if type(x) is int else str(x) for x in line) + " |")
    print()


def capacity():
    full = parse(FULL.read_text())
    check((full["first"], full["count"]) == (0, LIMIT), "incomplete 100B scan")
    for owners in (4, 16, 64):
        s = plan(full["bins"], owners)
        c = plan(full["bins"], owners, compact=True)
        deadlines = s["expiry_bytes"] + s["parent_bytes"]
        yield owners, s["slot_bytes"]+deadlines, c["slot_bytes"]+deadlines, s["slot_bytes"]-c["slot_bytes"]


def inspection(folder):
    expected = []
    for n in (1, 4):
        keys = [0]*n
        for i in range(96):
            keys[shard(i.to_bytes(8, "little"), n)] += 1
        for ring in (False, True):
            expected.append(dict(owners=n, ring=ring, indexed=keys, generations=96+n))
    check(rows(folder/"inspection.jsonl") == expected, "incomplete offline verification")


def report(folder):
    a, b = indexes(parse((folder/"routes.json").read_text()),
                   [read(folder/f"{kind}.json") for kind in ("standard", "compact")])
    aliases(rows(folder/"collisions.jsonl"))
    inspection(folder)
    trials = live(rows(folder/"live.jsonl"))
    table(["Index", "Slot bytes", "Anonymous KiB after fill", "Swap KiB after fill"],
          ((s["index"], s["bytes"], s["insert"]["anon_kib"], s["insert"]["swap_kib"]) for s in (a, b)))
    table(["Phase", "Searches", "Probes", "Max probes", "Standard extra", "Compact extra", "Deleted markers"],
          ((k, a[k]["searches"], a[k]["probes"], a[k]["maximum"], a[k]["extra"], b[k]["extra"],
            a[k]["deleted"]) for k in PHASES))
    table(["Owners", "Standard with TTL, bytes", "Compact with TTL, bytes", "Bytes saved"], capacity())
    table(["Loaded as", "Reopened as", "Load reads", "GET + PTTL reads", "Extra cold reads"],
          ((kind, other, sum(r["load"]["nvme_reads"]), sum(r["verify"]["nvme_reads"]),
            sum(r["verify"]["nvme_reads"])-2*POP)
           for r, kind, other in zip(trials, ("standard", "compact"), ("compact", "standard"))))
    table(["Run", "GET p99 ms", "Dispatch p99 ms", "Reply p99 ms", "SETs by cutoff",
           "Max backlog", "Final backlog", "Drain ms"],
          ((name, f'{r["get_p99_ns"]/1e6:,.2f}', f'{g["dispatch_p99_ns"]/1e6:,.2f}',
            f'{g["rtt_p99_ns"]/1e6:,.2f}', sum(r["owner_counts"]["sets_in_window"]),
            peak, r["deadlines"]["final_backlog"], f'{r["deadlines"]["drain_ns"]/1e6:,.2f}')
           for name, r, g, peak in mixed(folder/"minute")))


if __name__ == "__main__":
    report(Path(sys.argv[1]) if len(sys.argv) > 1 else ARCHIVE)
