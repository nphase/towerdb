# SPDX-License-Identifier: BUSL-1.1
"""Reconcile offered work, target recordings and cold scans for the one-poller comparison."""
import argparse
from functools import lru_cache
import hashlib
import json
from pathlib import Path
import re

from durable_report import check
from flush_trace import FLOOR, ORDER, RATE, NS, analyze
from nvme_activity import queue_activity
import recovery_audit
from live_cut import prefixes
from live_schedule import Versions, sets_per_span, writes
from stream_check import fields, verify
from cycle_ledger import expires, shard

ARCHIVE = Path(__file__).resolve().parents[1]/"docs/results/flush-target"
KEYS = [3997, 3911, 4029, 4063]
COUNT, PAGES = sum(KEYS), 16516
FIRST = 100_000_000_000 - COUNT


def read(path):
    return json.loads(path.read_text())


def hashes(values):
    return all(re.fullmatch("[0-9a-f]{64}", s) for s in values)


def faults(path):
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    expected = []
    for runtime in ("native", "seastar"):
        for failure in ("submit1", "complete1", "submit2", "complete2", None):
            early = failure in ("submit1", "complete1")
            expected.append(dict(runtime=runtime, fault=failure, errors=int(bool(failure)),
                                 ops="WF" if early else "WFWF", acknowledged=failure is None,
                                 recovered="old" if early else "new"))
    check(rows == expected, "missing fault or wrong acknowledgment")


def validate_stats(row):
    if len(row["owners"]) == 4:
        p = row["pause"]
        check(0 <= p["owner"] < 4 and 0 <= p["observer"] < 4 and p["owner"] != p["observer"]
              and p["pending"] == 1 and p["age_ns"] >= 5_000_000, "missing live stall")
        s = row["owners"][p["owner"]]["stats"]
        check(s["read_commands"] > p["before"] and s["read_slow"] >= 1 and
              s["read_max_ns"] >= p["age_ns"], "delayed read did not complete")
    commands = 0
    for owner in row["owners"]:
        s = owner["stats"]
        check(s["read_commands"] == owner["reads"] >= 8 and s["data_commands"] == 3 and
              s["descriptor_commands"] == 2 and owner["writes"] == 5 and s["flush_commands"] == 4,
              "INFO disagrees with physical commands")
        for op in ("read", "data", "descriptor", "flush"):
            c = {k.removeprefix(op+"_"): v for k, v in s.items() if k.startswith(op+"_")}
            commands += c["commands"]
            check(len(c) == 9 and c["pending"] == c["oldest_ns"] == 0 and
                  0 <= c["slow_gap"] <= c["late_gap"] <= c["late"] <= c["commands"] and
                  0 <= c["slow"]-c["slow_gap"] <= c["late"]-c["late_gap"] and
                  0 < c["max_ns"] <= c["total_ns"] <= c["max_ns"] * c["commands"] and
                  (c["max_ns"] >= 250000) == bool(c["late"]) and
                  (c["max_ns"] >= 5000000) == bool(c["slow"]), "invalid latency totals")
    check(commands == row["completed"], "INFO flush count")


def population(r, seconds):
    plan = r["live"]
    c = r["owner_counts"]
    check(r["checked"] == COUNT and plan["count"] == COUNT and plan["first"] == FIRST and
          plan["format"] == 2 and plan["owners"] == 4 and plan["commands"] == seconds*RATE and
          plan["ttl_ms"] == 100 and hashes([plan["seed_sha256"]]), "population or schedule")
    check(c["keys"] == KEYS and c["observed_keys"] == c["persistent"] and
          len(c["expired"]) == len(c["persistent"]) == len(c["sets"]) == 4 and
          all(0 <= a <= k and a+b == k for a, b, k in zip(c["expired"], c["persistent"], KEYS)) and
          r["persistent"] == sum(c["persistent"]) and r["expired"] == sum(c["expired"]), "cold counts")


@lru_cache(maxsize=1)
def routes():
    return [shard((FIRST+i).to_bytes(8, "little"), 4) for i in range(COUNT)]


def owners(r, prefix, cut=None):
    """Replay the lane permutation independently of the server's per-owner tallies."""
    c = r["owner_counts"]
    schedule = Versions(COUNT, r["live"]["commands"])
    values = {k: [0]*4 for k in ("keys", "changed", "sets", "expired", "sets_in_window")}
    possible = [0]*4
    for offset, owner in enumerate(routes()):
        version, visits, within = schedule.history(offset, prefix, interrupted=bool(cut))
        values["keys"][owner] += 1
        values["changed"][owner] += visits > 0
        values["sets"][owner] += visits
        values["sets_in_window"][owner] += within
        old = expires(version)
        new = expires(cut["pending"][offset]) if cut and offset in cut["pending"] else old
        values["expired"][owner] += old and new
        possible[owner] += old or new
    for k in ("keys", "sets", "changed"):
        check(c[k] == values[k], "owner mismatch for " + k)
    check(all(lo <= actual <= hi for lo, actual, hi in zip(values["expired"], c["expired"], possible)),
          "owner expiry mismatch")
    if not cut:
        check(c["sets_in_window"] == values["sets_in_window"], "wrong on-time owner")


def interrupted(folder, seconds):
    r = read(folder/"interrupted.json")["recovered"]
    population(r, seconds)
    raw = (folder/"stream.txt").read_bytes()
    lines = raw.decode("ascii").splitlines()
    seal = hashlib.sha256(raw[:raw.rfind(b"CUT_SHA256 ")]).hexdigest()
    check(lines[-1] == f"CUT_SHA256 {seal}" and r["witness_sha256"] == seal and
          r["complete"] is False and not (folder/"timing.json").exists(), "unsealed interruption")
    plan = fields(lines[0].split())
    check(plan["keys"] == COUNT and plan["live_first"] == FIRST and plan["rate"] == RATE
          and plan["clients"] == 20 and plan["seconds"] == seconds, "wrong partial run")
    windows = [fields(line.split()[1:]) for line in lines if line.startswith("WINDOW ")]
    check(len(windows) < seconds and all(w["second"] == i+1 and w["refused"] == 0 and
          w["gets"] == 2550 and w["sets"] == 450 for i, w in enumerate(windows)), "cut windows")
    records = [fields(line.split()[1:]) for line in lines if line.startswith("INTERRUPTED ")]
    parts = fields(lines[-2].split()[1:])
    check(lines[-2].startswith("INTERRUPTED_END ") and
          b"".join(parts[f"seed{i}"].to_bytes(8, "little") for i in range(4)).hex() ==
          r["live"]["seed_sha256"], "cut seed")
    cut = prefixes(plan, records, len(windows))
    owners(r, cut["prefix"], cut)
    c = r["owner_counts"]
    check(json.loads(json.dumps(cut)) == r["interrupted"] and sum(c["sets"]) == cut["acknowledged_sets"],
          "recovered prefix")
    outcomes = ["pending_previous", "pending_attempted", "pending_indistinguishable"]
    check(all(sum(c[k]) == r[k] for k in outcomes) and
          all(sum(c[k][i] for k in outcomes) == owner["pending_sets"] for i, owner in enumerate(cut["by_owner"])),
          "unaccounted pending SET")
    check("benchmark request failed" in (folder/"failure.txt").read_text() and
          json.loads((folder/"failure.jsonl").read_text().splitlines()[0])["phase"] == "run",
          "missing failure")
    return r


def complete(row, path, seconds):
    s = verify(path, deadlines=True)
    r = row["recovered"]
    population(r, seconds)
    check(all(r[k] == v for k, v in s.items() if k != "checked") and r["seconds"] == seconds and
          r["commands"] == RATE*seconds and r["deadlines"]["gets"] == 2550*seconds and
          len(r["completed_per_lane"]) == 20, "wrong stream")
    check(row["pages_per_owner"] == PAGES and row["reopen_pct"] == 95 and
          row["before"]["storage_refusals"] == row["before"]["cache_mib"] == 0 and
          row["before"]["checkpoints"] > 0 and row["controller_bytes"] == row["final"]["bytes_written"],
          "wrong configuration")
    c = r["owner_counts"]
    recovery_audit.validate(row["audit"], row["recovery_bytes"], c)
    coverage = Versions(COUNT, r["commands"]).coverage(100)
    check(all(sum(c[k]) == coverage[k] for k in ("changed", "expired", "persistent", "sets")), "coverage")
    through = c["sets_in_window"]
    prefix = r["completed_per_lane"]
    owners(r, [writes(i, n) for i, n in enumerate(prefix)])
    need = sets_per_span(PAGES)
    check(len(through) == 4 and all(0 <= n <= m for n, m in zip(through, c["sets"])) and
          sum(through) == sum(writes(i, n) for i, n in enumerate(prefix)) and
          r["commands"]-sum(prefix) == r["deadlines"]["final_backlog"] and
          r["turnover"] == dict(after_drain=min(c["sets"]) >= need, in_window=min(through) >= need,
                                pages_per_owner=PAGES, sets_required_per_owner=need), "deadline turnover")
    check(queue_activity(1, row["initial"], row["final"])[2] > 0, "missing barriers")
    return r


def timing(t, row, path):
    r = row["recovered"]
    secs = r["seconds"]
    duration = secs*NS + r["deadlines"]["drain_ns"]
    aio = row["target_mode"] == "aio"
    check(hashes([t["bdev_sha256"], t["client_sha256"]]) and row["timed"], "missing timing evidence")
    nf = sum(t["flushes"])
    forced = t.get("forced", [0]*4)
    check(len(forced) == 4 and all(type(n) is int and n >= 0 for n in forced)
          and (min(forced) > 0 if row.get("descriptor_fua") else sum(forced) == 0), "FUA counts")
    check(t["reads"] == row["final"]["num_read_ops"] and t["writes"] == row["final"]["num_write_ops"]
          and nf == queue_activity(1, row["initial"], row["final"])[2] and
          sum(t["reads"])+sum(t["writes"])+nf == t["records"], "trace command counts")
    for i in range(4):
        n, tail = t["flushes"][i]+forced[i], t["tail_writes"][i]
        if row.get("descriptor_fua"):
            check(n//2 == forced[i] and (n%2 == 0 or tail == 0), "missing FUA descriptor")
        check(0 < n and 0 <= tail <= (1 if n % 2 else 8) and
              0 <= t["empty"][i] <= row["owners"][i]["ring_async_commits"]+1, "publication sequence")
        # A descriptor can be readable even when its final barrier was never issued.
        expected = 1 + row["load"]["msetnx_by_owner"][i] + n//2 + (n % 2)*tail
        check(row["audit"]["start"][i]["generation"] == expected, "unexpected cold generation")
    check(0 < t["during_client"] <= nf+sum(forced) and 0 < t["latency_p99"] <= t["latency_max"] and
          0 <= t["overlapping"] < t["during_client"] and 1 <= t["peak"] <= 4 and
          0 <= t["reads_during"] <= t["observed_reads"] <= sum(t["reads"]) and
          (aio or (t["peak"] == 1 and t["reads_during"] == t["overlapping"] == 0)), "overlap")
    check(len(t["flush_by_second"]) == secs and all(0 <= n <= NS for n in t["flush_by_second"])
          and sum(t["flush_by_second"]) <= t["hold"]["F"] <=
          sum(t["flush_by_second"])+r["deadlines"]["drain_ns"] and
          sum(t["hold"].values()) <= duration and
          all(0 < t["largest"][k] <= t["hold"][k] for k in "RWF"), "target occupation")
    waits = [fields(line.split()[1:])["blocked_ns"] for line in path.read_text().splitlines()
             if line.startswith("WINDOW ")]
    d, chains = t["deadline"], t["chains"]
    totals = {line.split()[0]: fields(line.split()[1:]) for line in path.read_text().splitlines()
              if line.startswith(("GET_SUM ", "SET_SUM "))}
    for op in ("GET", "SET"):
        x = t["exchange"][op]
        check(0 <= x["sync_ns"] <= x["rtt_ns"] == totals[op+"_SUM"]["rtt_ns"] and
              0 <= x["majority"] <= x["slow"] <= x["rtt_ns"]//FLOOR, "reply time")
    tail = t["tail"]
    check(min(tail.values()) >= 0 and tail["prior"] + tail["dispatch"] + tail["sent"] ==
          tail["scheduled"] <= r["late_gets"] and tail["prior"] <= d["blocked"] and
          t["exchange"]["GET"]["slow"] <= tail["scheduled"], "47 ms attribution")
    check(set(d) == {"blocked", "dispatch", "outside", "R", "W", "F"} and min(d.values()) >= 0
          and sum(d.values()) == r["late_gets"] and set(chains) == {"GET", "SET"}
          and sum(c["wait"] for c in chains.values()) == sum(waits) and
          all(0 <= c["direct"] <= c["wait"] for c in chains.values()) and
          d["blocked"] <= sum(c["reads"] for c in chains.values()) <= 2550*secs, "deadline attribution")


def series(folder, pilot=False, initial=False, replay=False, descriptor=False, pair=False):
    setup = read(folder/"setup.json")
    order, seconds = ("IA", 3) if pilot else (ORDER, 60)
    if descriptor:
        order = "AP" if pilot or pair else "APpaapPA"
        check(setup.get("nvme_stats", False) is pair, "wrong initiator settings")
    check(setup["order"] == order and set(setup["binaries"]) == {"tower_flush", "towerd", "towerctl", "latency"}
          and hashes(setup["binaries"].values()), "unexpected setup")
    if initial:
        # First campaign aborted at the first timeout. The later driver
        # preserves raw cut traces and keeps testing fresh copies.
        order = order[:2]
    names = [f"{i}-{a}" for i, a in enumerate(order, 1)]
    check({p.name for p in folder.iterdir() if p.is_dir()} == set(names), "arm order")
    rows = {}
    baseline = digest = seed = None
    for name in names:
        arm = folder/name
        mode = "aio" if name[-1].upper() in ("A", "P") else "inline"
        timed = name[-1].isupper()
        failed = (arm/"interrupted.json").exists()
        check(failed != (arm/"verified.json").exists(), "ambiguous result")
        if initial:
            check(failed == (name == "2-A"), "expected original interruption")
        if failed:
            r = interrupted(arm, seconds)
            rows[name] = (r, None, None)
            if initial:
                # The original failed arm has no saved copy hashes.
                check(r["live"]["seed_sha256"] == seed, "wrong interrupted seed")
                continue
            row = read(arm/"source.json")
        else:
            row = read(arm/"verified.json")
            check(row.get("descriptor_fua", False) is (name[-1].upper() == "P"), "wrong descriptor mode")
            r = complete(row, arm/"stream.txt", seconds)
            check(digest is None or digest == r["digest"], "different scheduled work")
            digest = r["digest"]
            get, = [fields(s.split()[1:]) for s in (arm/"stream.txt").read_text().splitlines()
                    if s.startswith("GET ")]
            t = None
            if timed:
                if replay:
                    t = analyze(arm)
                    timing(t, row, arm/"stream.txt")
                    path = arm/"timing.json"
                    if not path.exists():
                        path.write_text(json.dumps(t, sort_keys=True)+"\n")
                    check(read(path) == t, "timing replay mismatch")
                else:
                    t = read(arm/"timing.json")
                    timing(t, row, arm/"stream.txt")
            else:
                check(not (arm/"timing.json").exists(), "unexpected timing")
            rows[name] = (r, get, t)
        check(row["timed"] is timed and row["target_mode"] == mode, "incorrect target mode")
        load = row["load"]
        check(load["written"] == COUNT and load["first"] == FIRST and
              load["payload_bytes"] == 8192*COUNT and load["routing"]["observed_keys"] == KEYS and
              load["routing"]["ring_start_pct"] == 75 and len(row["hashes"]) == len(set(row["hashes"])) == 4 and
              hashes(row["hashes"]), "unexpected load")
        source = row["hashes"], load
        check(baseline is None or source == baseline, "changed starting images")
        baseline = source
        check(seed is None or seed == r["live"]["seed_sha256"], "changed seed")
        seed = r["live"]["seed_sha256"]
    return rows


def report(rows):
    print("| Run | GET p99 ms | Dispatch p99 ms | Reply p99 ms | SETs by cutoff | Backlog | Drain ms | All owners turned over by cutoff |")
    print("|---|---:|---:|---:|---:|---:|---:|---|")
    for name, (r, get, t) in rows.items():
        if get is None:
            print(f"| {name} | Failed | — | — | — | — | — | — |")
            continue
        d = r["deadlines"]
        print(f'| {name} | {r["get_p99_ns"]/1e6:,.2f} | {get["dispatch_p99_ns"]/1e6:,.2f} | '
              f'{get["rtt_p99_ns"]/1e6:,.2f} | {sum(r["owner_counts"]["sets_in_window"]):,} | '
              f'{d["final_backlog"]:,} | {d["drain_ns"]/1e6:,.2f} | {"yes" if r["turnover"]["in_window"] else "no"} |')
    print()
    print("| Run | Sync issue s | Sync p99 ms | Longest sync ms | Reads during sync | GETs waiting for a reply at 250 µs | Late GETs |")
    print("|---|---:|---:|---:|---:|---:|---:|")
    for name, (r, get, t) in rows.items():
        if t:
            print(f'| {name} | {t["hold"]["F"]/NS:,.3f} | {t["latency_p99"]/1e6:,.2f} | '
                  f'{t["latency_max"]/1e6:,.2f} | {t["reads_during"]:,} / {t["observed_reads"]:,} | '
                  f'{t["deadline"]["blocked"]:,} | {r["late_gets"]:,} |')
    print()
    print("| Run | Scheduled GETs ≥47.186 ms | Prior reply alone | Other dispatch | Already sent | GET round trips ≥47.186 ms | Majority inside sync issue | GET round-trip time inside sync issue |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    for name, (_, _, t) in rows.items():
        if t:
            b, x = t["tail"], t["exchange"]["GET"]
            print(f'| {name} | {b["scheduled"]:,} | {b["prior"]:,} | {b["dispatch"]:,} | {b["sent"]:,} | '
                  f'{x["slow"]:,} | {x["majority"]:,} | {x["sync_ns"]/x["rtt_ns"]:.2%} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", nargs="?", type=Path, default=ARCHIVE/"minute")
    cli.add_argument("--replay", action="store_true", help="read raw trace files in the original output")
    kind = cli.add_mutually_exclusive_group()
    kind.add_argument("--pilot", action="store_true")
    kind.add_argument("--initial", action="store_true")
    args = cli.parse_args()
    report(series(**vars(args)))
