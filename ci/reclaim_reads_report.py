# SPDX-License-Identifier: BUSL-1.1
"""Reconcile SPDK source read counts, the client stream, and post-restart verification."""
import argparse
from copy import deepcopy
from functools import lru_cache
import json
from pathlib import Path
import re
import sys

from durable_report import check
from insert_report import load_bounds
sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"tools"))
from capacity_plan import trigger
from cycle_ledger import expires, key_id, shard
from live_schedule import Versions, sets_per_span
from stream_check import fields, verify
import client_placement
import read_interval
from settle_cleaning import verify_pass, verify_settlement, verify_stop

PROBE_MODES = {"Q": "probes", "S": "probe-scan"}
PROBE_ORDERS = ("QS", "SQ", "QSSQ", "SQQS")
SOCKET_POLICIES = {"U": "mixed", "L": "local"}
WIDTH_ORDERS = ("NW", "WN", "NWWN", "WNNW")
YIELD_ORDERS = ("NY", "YN", "NYYN", "YNNY")
LAYOUT_ORDERS = (*YIELD_ORDERS, *WIDTH_ORDERS, "OR", "RO", "ORRO", "ROOR", "orRO", "roOR", "orROORro", "roORROor")
DRAIN_ORDERS = ("APD", "DPA", "APDDPA", "DPAAPD", "PD", "DP", "PDDP", "DPPD")
DRAIN_MS = 100
ROOM_ORDERS = ("AH", "HA", "AHHA", "HAAH", "HE", "EH", "HEEH", "EHHE")
IDLE_MODES = ("D", "E", "J", "K", "F", "G", "T")
PACED_MODES = ("P", *IDLE_MODES)
ROOM_MODES = ("H", "E", "J", "K", "F", "G", "T")
ROOM_PCT = 76
ORDERS = [*PROBE_ORDERS, *ROOM_ORDERS, *(o for o in read_interval.ORDERS if o not in ROOM_ORDERS), *DRAIN_ORDERS, *LAYOUT_ORDERS, "UL", "LU", "ULLU", "LUUL", "AB", "BA", "ABBA", "BAAB", "ABC", "CBA", "ABCCBA", "CBAABC", "AP", "PA", "APPA", "PAAP", "IM", "MI", "IMMI", "MIIM"]


def idle(path, *, paced=False, wide=False, paired_reads=False, idle_ms=0):
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    modes = [False] if paced and not paired_reads else [False, True]
    commits, combined_reads = (147, 293) if wide else (256, 256)
    check(len(rows) == 2 * len(modes), "incomplete idle comparison")
    cases = [(runtime, merged) for runtime in ("native", "seastar") for merged in modes]
    for row, (runtime, merged) in zip(rows, cases):
        check(row.get("idle_ms", 0) == idle_ms and (not idle_ms or paced), "wrong quiet interval")
        if paced:
            check(row["timer"] == commits - 1 and row["growth"] == row["pressure"] == 0
                  and (idle_ms or row["observed_ns"] >= (1 if wide else 2) * 10**9), "invalid idle pacing")
        check(("wide" in row) == wide and (not wide or row["wide"] == 146 and row["writes"] == 294),
              "wrong number of wide relocations")
        if paired_reads:
            check(row["writes"] == (294 if wide else 257), "unexpected output runs")
        check(row["runtime"] == runtime and row["combined"] is merged and row["observed_ns"] > 0
              and row["commits"] == commits and row["pages"] == 6286 + commits and row["verified"] == 1023
              and row["reads"] == (combined_reads if merged else 1023), "wrong idle comparison")
    return rows


def routed_writes(plan, owners):
    schedule = Versions(plan["count"], plan["commands"])
    stride = pow(schedule.inverse, -1, schedule.width)
    issued = [0] * 20
    for block in range(plan["commands"] // 20):
        for lane in sorted((i - block) % 20 for i in (0, 7, 14)):
            slot = block * 20 + lane
            pos = (stride * issued[lane] + 31337 * lane) % schedule.width
            key = plan["first"] + 20 * pos + lane
            issued[lane] += 1
            yield slot, shard(key.to_bytes(8, "little"), owners)
    check(issued == schedule.counts, "wrong write rotation")


@lru_cache(maxsize=32)
def _owner_prefix(first, count, commands, ttl_ms, keys, completed):
    """Replay SETs in arrival order, separately from the key-order recovery scan."""
    plan = dict(first=first, count=count, commands=commands)
    schedule = Versions(count, commands)
    seen = [0]*20
    changed, expired, sets, acked = ([0]*len(keys) for _ in range(4))
    for slot, owner in routed_writes(plan, len(keys)):
        block, lane = divmod(slot, 20)
        sets[owner] += 1
        acked[owner] += block < completed[lane]
        # A lane visits every key once before repeating. Only the
        # last visit to each key can contribute a surviving expiry.
        changed[owner] += seen[lane] < schedule.width
        if schedule.counts[lane] - seen[lane] <= schedule.width:
            expired[owner] += bool(ttl_ms and expires(slot+1))
        seen[lane] += 1
    remaining = [n-e for n, e in zip(keys, expired, strict=True)]
    return dict(keys=list(keys), changed=changed, expired=expired, sets=sets, sets_in_window=acked,
                persistent=remaining, observed_keys=remaining)


def check_owner_prefix(row, stream):
    plan = stream["live"]
    counts = _owner_prefix(plan["first"], plan["count"], plan["commands"], plan["ttl_ms"],
                           tuple(row["load"]["routing"]["observed_keys"]), tuple(stream["completed_per_lane"]))
    recovered = row["recovered"]
    check(recovered["owner_counts"] == counts, "owner recovery or acknowledgment mismatch")
    pages = row["pages_per_owner"]
    required = sets_per_span(pages)
    minimum = min(counts["sets_in_window"])
    check(recovered["turnover"] == dict(pages_per_owner=pages, sets_required_per_owner=required,
                                        in_window=minimum >= required, after_drain=min(counts["sets"]) >= required),
          "incorrect foreground turnover")
    return dict(minimum_acked=minimum, full_spans=3*minimum//(pages-2))


def turnover_timing(path, plan, pages, rate):
    """Bound when each owner has acknowledged one ring span in SET data."""
    span = pages - 2
    scheduled = [0] * plan["owners"]
    sets = plan["commands"] // 20 * 3
    if sets < ((span + 2) // 3) * len(scheduled):
        return None
    writes = routed_writes(plan, len(scheduled))
    after = None
    with path.open(encoding="ascii") as lines:
        for line in lines:
            if not line.startswith("WINDOW "):
                continue
            w = fields(line.split()[1:])
            if after is not None:
                after["seconds"] += 1
                after["gets"] += w["gets"]
                after["late"] += w["late"]
                after["missed"] += int(w["late"] > w["gets"] // 100)
                after["worst_p99_ns"] = max(after["worst_p99_ns"], w["p99_ns"])
                continue
            for _ in range(w["sets"]):
                slot, owner = next(writes)
                pause = plan.get("read_seconds", 0) if slot >= plan["commands"] // 2 else 0
                check(slot // rate + pause + 1 == w["second"], "write schedule differs from stream")
                scheduled[owner] += 1
            # Charge every unfinished request to the least advanced owner,
            # even if it is a GET. Include only later complete windows.
            if 3 * (min(scheduled) - w["backlog"]) >= span:
                after = dict(by_second=w["second"], scheduled=scheduled, backlog=w["backlog"],
                             seconds=0, gets=0, late=0, missed=0, worst_p99_ns=0)
    return after


def cleaning_plan(plan, routes, rate):
    """Bound each owner's first possible cleanup using scheduled SETs only."""
    # Paired runs replay the same scheduled SETs. Keep only the small
    # per-owner bounds and never share a mutable result between trials.
    return deepcopy(_bounds(plan["first"], plan["count"], plan["commands"], plan["ttl_ms"],
                            routes["pages_per_shard"], routes["ring_start_pct"],
                            tuple(routes["observed_keys"]), rate))


@lru_cache(maxsize=16)
def _bounds(first, count, commands, ttl_ms, pages, pct, observed, rate):
    plan = dict(first=first, count=count, commands=commands)
    threshold = trigger(pages, pct)
    limits = [dict(sets=0, ttls=0, max_pages=3*n, earliest_ns=None) for n in observed]
    check(all(owner["max_pages"] < threshold for owner in limits), "cleanup during load")
    for slot, i in routed_writes(plan, len(limits)):
        owner = limits[i]
        ttl = int(ttl_ms > 0 and expires(slot + 1))
        owner["sets"] += 1
        owner["ttls"] += ttl
        # A full SET occupies three pages. Give each TTL a separate
        # tombstone at arrival, even when it would be overwritten.
        owner["max_pages"] += 3 + ttl
        if owner["earliest_ns"] is None and owner["max_pages"] >= threshold:
            owner["earliest_ns"] = slot * 10**9 // rate
    peak = max(owner["max_pages"] for owner in limits)
    control = next((p for p in range(75, 96) if peak < trigger(pages, p)), None)
    return dict(owners=limits, trigger_pages=threshold, no_cleanup_pct=control)


def control_trigger(plan, routes, rate):
    # Reject long schedules in constant time if even perfect distribution
    # and zero tombstones would overflow the highest available trigger.
    sets = (plan["commands"] // 20) * 3
    available = len(routes["observed_keys"]) * (trigger(routes["pages_per_shard"], 95) - 1)
    check(3 * (plan["count"] + sets) <= available, "too many writes for no-cleanup control")
    pct = cleaning_plan(plan, routes, rate)["no_cleanup_pct"]
    check(pct is not None and pct > 75, "no distinct control for this schedule")
    return pct


def validate(row, stream, merged, *, control=False, paced=False, settled=False, post_cleanup=None,
             extra_room=False):
    plan = stream["live"]
    recovery, load, state = row["recovered"], row["load"], row["before"]
    count = plan["count"]
    rate = plan["rate"] if "read_seconds" in plan else 3000
    check(stream["commands"] == rate * stream["seconds"] and plan["owners"] == 4
          and plan["first"] + count == 100_000_000_000 and plan["ttl_ms"] == 100
          and row["combined"] is merged and row["reopen_pct"] == 95, "wrong comparison settings")
    check(all((k in recovery) == (k in stream) for k in ("preparation", "due_sends", "pinned_cpus", "capture", "capture_stages"))
          and all(k in recovery and recovery[k] == value for k, value in stream.items() if k != "checked"),
          "timing or digest mismatch")
    coverage = Versions(count, plan["commands"]).coverage(plan["ttl_ms"])
    coverage["gets"] += plan.get("read_seconds", 0) * rate
    check(coverage["gets"] + coverage["sets"] == stream["commands"], "wrong read interval length")
    check(all(coverage[k] == recovery[k] for k in ("persistent", "expired"))
          and recovery["checked"] == load["written"] == count and load["first"] == plan["first"]
          and load["payload_bytes"] == 8192 * count and recovery["recovery_scan_ns"] > 0
          and row["reopen_ns"] > 0, "missing or wrong recovered data")
    owners = load["routing"]["observed_keys"]
    groups = load["msetnx_by_owner"]
    low, high, *_ = load_bounds(count, 4, load["workers"], load["checkpoint_keys"])
    check(load["action"] == "load" and load["count"] == count and load["elapsed_ns"] > 0
          and load["reused"] == load["checkpointed_before"] == 0
          and len(groups) == 4 and low <= sum(groups) <= high
          and all(0 <= g <= n <= 7 * g for g, n in zip(groups, owners)), "invalid grouped load")
    check(len(owners) == 4 and sum(owners) == count and owners == load["routing"]["expected_keys"]
          and load["routing"]["ring_start_pct"] == 75
          and load["routing"]["pages_per_shard"] == row["pages_per_owner"]
          and state["cache_mib"] == state["storage_refusals"] == 0
          and coverage["persistent"] <= state["keys"] <= count, "capacity or admission")
    check(len(row["hashes"]) == len(set(row["hashes"])) == 4 and all(re.fullmatch(r"[a-f0-9]{64}", s) for s in row["hashes"]),
          "missing image hash")
    start, end = row["initial"], row["final"]
    for phase in (start, end):
        for k in ("bytes_read", "bytes_written", "num_read_ops"):
            values = phase[k]
            check(len(values) == 4 and all(type(n) is int and n >= 0 and
                  (k == "num_read_ops" or n % 4096 == 0) for n in values), "invalid controller counters")
    check(sum(start["bytes_written"]) == 0 and end["bytes_written"] == row["controller_bytes"]
          and sum(end["bytes_written"]) >= state["pages_written"] * 4096 > 0
          and sum(end["bytes_read"]) >= state["pages_read"] * 4096 > sum(start["bytes_read"])
          and len(row["recovery_bytes"]) == 4 and all(n >= 0 and n % 4096 == 0 for n in row["recovery_bytes"]),
          "controller accounting")
    # All accepted SETs include an 8-byte key and 8 KiB value and need
    # three pages. Descriptors, expiry and relocation add to this minimum.
    writes = coverage["sets"]
    written = sum(end["bytes_written"])
    check(written >= 3 * writes * 4096, "missing foreground write traffic")
    routes = dict(load["routing"], ring_start_pct=ROOM_PCT) if extra_room else load["routing"]
    bounds = cleaning_plan(plan, routes, rate)
    if extra_room:
        check(settled and not (control or merged or post_cleanup) and row["trial_pct"] == ROOM_PCT,
              "wrong headroom comparison")
        pct = ROOM_PCT
    elif control:
        pct = bounds["no_cleanup_pct"]
        check(not merged and pct is not None and pct > 75 and row["trial_pct"] == pct,
              "wrong no-cleanup threshold")
    else:
        pct = row.get("trial_pct", 75)  # Original two-way runs used a fixed trigger.
        check(pct == 75, "changed cleaning trigger")
    check(len(row["cleaner"]) == 4, "missing owner")
    reasons = dict(growth=0, timer=0, pressure=0)
    check(row.get("paced", False) is paced and len(row.get("pacing", [])) == (4 if paced else 0)
          and not (paced and (merged or control)), "wrong cleaner pacing")
    wide = row.get("width", {}).get("enabled", False)
    batches = row.get("width", {}).get("commits", [0]*4)
    check(type(wide) is bool and len(batches) == 4 and (not wide or settled) and
          all(type(n) is int and n >= 0 for n in batches) and bool(sum(batches)) == wide,
          "invalid wide cleanup counts")
    for i, owner in enumerate(row["cleaner"]):
        commands, saved, commits = (owner[k] for k in ("reads", "reads_saved", "commits"))
        # A wide slice can read three additional sources and write one
        # more run. An unsettled INFO can include a pending read window.
        windows = commits + int(not settled)
        n = batches[i]
        check(n <= commits <= commands <= windows * (2 if merged else 5) + n * (1 if merged else 3)
              and 0 <= saved <= 3 * commands and (merged or not saved)
              and 0 <= owner["writes"] <= 2 * commits + n, "invalid owner counts")
        if paced:
            counts = row["pacing"][i]
            # One start per non-initial slice. INFO can include the
            # next submission before its final barrier.
            check(counts.keys() == reasons.keys() and all(type(n) is int and n >= 0 for n in counts.values())
                  and sum(counts.values()) <= commits, "invalid pacing counters")
            for key, n in counts.items():
                reasons[key] += n
        limit = bounds["owners"][i]
        check((not commands or limit["earliest_ns"] is not None)
              and end["bytes_written"][i] >= 3 * limit["sets"] * 4096,
              "impossible cleanup or missing SET traffic")
        # Before the first timed arrival, MGET and PTTL each inspect
        # every sealed three-page record. There is no page cache here.
        issued = end["num_read_ops"][i] - start["num_read_ops"][i]
        pages = (end["bytes_read"][i] - start["bytes_read"][i]) // 4096
        check(start["bytes_read"][i] >= owners[i] * 3 * 4096
              and 0 < start["num_read_ops"][i] <= start["bytes_read"][i] // 4096
              and commands + 2 * owners[i] <= issued <= pages
              and pages >= 6 * owners[i] + commands + saved, "missing device traffic")
    totals = {k: sum(owner[k] for owner in row["cleaner"]) for k in ("reads", "reads_saved", "commits")}
    check(totals["commits"] == state["checkpoints"] and bool(totals["reads_saved"]) == merged,
          "inconsistent publications")
    if "read_seconds" in plan:
        totals["prefix"] = check_owner_prefix(row, stream)
    if control:
        check(not any(totals.values()), "cleanup in control")
    else:
        check(totals["commits"] > 0, "missing cleanup")
    if paced:
        check(sum(reasons.values()) > 0, "missing paced starts")
        totals["pacing"] = reasons
    check(("settlement" in row) == settled, "wrong cleanup observation policy")
    if "at_stop" in row:
        check(not settled, "ambiguous cleanup observation")
        totals["at_stop"] = verify_stop(row, bounds)
    if settled:
        totals["settlement"] = verify_settlement(row, coverage, bounds)
    check(("pass" in row) == bool(post_cleanup), "wrong post-cleanup pass policy")
    if post_cleanup:
        check(settled, "need a settled baseline for explicit pass")
        totals["pass"] = verify_pass(row, post_cleanup, totals["settlement"])
    deadlines = stream["deadlines"]
    check((deadlines["drain_ns"] > 0) == (deadlines["final_backlog"] > 0), "drain mismatch")
    return dict(**totals, trial_pct=pct, bounds=bounds, gets=coverage["gets"], sets=writes,
                p99_ms=stream["get_p99_ns"] / 1e6, p999_ms=stream["get_p999_ns"] / 1e6,
                set_p99_ms=deadlines["set_p99_ns"] / 1e6, late=stream["late_gets"],
                missed=deadlines["missed_seconds"], expired=coverage["expired"],
                peak_backlog=stream["peak_backlog"], final_backlog=deadlines["final_backlog"],
                drain_ms=deadlines["drain_ns"] / 1e6,
                effective_rate=stream["commands"] / (stream["seconds"] + deadlines["drain_ns"] / 1e9),
                target_reads=sum(end["num_read_ops"]) - sum(start["num_read_ops"]),
                read_bytes=sum(end["bytes_read"]) - sum(start["bytes_read"]),
                write_bytes=written, controller_write_ratio=written / (writes * (8 + 8192)))


def probe_counts(row, mode, summary):
    record = row["probe"]
    owners, depth = record["owners"], record["depth"]
    check(record["policy"] == PROBE_MODES[mode] and len(owners) == 4 and type(depth) is int and depth == 8,
          "unmatched overwrite policy or depth")
    totals = dict(probes=0, front=0, scanned=0, checks=0, submitted=0)
    for o, limit in zip(owners, summary["bounds"]["owners"], strict=True):
        scan = mode == "S"
        names = {"probe_reads", "gets_during_probe", "ring_queued_probe_gets", "ring_queued_probe_reads"}
        if scan:
            names.update(("ring_probe_scan_gets", "ring_probe_scan_checks"))
        check(set(o) == names and all(type(n) is int and n >= 0 for n in o.values()),
              "wrong probe counters")
        checks = o.get("ring_probe_scan_checks", 0)
        moved = o.get("ring_probe_scan_gets", 0)
        reads = o["ring_queued_probe_reads"]
        resumed = o["ring_queued_probe_gets"]
        probes = o["probe_reads"]
        check(probes <= limit["sets"] and reads <= o["gets_during_probe"] <= probes*(depth-1)
              and reads <= resumed <= probes*(depth-1)
              and moved <= resumed and moved <= checks <= 15*probes, "probe work bound exceeded")
        totals["probes"] += probes
        totals["front"] += resumed-moved
        totals["scanned"] += moved
        totals["checks"] += checks
        totals["submitted"] += reads
    check(totals["probes"] and totals["front"] + totals["scanned"] <= summary["gets"],
          "missing probes or excess replies")
    return totals


def resumption(row, mode):
    resume = row["resume"]
    owners, depth = resume["owners"], resume["depth"]
    check(resume["policy"] == ("maintenance" if mode == "M" else "independent")
          and len(owners) == 4 and type(depth) is int and depth >= 2, "wrong resumption policy")
    totals = dict(independent_gets=0, maintenance_gets=0, independent_checks=0, maintenance_checks=0)
    for o, cleaning in zip(owners, row["cleaner"]):
        check(all(type(n) is int and n >= 0 for n in o.values()), "invalid resumption counts")
        for kind in ("independent", "maintenance"):
            # INFO may observe the current publication before its final flush.
            slices = (o["async_commits"] + 1 if kind == "independent" else
                      cleaning["commits"] + o["expiry_commits"] + 1 if mode == "M" else 0)
            gets, checks = o[f"ring_{kind}_gets"], o[f"ring_{kind}_checks"]
            check(gets <= checks <= 15*slices and gets <= depth*slices, "resumption budget exceeded")
            totals[kind+"_gets"] += gets
            totals[kind+"_checks"] += checks
    return dict(depth=depth, **totals)


def route_totals(plan, policy):
    """Independent routing check for every full-width SET and GET."""
    schedule = Versions(plan["count"], plan["commands"])
    stride = pow(schedule.inverse, -1, schedule.width)
    issued = [0]*20
    counts = dict(gets=0, sets=0, to0=0, to1=0, to2=0, to3=0)
    for slot in range(plan["commands"]):
        block, lane = divmod(slot, 20)
        write = (lane + block) % 20 in (0, 7, 14)
        index = issued[lane] if write else key_id(slot, plan["count"])//20
        issued[lane] += write
        if policy == "local" or (lane + block//20) % 4 == 0:
            continue
        position = (index*stride + lane*31337) % schedule.width
        key = plan["first"] + position*20 + lane
        owner = shard(key.to_bytes(8, "little"), 4)
        counts[f"to{owner}"] += 1
        counts["sets" if write else "gets"] += 1
    check(issued == schedule.counts, "different live schedule")
    return dict(mode=policy, sockets=80, forwarded=counts)


def check_priority(row, mode, bounds):
    p, settled = row["priority"], row["settlement"]
    check(p["enabled"] is (mode == "Y"), "changed cleanup priority")
    for key in ("commits", "joined", "expiry", "yields"):
        check(len(p[key]) == 4 and all(type(n) is int and n >= 0 for n in p[key]),
              "invalid scheduling counters")
    for i, owner in enumerate(bounds["owners"]):
        groups, joined, expiry = p["commits"][i], p["joined"][i], p["expiry"][i]
        advanced = settled["verified"][i]["commit_generations"] - settled["initial"][i]["commit_generations"]
        cleaned = row["cleaner"][i]["commits"]
        check(groups + joined == owner["sets"] <= 8*groups and expiry <= owner["ttls"]
              and groups + expiry + cleaned == advanced, "missing SETs or unaccounted generations")
        # A foreground grant can precede the first retirement. A second
        # requires a complete cleaner publication on this owner.
        check(p["yields"][i] <= min(groups, cleaned+1) and (p["enabled"] or not p["yields"][i]),
              "invalid priority grant count")
    return sum(p["yields"])


def compare(folder, order, *, settled=False, post_cleanup=None):
    baseline = None
    layouts = order in LAYOUT_ORDERS
    identities = set()
    if layouts:
        check(settled and post_cleanup in ("full", "cut"), "layout tests require two cold scans")
    results = []
    for i, mode in enumerate(order, 1):
        path = folder / f"{i}-{mode}"
        row = json.loads((path/"verified.json").read_text())
        stream = verify(path/"stream.txt", deadlines=True, timing=True, wait_bounds=bool(post_cleanup) or mode in SOCKET_POLICIES)
        timing = stream.pop("timing")
        waits = stream.pop("no_prior_wait", None)
        check(row.get("reclaim_idle_ms", 0) == (DRAIN_MS if mode in IDLE_MODES else 0), "wrong idle timer")
        if order in DRAIN_ORDERS or mode in IDLE_MODES:
            check(settled and "reclaim_idle_ms" in row, "idle drain needs full settlement")
        summary = validate(row, stream, mode == "B", control=mode == "C", paced=mode in PACED_MODES,
                           settled=settled, post_cleanup=post_cleanup, extra_room=mode in ROOM_MODES)
        interrupted = "read_seconds" in stream["live"]
        placement = order in client_placement.ORDERS
        check(("placement" in row) == placement and (not placement or interrupted),
              "missing or unexpected client placement")
        client_placement.verify_hosts(row, order)
        if "kernels" in row:
            summary["kernels"] = row["kernels"]
        if placement:
            summary["client_cpus"] = client_placement.verify(row["placement"], mode)
        pinned = order in client_placement.PINNED
        check(("pinned_cpus" in stream) == pinned
              and (not pinned or stream["pinned_cpus"] == summary["client_cpus"])
              and ("preparation" in stream) == (mode in ("G", "T"))
              and ("due_sends" in stream) == (mode == "T"), "wrong live worker or payload policy")
        check(("paired" in row) == ("capture_stages" in stream), "missing or unexpected owner stages")
        if "paired" in row:
            import live_pair
            summary["paired"] = live_pair.inspect(path, stream)
            check(summary["paired"] == row["paired"], "mismatched owner capture")
        if "capture" in stream:
            summary["capture"] = stream["capture"]
            for w, info in zip(summary["capture"]["windows"], timing["capture"], strict=True):
                w.update(info)
        if mode == "T":
            summary["due_sends"] = stream["due_sends"]
        if mode in ("G", "T"):
            summary["preparation"] = stream["preparation"]
        duty = order in read_interval.DUTY_ORDERS
        check(("end_pauses" in row) == duty and
              all((k in row.get("read_interval", {})) == duty for k in ("begin_pauses", "settled_pauses")),
              "unexpected read duty evidence")
        check(("read_interval" in row) == interrupted and
              ("midpoint" in row) == (order in ROOM_ORDERS and not interrupted),
              "unexpected or missing mid-run sample")
        if interrupted:
            check(order in read_interval.ORDERS and settled and not post_cleanup, "unmatched read pause")
            plan = stream["live"]
            half = cleaning_plan(dict(plan, commands=plan["commands"]//2),
                                 dict(row["load"]["routing"], ring_start_pct=row["trial_pct"]), plan["rate"])
            summary["read_interval"] = read_interval.verify(row, stream, summary, half)
            if duty:
                summary["read_interval"]["duty"] = read_interval.check_pauses(row, mode)
            summary["read_interval"]["delay"] = dict(timing["late_gets"], after_get=timing["after_get"],
                                                     after_set=timing["after_set"])
        elif order in ROOM_ORDERS:
            from cleanup_room import split
            check(settled and not post_cleanup, "need a settled run without a checkpoint")
            summary["halves"] = split(row, path/"stream.txt", stream, summary)
        else:
            check(order not in read_interval.ORDERS, "missing read pause")
        if mode in SOCKET_POLICIES:
            check(stream.get("routing") == route_totals(stream["live"], SOCKET_POLICIES[mode]),
                  "wrong full-value socket placement")
            summary["routing"] = stream["routing"]
        else:
            check("routing" not in stream, "unexpected owner sockets")
        if waits:
            summary["no_prior_wait"] = waits
        check(("probe" in row) == (mode in PROBE_MODES), "missing or unexpected probe comparison")
        if mode in PROBE_MODES:
            check(order in PROBE_ORDERS and settled and not post_cleanup and not interrupted,
                  "invalid probe comparison")
            summary["probe"] = probe_counts(row, mode, summary)
        check(("resume" in row) == (mode in "IM"), "missing or unexpected resumption data")
        if mode in "IM":
            summary["resume"] = resumption(row, mode)
        if settled:
            summary["turnover"] = turnover_timing(path/"stream.txt", stream["live"],
                                                  row["pages_per_owner"], stream["live"].get("rate", 3000))
        for key in ("mean_unfinished", "peak_unfinished_lower_bound",
                    "peak_waiting_gets_lower_bound", "waiting_arrival_second"):
            summary[key] = timing[key]
        summary["dispatch_p99_ms"] = timing["dispatch_p99_ns"] / 1e6
        summary["rtt_p99_ms"] = timing["rtt_p99_ns"] / 1e6
        summary["blocked_fraction"] = (timing["blocked_ns"] / timing["dispatch_ns"]
                                       if timing["dispatch_ns"] else None)
        check(("layout" in row) == layouts, "missing or unexpected replacement layout")
        check(("priority" in row) == (order in YIELD_ORDERS), "missing or unexpected scheduling data")
        if order in YIELD_ORDERS:
            summary["yields"] = check_priority(row, mode, summary["bounds"])
        check(("width" in row) == (order in WIDTH_ORDERS), "missing or unexpected width data")
        if order in WIDTH_ORDERS:
            check(row["width"]["enabled"] == (mode == "W"), "changed automatic cleanup width")
            summary["wide_commits"] = sum(row["width"]["commits"])
        if layouts:
            from set_layout_report import check_layout
            summary["layout"] = check_layout(row, mode, summary, identities, post_cleanup)
            if not order.isupper():
                check(("commands" in row) == mode.isupper(), "missing or unexpected paired capture")
            # Verify equality of logical images. Physical reads differ
            # because rotation inspects an additional 512 slots per owner.
            source = row["layout"]["files"], ("commands" in row if order.isupper() else None)
        else:
            check("commands" not in row and "commands" not in row.get("pass", {}), "unexpected recording")
            source = row["initial"]
        inputs = (row["load"], row["hashes"], source, stream["digest"], stream["seconds"],
                  row.get("resume", {}).get("depth"), "at_stop" in row, row.get("placement", {}).get("topology"),
                  row.get("kernels"), row.get("placement", {}).get("client_topology"))
        if baseline is None:
            baseline = inputs
        check(inputs == baseline, "different initial images or schedules")
        results.append(dict(trial=path.name, keys=stream["live"]["count"],
                            seconds=stream["seconds"], **summary))
    captured = [i for i, t in enumerate(results, 1) if "capture" in t]
    if captured:
        check(len(captured) == len(results) or (order in client_placement.EVEN_PAIRS and captured == [3, 4, 7, 8]),
              "missing or unmatched captured trials")
        check(len({(t["capture"]["first"], t["capture"]["last"], "paired" in t,
                    "poller" in t.get("paired", {}), "worker_cpu" in t["capture"],
                    "attempt_cpu" in t["capture"])
                   for t in results if "capture" in t}) == 1,
              "different capture windows across trials")
    return results


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    cli.add_argument("order", choices=ORDERS)
    cli.add_argument("--settled", action="store_true", help="require post-traffic accounting")
    cli.add_argument("--post-cleanup", choices=("full", "cut"), help="require the second recovery scan")
    args = cli.parse_args()
    for trial in compare(args.folder, args.order, settled=args.settled, post_cleanup=args.post_cleanup):
        print(json.dumps(trial))
