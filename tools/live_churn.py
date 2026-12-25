# SPDX-License-Identifier: BUSL-1.1
"""Mutate a dedicated checkpointed capacity fixture once, then verify after restart."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import threading
import time

import redis
import capacity_journal as progress
from capacity_plan import match_counts
from churn_plan import validate
from live_capacity import BATCH, batches, owner, preflight
from live_schedule import POLL_POLICIES, SOCKET_COUNTS, Versions, sets_per_span, writes
from powercheck import connect, require, value
from recovery_reads import EXPIRY_WAIT_MS, check_population, execute_reads, read_only_id
from offline_live import inspect
import live_capture
import live_cut
import live_writes
import native_scan
import scan_journal


def run(args, state, owners, *, before=None):
    fds = () if args.live_timing_fd is None else (args.live_timing_fd,)
    cmd = [args.latency, "--churn-ms", str(args.ttl_ms), "--live-range", str(state.first),
           *(["--read-seconds", str(args.read_seconds)] if args.read_seconds else []),
           *(["--capture-window", *map(str, args.capture_window), live_capture.sidecar(args.log)]
             if args.capture_window else []),
           *(["--capture-attempts" if args.capture_cpu == 2 else "--capture-cpu"] if args.capture_cpu else []),
           *(["--live-timing-fd", str(fds[0])] if fds else []),
           *(["--live-stages"] if args.live_stages else []),
           "--verify-paired" if args.paired_pttl else "--verify-mget", str(owners), "--windows-stream",
           *(["--owner-sockets", args.owner_sockets] if args.owner_sockets else []),
           *(["--owner-window", str(args.owner_window)] if args.owner_window else []),
           *(["--owner-lanes"] if args.owner_lanes else []),
           *(["--prepare-values"] if args.prepare_values else []),
           *(["--due-sends"] if args.due_sends else []),
           *(["--poll-policy", args.poll_policy] if args.poll_policy else []),
           "--poll-workers", str(args.workers), *(["--pin-workers"] if args.pin_workers else []),
           "--tls", args.host, args.certs / "server-ca.crt", args.certs / "client.crt",
           args.certs / "client.key", str(args.port), str(args.sockets or 20), str(args.rate), str(args.seconds),
           str(state.count)]
    with args.log.open("x+b") as log:
        process = subprocess.run(cmd, stdout=log, pass_fds=fds, env=dict(os.environ, TOWER_CAPACITY_SEED=state.seed.hex()))
        if process.returncode == 4:
            log.seek(0)
            live_cut.inspect(log, state, owners, sealing=args)
            log.flush()
        os.fsync(log.fileno())
        if process.returncode == 4:
            raise ValueError("interrupted stream sealed for verify-cut, performance run failed")
        process.check_returncode()
    if before is not None:
        # An idle control connection may have expired during a long run.
        with connect(args) as control:
            after = live_writes.sample(control.info(), owners)
    result = inspect(args.log, state, owners)
    if before is not None:
        result["engine_writes"] = live_writes.measure(before, after, result)
    if args.read_seconds and hasattr(os, "sched_getaffinity"):
        # The latency subprocess inherits this Linux affinity mask.
        result["client_cpus"] = sorted(os.sched_getaffinity(0))
    require(result["commands"] == args.rate * args.seconds and result["seconds"] == args.seconds
            and result["live"].get("read_seconds") == args.read_seconds
            and result["live"]["ttl_ms"] == args.ttl_ms
            and result["live"].get("sockets", 20) == (args.sockets or 20), "unexpected schedule")
    trace = result.get("capture")
    require(([trace["first"], trace["last"]] if trace else None) == args.capture_window,
            "unexpected capture range")
    require(live_capture.cpu_mode(trace or {}) == args.capture_cpu, "unexpected CPU capture")
    require(bool(result.get("capture_stages")) == bool(args.capture_window and args.live_stages),
            "unexpected stage capture")
    require(("pinned_cpus" in result) == args.pin_workers, "unexpected CPU pinning")
    if args.pin_workers:
        require(result["pinned_cpus"] == sorted(os.sched_getaffinity(0)), "unexpected worker assignment")
    require(result.get("owner_window", {}).get("limit") == args.owner_window, "unexpected owner window")
    require((result["live"]["format"] == 5) == args.owner_lanes, "unexpected owner lanes")
    require(("due_sends" in result) == args.due_sends, "unexpected send priority")
    require(result.get("poll_policy", {}).get("mode") == args.poll_policy, "unexpected poll policy")
    require(("paired_pttl" in result["live"]) == args.paired_pttl, "unexpected preflight mode")
    require(("preparation" in result) == args.prepare_values, "unexpected value preparation")
    require(result.get("routing", {}).get("mode") == args.owner_sockets, "unexpected owner socket mode")
    return result


def recover(client, state, result, workers, expiry_wait_ms=EXPIRY_WAIT_MS, *, native=None,
            recovery_id=None):
    plan = result["live"]
    owner_lanes = plan["owners"] if plan["format"] == 5 else 0
    versions = Versions(state.count, plan["commands"], first=state.first, owner_lanes=owner_lanes)
    if plan["ttl_ms"]:
        time.sleep(plan["ttl_ms"] / 1000 + .01)
    stop = threading.Event()

    owners = plan["owners"]
    completed = result.get("completed_per_lane")
    prefix = None if completed is None else [writes(i, n) for i, n in enumerate(completed)]
    cut = result.get("interrupted")
    # Each worker owns disjoint IDs. Keep only unresolved SETs (at most one per socket).
    pending_outcomes = {}
    if cut:
        prefix = cut["prefix"]
    elif plan["format"] in (3, 5):
        prefix = [writes(i % 20, n) for i, n in enumerate(result["last_round_per_socket"])]

    def expected(i, v):
        if plan["ttl_ms"] and v and (v - 1) // 20 % 16 == 0:
            return None
        return value(state.seed, i, v + 1)

    def scan(groups):
        counts = {k: [0] * owners for k in ("keys", "sets", "changed", "expired")}
        if cut:
            for field in ("pending_previous", "pending_attempted", "pending_indistinguishable"):
                counts[field] = [0] * owners
        elif prefix is not None:
            counts["sets_in_window"] = [0] * owners
        try:
            with client.pipeline(transaction=False) as pipe:
                for ids in groups:
                    if stop.is_set():
                        break
                    for i in ids:
                        k = i.to_bytes(8, "little")
                        pipe.get(k).pttl(k)
                    replies = execute_reads(pipe, recovery_id)
                    require(len(replies) == len(ids) * 2, "short recovery pipeline")
                    for j, i in enumerate(ids):
                        offset = i - state.first
                        v, visits, within = versions.history(offset, prefix, interrupted=bool(cut))
                        shard = owner(i.to_bytes(8, "little"), owners)
                        actual, ttl = replies[2*j], replies[2*j+1]
                        missing = actual is None
                        previous = expected(i, v)
                        matches = actual == previous
                        if cut and offset in cut["pending"]:
                            attempted = expected(i, cut["pending"][offset])
                            outcome = live_cut.classify(actual, previous, attempted)
                            matches = outcome is not None
                            if matches:
                                counts["pending_" + outcome][shard] += 1
                                pending_outcomes[offset] = outcome
                        require(matches and ttl == (-2 if missing else -1),
                                f"recovery mismatch at ID {i} version {v}")
                        counts["keys"][shard] += 1
                        counts["sets"][shard] += visits
                        if prefix is not None and not cut:
                            counts["sets_in_window"][shard] += within
                        counts["changed"][shard] += bool(visits)
                        counts["expired"][shard] += missing
            return counts
        except BaseException:
            stop.set()
            raise

    start = time.monotonic_ns()
    if native:
        counts = native_scan.scan(native, state.first, state.count, state.seed, owners, workers,
                                  commands=plan["commands"], ttl_ms=plan["ttl_ms"], prefix=prefix, cut=cut,
                                  owner_lanes=bool(owner_lanes), recovery_id=recovery_id)
        if "scan_resume" in counts:
            result = dict(result, scan_resume=counts.pop("scan_resume"))
        skipped = counts.pop("skipped")
        if cut:
            # Only the bounded unresolved set needs two possible values.
            ids = [state.first + offset for offset in sorted(cut["pending"])]
            pending = scan(ids[j:j+BATCH] for j in range(0, len(ids), BATCH))
            require(pending["keys"] == skipped, "native skip counts disagree with pending owners")
            for field, part in pending.items():
                counts[field] = [a+b for a, b in zip(counts.get(field, [0]*owners), part)]
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            groups = (batches(state.first, state.count, workers, w) for w in range(workers))
            totals = list(pool.map(scan, groups))
        counts = {k: list(map(sum, zip(*(t[k] for t in totals)))) for k in totals[0]}
    counts["persistent"] = [k - e for k, e in zip(counts["keys"], counts["expired"])]
    checked, expired = sum(counts["keys"]), sum(counts["expired"])
    if cut:
        resolved = {k: sum(v) for k, v in counts.items() if k.startswith("pending_")}
        require(checked == state.count and sum(counts["sets"]) == cut["acknowledged_sets"]
                and sum(resolved.values()) == len(cut["pending"])
                and all(sum(counts[k][i] for k in resolved) == row["pending_sets"]
                        for i, row in enumerate(cut["by_owner"])), "invalid interrupted recovery counts")
        require(pending_outcomes.keys() == cut["pending"].keys(), "missing interrupted outcomes")
        result = dict(result, **resolved, pending_outcomes=[
            dict(offset=i, outcome=pending_outcomes[i]) for i in sorted(pending_outcomes)])
    else:
        validate(counts, versions.coverage(plan["ttl_ms"]))
        if "owner_window" in result:
            require(counts["sets"] == [r["sets"] for r in result["owner_window"]["owners"]],
                    "owner window counts disagree with recovered SET schedule")
    check_population(client, checked-expired, checked, expiry_wait_ms)
    info = client.info()
    counts["observed_keys"] = match_counts(counts["persistent"], info)
    result = dict(result, checked=checked, expired=expired, persistent=checked - expired,
                  owner_counts=counts, recovery_scan_ns=time.monotonic_ns() - start)
    if recovery_id:
        result["recovery_id"] = read_only_id(info, recovery_id)
    if prefix is not None and not cut:
        acked = counts["sets_in_window"]
        expected = sum(result.get("sets_in_window_per_socket", prefix))
        require(sum(acked) == expected and all(a <= b for a, b in zip(acked, counts["sets"])),
                "inconsistent in-window SET totals")
        if owner_lanes:
            by_owner = [0] * owners
            for i, n in enumerate(result["sets_in_window_per_socket"]):
                by_owner[(i // 20) % owners] += n
            require(by_owner == acked, "wrong per-owner SET cutoff")
        if info.get("ring") == 1:
            pages = info.get("pages_per_shard")
            needed = sets_per_span(pages)
            result["turnover"] = dict(pages_per_owner=pages, sets_required_per_owner=needed,
                                      in_window=min(acked) >= needed, after_drain=min(counts["sets"]) >= needed)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["run", "verify", "verify-cut"])
    parser.add_argument("--require-read-only", action="store_true", help="verify one read-only server start")
    scan_journal.arguments(parser)
    parser.add_argument("witness", type=Path)
    parser.add_argument("log", type=Path)
    parser.add_argument("host")
    parser.add_argument("port", type=int)
    parser.add_argument("certs", type=Path)
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--native-verifier", help="path to the OpenSSL live_verify binary for verify or verify-cut")
    parser.add_argument("--paired-pttl", action="store_true",
                        help="use TOWER.MGETPTTL for run preflight or with --native-verifier")
    parser.add_argument("--latency", help="path to the OpenSSL-enabled latency client")
    parser.add_argument("--sockets", type=int, choices=SOCKET_COUNTS, metavar="N",
                        help="run only, split by key over 20 to 500 connections in multiples of 20")
    parser.add_argument("--owner-lanes", action="store_true",
                        help="partition split connections by storage owner, preserving key order")
    parser.add_argument("--owner-window", type=int, metavar="N",
                        help="limit unverified requests per storage owner to N (1 to 256)")
    parser.add_argument("--owner-sockets", choices=("single", "mixed", "local", "next"),
                        help="use rotating socket acceptance and verify cross-owner forwarding")
    parser.add_argument("--live-stages", action="store_true", help="pair server stages with full local timings or a bounded capture")
    parser.add_argument("--live-timing-fd", type=int, help="sealed Linux recording for local diagnostics")
    parser.add_argument("--pin-workers", action="store_true",
                        help="Linux run only, pin each poller and reserve the last allowed CPU for other client work")
    parser.add_argument("--due-sends", action="store_true",
                        help="advance up to two ready sends ahead of pending I/O per worker sweep")
    parser.add_argument("--prepare-values", action="store_true",
                        help="run only, generate up to 16 live payloads per socket on one additional worker")
    parser.add_argument("--poll-policy", choices=POLL_POLICIES,
                        help="Linux client only, measure spinning or bounded waits between sweeps")
    parser.add_argument("--rate", type=int)
    parser.add_argument("--seconds", type=int)
    parser.add_argument("--read-seconds", type=int,
                        help="run only, read continuously between equal mixed halves, included in --seconds")
    cpu = parser.add_mutually_exclusive_group()
    cpu.add_argument("--capture-cpu", action="store_true", help="bound worker CPU time during recorded polling gaps")
    cpu.add_argument("--capture-attempts", action="store_const", dest="capture_cpu", const=2,
                     help="record CPU bounds for each TLS transfer attempt as well as polling gaps")
    parser.add_argument("--capture-window", type=int, nargs=2, metavar=("FIRST", "LAST"),
                        help="run only, record inclusive scheduled seconds to LOG.capture during a read-interval trial")
    parser.add_argument("--ttl-ms", type=int, help="0 disables expiry")
    parser.add_argument("--engine-writes", action="store_true",
                        help="run only, compare INFO page and logical write deltas with full-value SETs")
    parser.add_argument("--require-turnover", action="store_true",
                        help="verify only, require a full span of SET data acknowledged per owner by the deadline")
    parser.add_argument("--expiry-wait-ms", type=int,
                        help="verification only, wait for the exact persistent count after scanning (default 5000)")
    args = parser.parse_args()
    scan_journal.configure(parser, args)
    mutate = args.action == "run"
    if args.require_read_only and mutate:
        parser.error("--require-read-only requires verify or verify-cut")
    if args.engine_writes and not mutate:
        parser.error("--engine-writes requires run")
    if args.paired_pttl and not mutate and args.native_verifier is None:
        parser.error("--paired-pttl requires --native-verifier")
    if mutate and args.native_verifier is not None:
        parser.error("--native-verifier requires verify or verify-cut")
    if any((v is not None) != mutate for v in (args.latency, args.rate, args.seconds, args.ttl_ms)):
        parser.error("--latency, --rate, --seconds and --ttl-ms are required only for run")
    if args.read_seconds is not None and (not mutate or not 0 < args.read_seconds < args.seconds
                                         or (args.seconds - args.read_seconds) % 2 or args.sockets
                                         or args.owner_sockets or args.live_timing_fd is not None):
        parser.error("--read-seconds needs equal mixed halves, 20 sockets and no live timing")
    if args.capture_cpu and not (mutate and args.capture_window):
        parser.error("--capture-cpu and --capture-attempts require run and --capture-window")
    if args.capture_window:
        first, last = args.capture_window
        if not args.read_seconds or not 1 <= first <= last <= args.seconds or not (
                0 < (last - first + 1) * args.rate <= live_capture.LIMIT):
            parser.error("--capture-window needs --read-seconds and 1 to 262144 commands within the run")
    if args.pin_workers and (not mutate or not hasattr(os, "sched_getaffinity")
                             or len(os.sched_getaffinity(0)) != args.workers + 1):
        parser.error("--pin-workers requires Linux run with one more allowed CPU than pollers")
    if args.due_sends and (not mutate or not args.prepare_values or args.workers != 2
                           or args.sockets not in (None, 20) or args.owner_sockets):
        parser.error("--due-sends requires run with --prepare-values, two workers and 20 ordinary sockets")
    if args.poll_policy and (not mutate or sys.platform != "linux" or not args.prepare_values
                             or args.workers != 2 or args.sockets not in (None, 20)
                             or args.owner_sockets or args.owner_window or args.due_sends or args.capture_window):
        parser.error("--poll-policy needs a Linux run with prepared values, two workers, 20 ordinary sockets "
                     "and no send priority or capture")
    if args.prepare_values and not mutate:
        parser.error("--prepare-values requires run")
    if args.require_turnover and args.action != "verify":
        parser.error("--require-turnover requires verify")
    if args.expiry_wait_ms is not None and (mutate or args.expiry_wait_ms < 0):
        parser.error("--expiry-wait-ms requires verify and a nonnegative delay")
    split_trace = args.sockets and args.sockets > 20 and args.live_stages
    if args.owner_lanes and (not args.owner_window or not args.sockets or args.sockets <= 20):
        parser.error("--owner-lanes needs split sockets and an owner window")
    if args.owner_window is not None and (not mutate or args.read_seconds
                                         or (args.live_timing_fd is not None and not split_trace)
                                         or args.owner_sockets or args.due_sends
                                         or not 1 <= args.owner_window <= min(args.sockets or 20, 256)):
        parser.error("--owner-window needs a mixed run, 1..min(sockets,256), no owner routing or send priority")
    if args.sockets and (not mutate or args.owner_sockets or (args.live_timing_fd is not None and not split_trace)):
        parser.error("--sockets requires run without --owner-sockets, timing needs split sockets and --live-stages")
    if args.owner_sockets and (not mutate or args.live_timing_fd is not None):
        parser.error("--owner-sockets requires a run without live timing")
    if args.live_stages and args.live_timing_fd is None and not args.capture_window:
        parser.error("--live-stages requires --live-timing-fd or --capture-window")
    if args.live_timing_fd is not None and (not mutate or args.live_timing_fd < 3 or args.host != "127.0.0.1"):
        parser.error("timing requires a local run and an inherited descriptor")
    if not 1 <= args.workers <= (20 if mutate else 64):
        parser.error("expected 1 to 20 run workers or 1 to 64 verification workers")
    # Keep an exclusive lock on the original journal throughout mutation.
    with progress.journal(args.witness, readonly=not mutate) as db, connect(args) as client:
        state = progress.read(db)
        require(state.done == state.count and state.count % 20 == 0,
                "need a completed journal with a multiple of 20 keys")
        preflight(client, state.first, state.count, args.workers)
        info = client.info()
        owners = info["shards"]
        require(type(owners) is int and 1 <= owners <= 64, "invalid owner count")
        if mutate:
            require((args.sockets or 20) <= state.count, "need at least one key per socket")
            if args.owner_lanes:
                require(owners >= 2 and args.sockets % (20 * owners) == 0,
                        "owner lanes need at least two owners and equal groups of 20 sockets per owner")
            before = live_writes.sample(info, owners) if args.engine_writes else None
            result = run(args, state, owners, before=before)
        else:
            if args.action == "verify-cut":
                with args.log.open("rb") as log:
                    receipt = live_cut.inspect(log, state, owners)
            else:
                receipt = inspect(args.log, state, owners)
            result = recover(client, state, receipt, args.workers,
                             EXPIRY_WAIT_MS if args.expiry_wait_ms is None else args.expiry_wait_ms,
                             native=args if args.native_verifier is not None else None,
                             recovery_id=read_only_id(info) if args.require_read_only else None)
    print(json.dumps(result, sort_keys=True))
    if args.require_turnover:
        require("turnover" in result, "need a circular log and a live completion ledger for turnover")
        require(result["turnover"]["in_window"], "incomplete turnover at the scheduled deadline")


if __name__ == "__main__":
    try:
        main()
    except (OSError, KeyError, ValueError, sqlite3.Error, redis.RedisError, subprocess.CalledProcessError) as e:
        sys.exit(f"live churn stopped: {e}")
