# SPDX-License-Identifier: BUSL-1.1
"""One checkpointed population, timed updates and a full scan after losing both processes."""
import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import uuid

import redis

from allocator_trial import OPTIONS
from cleaning_seed import checksum
from durable_report import check
from insert_report import churn_traffic
from resume_capacity import (HOST, LOADER, OWNERS, certificates, env, four_controllers, kill,
                             mset_counters, serve, stop_after_failure, target)
from route_capacity import LIMIT, parse, plan
from reclaim_reads_report import (PROBE_ORDERS, PROBE_MODES, DRAIN_MS, DRAIN_ORDERS, IDLE_MODES, LAYOUT_ORDERS, ORDERS,
                                  PACED_MODES, ROOM_MODES, ROOM_ORDERS, ROOM_PCT,
                                  SOCKET_POLICIES, WIDTH_ORDERS, YIELD_ORDERS, control_trigger)
import set_commands
import set_layout_trial
from live_schedule import POLL_POLICIES, SOCKET_COUNTS
import capacity_journal
import uncertain_set
import settle_cleaning
import client_placement
import read_interval
import live_stalls
import live_stages
import recovery_audit


def owner_progress(info):
    fields = ("async_commits", "inflight", "joined_sets", "group_extents", "group_commands",
              "reclaim_set_probes", "reclaim_sets",
              "ring_async_commits", "ring_data_pages", "ring_retired_pages",
              "ring_relocated_pages", "ring_wraps", "ring_scaled_slices", "ring_early_slices", "pages_written")
    return [{k: info[f"reactor_{i}_{k}"] for k in fields if f"reactor_{i}_{k}" in info}
            for i in range(OWNERS)]


def resumption_snapshot(info, policy):
    check(policy in ("independent", "maintenance") and info["independent_gets"] and
          info["maintenance_gets"] == (policy == "maintenance"), "unexpected read resumption policy")
    fields = ("async_commits", "expiry_commits", "ring_independent_gets",
              "ring_independent_checks", "ring_maintenance_gets", "ring_maintenance_checks")
    owners = [{key: (0 if policy == "independent" and "maintenance" in key else info[f"reactor_{i}_{key}"])
               for key in fields} for i in range(OWNERS)]
    return dict(policy=policy, depth=info["read_depth"], owners=owners)


def pacing_snapshot(info):
    check(info["pace_reclaim"] == 1 and info["reclaim_idle_ms"] == 100
          and info["reclaim_feedback"] in (0, 1), "wrong page pacing settings")
    feedback = bool(info["reclaim_feedback"])
    names = ["growth", "timer", "pressure"] + (["extended", "shortened"] if feedback else [])
    return dict(feedback=feedback, owners=[{k: info[f"reactor_{i}_ring_reclaim_{k}"] for k in names}
                                           for i in range(OWNERS)])


def nvme_snapshot(info):
    return [{k[len(prefix):]: v for k, v in info.items() if k.startswith(prefix) and type(v) is int}
            for prefix in (f"reactor_{i}_nvme_" for i in range(OWNERS))]


def failure_snapshot(client, folder, phase, seconds):
    # The control connection is independent of every loader and timed lane.
    # Record that the driver failed even if INFO cannot complete afterwards.
    row = dict(phase=phase, elapsed_seconds=seconds)
    with (folder/"failure.jsonl").open("x") as log:
        print(json.dumps(row), file=log, flush=True)
        started = time.monotonic_ns()
        try:
            info = client.info()
            fields = ["keys", "pages_written", "commit_generations", "storage_refusals",
                      "rejected_commands", "reactor_inbox_depth", "compact_index", "dense_index",
                      "index_bytes_per_shard", "index_tag_bits"]
            fields.extend(f"reactor_{i}_{key}" for i in range(OWNERS)
                          for key in ("keys", "inflight", "publishing", "async_commits",
                                      "ring_async_commits", "storage_refusals"))
            sample = {k: info[k] for k in fields if type(info.get(k)) is int}
            sample["owners"] = owner_progress(info)
            if info.get("nvme_stats"):
                sample["nvme"] = nvme_snapshot(info)
        except (redis.RedisError, OSError) as exc:
            sample = dict(info_error=type(exc).__name__)
        sample["info_ns"] = time.monotonic_ns() - started
        print(json.dumps(sample, sort_keys=True), file=log)


def run(root, output, count, seconds, rate, reopen_pct, comparison, settle=False, trace=False, stages=False,
        post_cleanup=None, publications=False, join=False, sockets=None, read_seconds=0, capture_window=None,
        capture_even_pairs=False, capture_stages=False, peer=None, capture_target=False, capture_cpu=False,
        owner_window=None, trace_sockets=False, roomy_log=False, coalesce_sets=False, sweep=None,
        audit_recovery=False, compare_verifiers=False, paired_verifier=False, coalesce_mset=False,
        restore_sets=False, flush_order=None, compact_order=None, nvme_stats=False, cleanup_order=None,
        poll_order=None, headroom_order=None):
    orders = [s for s in (compact_order, flush_order, cleanup_order, poll_order, headroom_order) if s]
    order = orders[0] if orders else None
    pin_prepared = bool(poll_order or headroom_order)
    if order:
        choices = "SRIB" if poll_order else "SJ" if cleanup_order else "SCDW" if compact_order else "IiAaPp"
        if headroom_order:
            choices = "SHFT"
            check(settle and post_cleanup == "full", "headroom comparison requires a full closing pass")
        check(not (comparison or sweep or peer or trace or stages or sockets or
                   trace_sockets or compare_verifiers or read_seconds) and (not settle or cleanup_order or headroom_order)
              and (not post_cleanup or headroom_order) and len(orders) == 1
              and reopen_pct == 95 and all(a in choices for a in order),
              "invalid target, index or client comparison")
        # Restore the same baseline loaded with the 75% policy.
        comparison = "A" * len(order)
    check(not coalesce_mset or order or not (comparison or sweep), "MSET load requires a plain server")
    check(not paired_verifier or sweep, "paired preflight and recovery require a fixed-work sweep")
    verifier = ["--native-verifier", "./live_verify", "--paired-pttl"] if paired_verifier else []
    check(not compare_verifiers or not (comparison or sweep or peer or post_cleanup),
          "verifier comparison needs a single local trial")
    check(not restore_sets or not (comparison or sweep or peer or post_cleanup or compare_verifiers),
          "backup and restore require a single local trial")
    audit_recovery = bool(audit_recovery or restore_sets or order)
    check(not audit_recovery or ((sweep or restore_sets or order) and reopen_pct == 95),
          "offline audit requires a sweep or restored sets and 95% reopen")
    if sweep is not None:
        check(sweep and not any((comparison, trace, stages, post_cleanup, publications, join,
                                read_seconds, capture_window, peer, roomy_log, coalesce_sets, trace_sockets))
              and sockets and sockets > 20 and owner_window
              and all((case.feedback is not None) == settle for case in sweep)
              and (not settle or all(not c.no_clean and c.recording == "plain" for c in sweep))
              and all(case.seconds * case.rate == seconds * rate for case in sweep),
              "expected fixed-work split-socket trials")
    first = LIMIT - count
    routes = root/"routes.json"
    routes.write_bytes(subprocess.check_output(["./route_counts", str(first), str(count), "4"]))
    layout = plan(parse(routes.read_bytes())["bins"], OWNERS)
    images = {root/f"disk{i}": uuid.uuid4() for i in range(OWNERS)}
    pages = layout["pages"] + 256
    if roomy_log:
        from reclaim_reads_report import cleaning_plan
        pages = 49154
        bounds = cleaning_plan(dict(first=first, count=count, commands=rate*seconds, ttl_ms=100),
                               dict(observed_keys=layout["counts"], pages_per_shard=pages, ring_start_pct=75), rate)
        check(all(owner["max_pages"] < bounds["trigger_pages"] for owner in bounds["owners"]),
              "larger log could reach cleaning trigger")
    layouts = comparison in LAYOUT_ORDERS
    triggers = dict.fromkeys("ABPDIMULORorNWYQS", 75)
    vary_client = comparison in client_placement.ORDERS
    if pin_prepared:
        poll_topology = client_placement.topology()
        poll_cpus = client_placement.masks(poll_topology, prepare=True)["G"]
    if vary_client:
        topology = client_placement.topology()
        masks = client_placement.masks(topology, prepare=comparison in client_placement.PINNED)
    if comparison in ROOM_ORDERS or comparison in read_interval.DUTY_ORDERS or vary_client:
        triggers.update(dict.fromkeys(ROOM_MODES, ROOM_PCT))
    if ((comparison and "C" in comparison) or (sweep and any(c.no_clean or c.trigger for c in sweep))
            or (audit_recovery and not settle and sweep)):
        # Fail before allocating the images if this schedule cannot
        # separate foreground work from automatic reclamation.
        triggers["C"] = control_trigger(
            dict(count=count, first=first, commands=seconds * rate, ttl_ms=100),
            dict(observed_keys=layout["counts"], pages_per_shard=pages, ring_start_pct=75), rate)
    for image in images:
        with image.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, pages * 4096)
    if peer is None:
        certificates(root)
    endpoint = (HOST, root) if peer is None else (peer.host, peer.certs)
    opts = dict(startup=300, limit=layout["peak"], nvme_set=four_controllers(root), mtls=endpoint)
    flags = list(OPTIONS)
    if nvme_stats:
        flags.append("--nvme-stats")
    flags[flags.index("--ring-start-pct")+1] = "75"
    flags += ["--scale-reclaim", "--pack-reclaim"]
    if coalesce_sets:
        flags.append("--coalesce-sets")
    if coalesce_mset:
        flags.append("--coalesce-mset")
    witness = root/"fixture.db"
    host = [endpoint[0], "6502", endpoint[1]]
    tool = LOADER.with_name("live_churn.py")

    def invoke(client, folder, *args, timing_fd=None):
        fds = () if timing_fd is None else (timing_fd,)
        if fds:
            args += ("--live-timing-fd", str(timing_fd))
            if stages or join or trace_sockets:
                args += ("--live-stages",)
        started = time.monotonic()
        cpus = masks["G" if mode == "T" else mode] if vary_client and args[1] == "run" else client_placement.ORIGINAL
        if pin_prepared and args[1] == "run":
            cpus = poll_cpus
        try:
            return json.loads(subprocess.check_output(
                ["taskset", "-c", ",".join(map(str, cpus)), sys.executable, "-B", *args], env=env, timeout=1800, pass_fds=fds,
                stderr=subprocess.PIPE if args[1] == "run" else None))
        except (subprocess.SubprocessError, ValueError) as error:
            if getattr(error, "stderr", None):
                sys.stderr.buffer.write(error.stderr)
                sys.stderr.flush()
            try:
                failure_snapshot(client, folder, args[1], time.monotonic() - started)
            except OSError as exc:
                print("cannot save failure snapshot", type(exc).__name__, file=sys.stderr)
            raise

    @contextmanager
    def trial_target(media, epoch, folder, target_fd=None, owner_lanes=False, **read_options):
        try:
            if layouts or coalesce_mset:
                read_options["pollers"] = 1
            with target(root, media, epoch, watch_fd=target_fd, **read_options) as counters:
                yield counters
        except subprocess.CalledProcessError as error:
            # The first target has exited. Use the same images and IDs
            # while the scratch directory and original witness still exist.
            if b"interrupted stream sealed for verify-cut" in (error.stderr or b""):
                try:
                    import offline_live
                    with target(root, media, epoch + 1) as counters:
                        # Older timing-only images build just towerd and the load tools.
                        # Preserve their network diagnostic. Never skip a failed inspection.
                        stopped = None
                        if Path("towerctl").is_file():
                            stopped = recovery_audit.cut_start(folder, witness, counters, "set",
                                                               opts["nvme_set"], OWNERS, opts["limit"])
                        else:
                            print("towerctl unavailable, network recovery only", file=sys.stderr)
                        with serve(OWNERS, "--ring", "--ring-start-pct", str(reopen_pct), **opts) as (proc, client):
                            report = invoke(client, folder, tool, "verify-cut", witness, folder/"stream.txt",
                                            *host, "--workers", "4", *verifier)
                            if stopped is not None:
                                offline_live.compare_cut(stopped, report)
                            check(report["checked"] == count and not report["complete"],
                                  "incomplete interruption scan")
                            if owner_lanes and paired_verifier:
                                reference = invoke(client, folder, tool, "verify-cut", witness,
                                                   folder/"stream.txt", *host, "--workers", "4")
                                check(reference == dict(report, recovery_scan_ns=reference["recovery_scan_ns"]),
                                      "different Python and paired interruption recovery")
                                (folder/"reference.json").write_text(json.dumps(reference, sort_keys=True)+"\n")
                            kill(proc)
                            recovery = counters()
                    with (folder/"interrupted.json").open("x") as out:
                        json.dump(dict(recovered=report, recovery=recovery), out, sort_keys=True)
                        out.write("\n")
                except Exception as diagnostic:
                    print("interrupted recovery failed", type(diagnostic).__name__, file=sys.stderr)
            elif not read_seconds and uncertain_set.TIMEOUT.search(error.stderr or b""):
                receipt = folder/"unconfirmed.json"
                try:
                    with capacity_journal.journal(witness, readonly=True) as db:
                        state = capacity_journal.read(db)
                    request = uncertain_set.identify(error.stderr, state, OWNERS, seconds * rate,
                                                     sockets or 20, owner_lanes=owner_lanes)
                    receipt.write_text(json.dumps(request, sort_keys=True) + "\n")
                    with target(root, media, epoch + 1):
                        with serve(OWNERS, "--ring", "--ring-start-pct", "95", **opts) as (proc, client):
                            time.sleep(.110)
                            request["after_restart"] = uncertain_set.observe(client, state, request, 100)
                            kill(proc)
                    receipt.write_text(json.dumps(request, sort_keys=True) + "\n")
                except Exception as diagnostic:
                    print("unconfirmed SET check failed", type(diagnostic).__name__, file=sys.stderr)
            # Even an exact match cannot supply the lost acknowledgment.
            raise

    def headroom(info):
        if not info["reclaim_headroom"]:
            return None
        return [{k: info[f"reactor_{i}_ring_{k}"] for k in ("indexed_pages", "trigger_pages")}
                for i in range(OWNERS)]

    def issue(proc, client, folder, counters=None, timing_fd=None, socket_policy=None, owner_lanes=False):
        initial_info = client.info() if settle else None
        start = settle_cleaning.sample(initial_info) if settle else None

        def workload():
            return invoke(client, folder, tool, "run", witness, folder/"stream.txt", *host,
                          "--rate", str(rate), "--seconds", str(seconds), "--ttl-ms", "100",
                          *(["--paired-pttl"] if paired_verifier else []),
                          *(["--read-seconds", str(read_seconds)] if read_seconds else []),
                          *(["--capture-window", *map(str, capture_window)] if record else []),
                          *(["--capture-attempts" if capture_cpu == 2 else "--capture-cpu"]
                            if record and capture_cpu else []),
                          *(["--live-stages"] if paired else []),
                          "--latency", "./latency", *(["--sockets", str(sockets)] if sockets else []),
                          *(["--owner-window", str(owner_window)] if owner_window else []),
                          *(["--owner-lanes"] if owner_lanes else []),
                          *(["--pin-workers"] if pin_prepared or comparison in client_placement.PINNED else []),
                          *(["--prepare-values"] if pin_prepared or
                            (comparison in client_placement.PINNED and mode in ("G", "T")) else []),
                          *(["--poll-policy", poll_name] if poll_order else []),
                          *(["--due-sends"] if comparison in client_placement.PRIORITY and mode == "T" else []),
                          *(["--owner-sockets", socket_policy] if socket_policy else []), timing_fd=timing_fd)

        extra = {}
        try:
            if peer is not None:
                with capacity_journal.journal(witness) as db:
                    state = capacity_journal.read(db)
                    try:
                        result, extra["read_interval"] = peer.issue(folder, state, counters, paired)
                    except subprocess.CalledProcessError:
                        failure_snapshot(client, folder, "run", time.monotonic() - peer.started)
                        raise
                extra["kernels"] = peer.kernels
            elif read_seconds:
                result, extra["read_interval"] = read_interval.observe(
                    workload, client, folder/"stream.txt", seconds, read_seconds, counters,
                    duty=comparison in read_interval.DUTY_ORDERS)
            elif comparison in ROOM_ORDERS:
                from cleanup_room import observe
                result, extra["midpoint"] = observe(workload, client, folder/"stream.txt", seconds)
            else:
                result = workload()
        except subprocess.CalledProcessError as error:
            stop_after_failure(proc, error)
            raise
        exited = time.monotonic_ns()
        info = client.info()
        if settle and sweep:
            extra["pacing"] = pacing_snapshot(info)
        if settle:
            info, extra["settlement"] = settle_cleaning.settle(client, counters, result, start, info, exited)
            if sweep:
                extra["idle_pacing"] = pacing_snapshot(info)
            if sweep or cleanup_order or headroom_order:
                extra["cleaner"] = [dict(commits=o["ring_async_commits"]) for o in extra["settlement"]["verified"]]
            if headroom_order:
                extra["headroom"] = dict(initial=headroom(initial_info), settled=headroom(info))
                if info.get("trim_prefix"):
                    extra["trim"] = dict(bytes=info["prefix_bytes_per_shard"], owners=[
                        {key: info[f"reactor_{i}_ring_trim_{key}"] for key in ("pages", "commits", "extents")}
                        for i in range(OWNERS)])
            if cleanup_order or headroom_order:
                extra["trial_pct"] = info["ring_start_pct"]
        elif stages:
            # Preserve the same INFO used for the aggregate counters.
            # A second sample could let background work catch up before the kill.
            extra["at_stop"] = settle_cleaning.sample(info)
        check(info["storage_refusals"] == 0 and info["cache_mib"] == 0, "refusal or cached values")
        kill(proc)
        return result, info, extra

    def recover(folder, media, result, info, written, epoch=1, **extra):
        print("reopening", folder.name, flush=True)
        common = ["--ring", "--ring-start-pct", str(reopen_pct)]
        if compare_verifiers:
            common.extend(["--cache-mib", "0"])
        if post_cleanup:
            common.extend(["--cache-mib", "0", "--async-reclaim", "--work-budgets",
                           "--pack-reclaim", "--coalesce-reclaim"])
        maintenance = ["--allow-shard-checkpoints"] if post_cleanup else []
        recording = "commands" in extra
        with target(root, media, epoch) as counters, set_layout_trial.recording(recording) as watch:
            if audit_recovery:
                audit = recovery_audit.live_start(folder, witness, opts, counters, result)
                common.extend(["--expiry-budget", "1"])
            start = time.monotonic_ns()
            with serve(OWNERS, *common, *maintenance, watch_fd=watch, **opts) as (proc, client):
                reopen = time.monotonic_ns() - start
                if restore_sets:
                    extra["geometry"] = set_layout_trial.geometry(client.info())
                if layouts:
                    check(set_layout_trial.geometry(client.info()) == extra["layout"]["geometry"],
                          "changed layout on restart")
                recovered = invoke(client, folder, tool, "verify", witness, folder/"stream.txt",
                                   *host, "--workers", "4", *verifier)
                check(recovered["checked"] == count and recovered["digest"] == result["digest"]
                      and recovered["commands"] == seconds * rate, "incomplete recovery")
                check(recovered["owner_counts"]["keys"] == loaded["routing"]["observed_keys"],
                      "recovery routing disagrees with the initial load")
                if audit_recovery:
                    audit["state"] = recovery_audit.snapshot(client.info())
                first = counters()
                recovery_writes = first["bytes_written"]
                if compare_verifiers:
                    # The ordinary cold scan has already run. Alternate order
                    # on an idle, recovered database, excluding target RPCs.
                    check(client.info()["cache_mib"] == 0, "unexpected recovery cache")
                    extra["scans"] = []
                    for engine in ("python", "native", "paired", "paired", "native", "python"):
                        print("checking recovery", engine, flush=True)
                        opts_scan = ["--native-verifier", "./live_verify"] if engine != "python" else []
                        if engine == "paired":
                            opts_scan.append("--paired-pttl")
                        start_ns = time.monotonic_ns()
                        report = invoke(client, folder, tool, "verify", witness, folder/"stream.txt",
                                        *host, "--workers", "4", *opts_scan)
                        elapsed_ns = time.monotonic_ns() - start_ns
                        check(report == dict(recovered, recovery_scan_ns=report["recovery_scan_ns"]),
                              "different recovery decisions")
                        after = counters()
                        check(after["bytes_written"] == recovery_writes, "writes during verifier comparison")
                        reads = [b-a for a, b in zip(first["bytes_read"], after["bytes_read"])]
                        check(all(b >= 8192*n for b, n in zip(reads, recovered["owner_counts"]["persistent"])),
                              "missing payload reads during verifier comparison")
                        extra["scans"].append(dict(engine=engine, elapsed_ns=elapsed_ns,
                                                  scan_ns=report["recovery_scan_ns"], read_bytes=reads))
                        first = after
                if post_cleanup and not audit_recovery:
                    print("checkpoint", folder.name, post_cleanup, flush=True)
                    lap = settle_cleaning.explicit_pass(client, first, post_cleanup)
                kill(proc)
            if audit_recovery:
                audit["end"] = recovery_audit.inspect(opts, counters)
                recovery_audit.record(folder, audit, recovery_writes, counters()["bytes_written"], recovered,
                                      controller_bytes=written, pages_per_owner=pages,
                                      joining=bool(info.get("join_reclaim_set")), owners=owner_progress(info),
                                      before=recovery_audit.snapshot(info))
                extra["audit"] = audit
                if post_cleanup:
                    # Keep the first offline/online audit free of explicit
                    # checkpoint writes. Start a new service after fencing.
                    print("checkpoint", folder.name, post_cleanup, flush=True)
                    with serve(OWNERS, *common, *maintenance, **opts) as (proc, client):
                        lap = settle_cleaning.explicit_pass(client, counters(), post_cleanup)
                        kill(proc)
            if post_cleanup:
                lap["final"] = counters()
                if recording:
                    lap["commands"] = set_commands.capture(watch, interrupted=post_cleanup == "cut")
        if post_cleanup:
            # Drop both processes a second time and check the same version
            # journal, including every absent key, without the maintenance flag.
            with target(root, media, f"post-{epoch}") as counters:
                start = time.monotonic_ns()
                with serve(OWNERS, *common, **opts) as (proc, client):
                    lap["reopen_ns"] = time.monotonic_ns()-start
                    reopened = client.info()
                    check(not reopened["allow_shard_checkpoints"], "unexpected maintenance access")
                    if layouts:
                        check(set_layout_trial.geometry(reopened) == extra["layout"]["geometry"],
                              "changed layout after checkpoint")
                    lap["reopened"] = settle_cleaning.sample(reopened)
                    lap["recovered"] = invoke(client, folder, tool, "verify", witness,
                                              folder/"stream.txt", *host, "--workers", "4")
                    check(all(lap["recovered"][k] == v for k, v in recovered.items()
                              if k != "recovery_scan_ns"), "post-checkpoint recovery mismatch")
                    kill(proc)
                lap["recovery"] = counters()
                check(not any(lap["recovery"]["bytes_written"]), "unexpected recovery writes")
            extra["pass"] = lap
        if not comparison:
            if not sweep:
                extra["traffic"] = churn_traffic(loaded, recovered, load_bytes, written)
                if coalesce_mset:
                    check(all(load_counters[k] == [info[f"reactor_{i}_{k}"] for i in range(OWNERS)]
                              for k in ("mset_extents", "mset_commands", "mset_commits")),
                          "unexpected multi-key publication during timed SETs")
                    extra["mset_load"] = load_counters
            if sockets and sockets > 20:
                extra["owners"] = owner_progress(info)
                check(info["coalesce_sets"] == coalesce_sets and info["group_sets"] == 8,
                      "different SET group settings")
                extra["coalesce_sets"] = coalesce_sets
            if roomy_log:
                check(info["checkpoints"] == 0 and not any(o["ring_async_commits"] for o in extra["owners"]),
                      "unexpected cleaning in larger log")
                extra["cleaning_bound"] = bounds
        if nvme_stats:
            check(info.get("nvme_stats") == 1, "missing initiator counters")
            extra["nvme"] = nvme_snapshot(info)
        row = dict(load=loaded, recovered=recovered, reopen_ns=reopen, controller_bytes=written,
                   recovery_bytes=recovery_writes, pages_per_owner=pages, reopen_pct=reopen_pct,
                   before={k: info[k] for k in ("commit_generations", "keys", "checkpoints", "pages_written",
                                                 "pages_read", "storage_refusals", "cache_mib")}, **extra)
        (folder/"verified.json").write_text(json.dumps(row, sort_keys=True) + "\n")
        print(json.dumps(row, sort_keys=True), flush=True)
        return recovered["digest"]

    record = paired = False
    # Save diagnostic files only after the independent cold check. A full
    # output volume must not prevent the attempt to reopen the images.
    with live_stages.socket_recording(output, rate * seconds, trace_sockets) as (req, clock):
        with trial_target(images, 0, output) as counters:
            with serve(OWNERS, "--initialize", *flags, request_fd=req, **opts) as (proc, client):
                loaded = invoke(client, output, LOADER, "load", witness, *host, "--first", str(first),
                                "--count", str(count),
                                "--checkpoint-keys", "4096", "--msetnx", "--routes", routes,
                                "--progress", "--socket-timeout", "60")
                check(loaded["written"] == count and loaded["routing"]["observed_keys"] == layout["counts"]
                      and client.info()["checkpoints"] == 0, "load crossed cleaning trigger")
                print("loaded", count, layout["counts"], flush=True)
                if comparison or sweep:
                    kill(proc)
                else:
                    before_run = counters()
                    load_bytes = before_run["bytes_written"]
                    if coalesce_mset:
                        load_counters = dict(controller_writes=before_run["num_write_ops"])
                        mset_counters(load_counters, client)
                        check(load_counters["combine"], "missing MSET combining")
                    result, info, _ = issue(proc, client, output, timing_fd=clock)
            written = counters()["bytes_written"]
        if not (comparison or sweep):
            if restore_sets:
                # Export before any online open can turn expiry into a tombstone.
                original = opts["nvme_set"]
                backups = set_layout_trial.Replacements(root, images, opts, pages)
                for mode in ("O", "R"):
                    folder = output/mode
                    folder.mkdir()
                    shutil.copyfile(output/"stream.txt", folder/"stream.txt")
                    with tempfile.TemporaryDirectory(dir=root) as tmp:
                        copies, layout = backups.install(Path(tmp), mode, mode)
                        recover(folder, copies, result, info, written, epoch=mode, replacement=layout)
                opts["nvme_set"] = original
            recover(output, images, result, info, written)
            return

    # Restart both arms from the same sealed files and namespace identities.
    # Never point the timed server at the originals. Keep one scratch copy.
    replacements = set_layout_trial.Replacements(root, images, opts, pages) if layouts else None
    baseline = replacements.hashes if layouts else [checksum(path) for path in images]
    digests = set()
    interrupted = []
    for trial, arm in enumerate(sweep or comparison, 1):
        mode = None if sweep else arm
        folder = output/(arm.name if sweep else f"{trial}-{order[trial-1] if order else mode}")
        folder.mkdir()
        print("restoring", folder.name, count, flush=True)
        with tempfile.TemporaryDirectory(dir=root) as tmp:
            if layouts:
                copies, placement = replacements.install(Path(tmp), trial, "R" if mode.upper() == "R" else "O")
            else:
                copies = {}
                for src, ident in images.items():
                    dest = Path(tmp)/src.name
                    with src.open("rb") as source, dest.open("xb") as out:
                        shutil.copyfileobj(source, out, 4 << 20)
                        out.flush()
                        os.fsync(out.fileno())
                    copies[dest] = ident
                check([checksum(path) for path in copies] == baseline, "image copy mismatch")
            if compact_order or cleanup_order or poll_order or headroom_order:
                if poll_order:
                    poll_name = POLL_POLICIES["SRIB".index(order[trial-1])]
                compact = order[trial-1] == "C"
                dense = order[trial-1] == "D"
                word = order[trial-1] == "W"
                joining = order[trial-1] == "J"
                extra = ["--compact-index"] if compact else ["--dense-index"] if dense else []
                if word:
                    extra.append("--word-index")
                if joining:
                    extra.append("--join-reclaim-set")
                selected = flags.copy()
                pct = 85 if headroom_order and order[trial-1] == "F" else 75
                selected[selected.index("--ring-start-pct")+1] = str(pct)
                adaptive = bool(headroom_order and order[trial-1] in "HT")
                trim = bool(headroom_order and order[trial-1] == "T")
                if trim:
                    extra.append("--trim-prefix")
                if adaptive:
                    extra.append("--reclaim-headroom")
                try:
                    with trial_target(copies, 2 * trial, folder, pollers=1) as counters:
                        with serve(OWNERS, *selected, *extra, **opts) as (proc, client):
                            initial = counters()
                            result, info, measured = issue(proc, client, folder, counters)
                            if poll_order:
                                check(result["poll_policy"]["mode"] == poll_name, "wrong poll policy")
                            if pin_prepared:
                                measured.update(poll_cpus=poll_cpus, poll_topology=poll_topology)
                        final = counters()
                except subprocess.CalledProcessError as error:
                    if not (folder/"interrupted.json").is_file():
                        raise
                    (folder/"failure.txt").write_bytes(error.stderr)
                    (folder/"source.json").write_text(json.dumps(dict(
                        hashes=baseline, load=loaded, compact=compact, dense=dense, word=word, joining=joining))+"\n")
                    interrupted.append(folder.name)
                    continue
                check(info["ring_start_pct"] == pct and info.get("reclaim_headroom", 0) == adaptive and
                      info.get("trim_prefix", 0) == trim and
                      info["coalesce_mset"] == coalesce_mset and
                      info.get("join_reclaim_set", 0) == joining and
                      info["compact_index"] == compact and info.get("dense_index", 0) == dense
                      and info.get("word_index", 0) == word,
                      "changed server options")
                try:
                    digest = recover(folder, copies, result, info, final["bytes_written"],
                                     epoch=2*trial+1, initial=initial, final=final, hashes=baseline,
                                     owners=owner_progress(info), compact=compact, dense=dense, word=word, joining=joining,
                                     index_bytes=info["index_bytes_per_shard"], **measured)
                except ValueError:
                    if not cleanup_order or not (folder/"audit-failure.json").is_file():
                        raise
                    interrupted.append(folder.name)
                    continue
                digests.add(digest)
                check(len(digests) == 1, "changed workload in publication or index comparison")
                continue
            if flush_order:
                from flush_trial import recording
                choice = flush_order[trial-1]
                fua = choice.upper() == "P"
                extra = ["--test-descriptor-fua"] if fua else []
                with recording(folder, choice, seconds*rate) as (flush, clock):
                    try:
                        with trial_target(copies, 2 * trial, folder, pollers=1, flush=flush) as counters:
                            with serve(OWNERS, *flags, *extra, **opts) as (proc, client):
                                initial = counters()
                                result, info, _ = issue(proc, client, folder, timing_fd=clock)
                            final = counters()
                    except subprocess.CalledProcessError as error:
                        # Only proceed with a fresh clone after a verified interruption.
                        # Still fail the overall comparison once the other arms finish.
                        if not (folder/"interrupted.json").is_file():
                            raise
                        (folder/"failure.txt").write_bytes(error.stderr)
                        (folder/"source.json").write_text(json.dumps(dict(
                            hashes=baseline, load=loaded, target_mode=flush[0], timed=clock is not None))+"\n")
                        interrupted.append(folder.name)
                        continue
                    check(info["ring_start_pct"] == 75 and info["coalesce_mset"] == coalesce_mset and
                          info.get("descriptor_fua", 0) == fua,
                          "changed server options")
                    digests.add(recover(folder, copies, result, info, final["bytes_written"],
                                        epoch=2*trial+1, initial=initial, final=final, hashes=baseline,
                                        owners=owner_progress(info), target_mode=flush[0], timed=clock is not None,
                                        descriptor_fua=fua))
                    check(len(digests) == 1, "changed workload in flush comparison")
                continue
            if sweep:
                from set_read_trial import capture, POLLERS
                rate, seconds, coalesce_sets = arm.rate, arm.seconds, arm.combine
                trace_sockets = arm.recording != "plain" and arm.recording not in POLLERS
                options = flags + (["--coalesce-sets"] if coalesce_sets else [])
                if arm.followers:
                    from follower_trial import follower_flags, follower_snapshot
                    options.extend(follower_flags(arm.followers))
                    if arm.follower_depth != 8:
                        options.extend(["--read-depth", str(arm.follower_depth)])
                if arm.resume:
                    check(arm.resume in ("independent", "maintenance") and arm.trigger, "invalid read policy trial")
                    options[options.index("--resume-gets")+1] = arm.resume
                if settle:
                    options.extend(["--pace-reclaim", "--reclaim-idle-ms", "100"])
                    if arm.feedback:
                        options.append("--reclaim-feedback")
                pct = triggers["C"] if arm.no_clean else 75
                if arm.trigger is not None:
                    from trigger_trial import thresholds
                    choice = thresholds(arm, triggers["C"])
                    pct = max(choice)
                    if min(choice) < pct:
                        options += ["--trial-clean-owner", str(choice.index(75)+1)]
                options[options.index("--ring-start-pct")+1] = str(pct)
                with capture(folder, arm) as (server, storage, clock):
                    if arm.followers:
                        storage["pollers"] = 1
                    if arm.trigger is not None:
                        server["trigger_trial"] = True
                        storage["pollers"] = 1
                    with trial_target(copies, 2 * trial, folder, owner_lanes=arm.owner_lanes, **storage) as counters:
                        with serve(OWNERS, *options, **server, **opts) as (proc, client):
                            opened = counters()
                            check(not any(opened["bytes_written"]), "unexpected writes on open")
                            result, info, measured = issue(proc, client, folder, counters=counters,
                                                           timing_fd=clock, owner_lanes=arm.owner_lanes)
                            if settle:
                                check(measured["pacing"]["feedback"] == arm.feedback, "wrong cleaner feedback mode")
                        final = counters()
                    placement = dict(opening=opened, closed=final) if "pollers" in storage else {}
                    if arm.followers:
                        measured["followers"] = follower_snapshot(info, arm.followers, arm.follower_depth)
                    if arm.resume:
                        measured["resume"] = resumption_snapshot(info, arm.resume)
                    if arm.trigger is not None:
                        measured["thresholds"] = [info[f"reactor_{i}_trial_pct"] for i in range(OWNERS)]
                        measured["owner_cpus"] = [info[f"reactor_{i}_cpu"] for i in range(OWNERS)]
                        measured["client_cpus"] = client_placement.ORIGINAL
                        check(measured["thresholds"] == choice and measured["owner_cpus"] == client_placement.OWNERS,
                              "unexpected thresholds or owner CPUs")
                    check(info["ring_start_pct"] == pct, "unexpected cleaning trigger")
                    if arm.no_clean:
                        check(info["checkpoints"] == 0 and not any(o["ring_async_commits"] for o in owner_progress(info)),
                              "unexpected control cleaning")
                    digest = recover(folder, copies, result, info, final["bytes_written"],
                                     epoch=2 * trial + 1, hashes=baseline, trial_pct=pct,
                                     recording=arm.recording, **placement, **measured)
                    # The recovery digest binds the socket mapping. Compare every other
                    # schedule field across mappings after checking each exact digest.
                    if any(case.owner_lanes for case in sweep):
                        live = result["live"]
                        check(live["format"] == (5 if arm.owner_lanes else 3), "wrong assignment")
                        digest = json.dumps(dict(live, format=3), sort_keys=True)
                    digests.add(digest)
                check(len(digests) == 1, "changed workload across rates")
                continue
            # Lowercase runs restore the same source with recording disabled.
            recorded = publications and mode.isupper()
            combined = mode == "B"
            paced = mode in PACED_MODES
            idle_ms = DRAIN_MS if mode in IDLE_MODES else 0
            options = flags + (["--coalesce-reclaim-reads"] if combined else [])
            if paced:
                options.append("--pace-reclaim")
            if idle_ms:
                options.extend(["--reclaim-idle-ms", str(idle_ms)])
            if mode == "J":
                options.extend(["--reclaim-read-duty-pct", str(read_interval.READ_DUTY)])
            if mode == "Y":
                options.append("--yield-reclaim")
            if mode == "W":
                options.append("--wide-reclaim")
            if mode in PROBE_MODES:
                options[options.index("--resume-gets")+1] = PROBE_MODES[mode]
            if mode in "IM":
                policy = "maintenance" if mode == "M" else "independent"
                options[options.index("--resume-gets")+1] = policy
            pct = triggers[mode]
            options[options.index("--ring-start-pct")+1] = str(pct)
            record = capture_window and (not capture_even_pairs or trial in (3, 4, 7, 8))
            paired = bool(record and capture_stages)
            rows = rate * seconds
            if paired:
                first_second, last_second = capture_window
                rows = (last_second-first_second+1) * rate
                options.extend(["--request-watch-first-round", str((first_second-1)*rate//20)])
            with live_stalls.recording(OWNERS, rate * seconds, trace or join,
                                       publications=join) as (watch, timing), \
                    live_stages.recording(rows, stages or join or paired,
                                          requests_only=join or (paired and not capture_target)) as (requests, poller), \
                    set_layout_trial.recording(recorded and not join) as log:
                owner_fd = log if log is not None else watch
                with trial_target(copies, 2 * trial, folder, poller) as counters:
                    with serve(OWNERS, *options, watch_fd=owner_fd,
                               request_fd=requests, **opts) as (proc, client):
                        initial = counters()
                        check(not any(initial["bytes_written"]), "unexpected writes on open")
                        before = time.monotonic_ns()
                        result, info, extra = issue(proc, client, folder, counters, timing,
                                                    SOCKET_POLICIES.get(mode))
                    final = counters()
                if layouts:
                    extra["layout"] = dict(placement, geometry=set_layout_trial.geometry(info))
                    if recorded:
                        extra["commands"] = set_commands.capture(owner_fd, folder=folder if join else None)
                if paired:
                    import live_pair
                    extra["paired"] = live_pair.save(folder, requests, result, poller)
                if trace or join:
                    live_stalls.capture(folder, watch, timing, result, before, publications=join)
                if join:
                    live_stages.save_requests(folder, requests, result)
                if stages:
                    live_stages.capture(folder, requests, poller, timing, result)
            check(info["coalesce_reclaim_reads"] == combined and info["ring_start_pct"] == pct,
                  "unexpected read policy or cleaning trigger")
            check(info["pace_reclaim"] == paced and info["reclaim_idle_ms"] == idle_ms,
                  "unexpected cleaner pacing")
            if vary_client:
                extra["placement"] = dict(topology=topology, client=result["client_cpus"],
                                          target=client_placement.TARGET,
                                          owners=[info[f"reactor_{i}_cpu"] for i in range(OWNERS)])
                if peer is not None and peer.kernels["server"] != peer.kernels["client"]:
                    extra["placement"]["client_topology"] = peer.topology
                client_placement.verify(extra["placement"], mode)
            if comparison in read_interval.DUTY_ORDERS:
                extra["end_pauses"] = read_interval.read_pauses(info)
            if comparison in DRAIN_ORDERS or mode in IDLE_MODES:
                extra["reclaim_idle_ms"] = info["reclaim_idle_ms"]
            pacing = [{k: info[f"reactor_{i}_ring_reclaim_{k}"] for k in ("growth", "timer", "pressure")}
                      for i in range(OWNERS)] if paced else []
            cleaner = [{key: info[f"reactor_{i}_ring_async_{key}"]
                        for key in ("reads", "reads_saved", "writes", "commits")}
                       for i in range(OWNERS)]
            if comparison in YIELD_ORDERS:
                enabled = mode == "Y"
                fields = [f"reactor_{i}_ring_reclaim_yields" for i in range(OWNERS)]
                check(info["yield_reclaim"] == enabled and not info["wide_reclaim"]
                      and all((k in info) == enabled for k in fields), "unexpected cleanup priority")
                extra["priority"] = dict(enabled=enabled, yields=[info.get(k, 0) for k in fields],
                                         commits=[info[f"reactor_{i}_async_commits"] for i in range(OWNERS)],
                                         joined=[info[f"reactor_{i}_joined_sets"] for i in range(OWNERS)],
                                         expiry=[info[f"reactor_{i}_expiry_commits"] for i in range(OWNERS)])
            if comparison in WIDTH_ORDERS:
                wide = mode == "W"
                fields = [f"reactor_{i}_ring_wide_commits" for i in range(OWNERS)]
                check(info["wide_reclaim"] == wide and all((k in info) == wide for k in fields),
                      "unexpected cleanup width")
                extra["width"] = dict(enabled=wide, commits=[info.get(k, 0) for k in fields])
            if mode in PROBE_MODES:
                check(info["queued_probe_gets"] and info["probe_scan"] == (mode == "S")
                      and not info["independent_gets"] and not info["maintenance_gets"],
                      "wrong probe mode")
                fields = ["probe_reads", "gets_during_probe", "ring_queued_probe_gets", "ring_queued_probe_reads"]
                if mode == "S":
                    fields += ["ring_probe_scan_gets", "ring_probe_scan_checks"]
                owners = [{name: info[f"reactor_{i}_{name}"] for name in fields} for i in range(OWNERS)]
                extra["probe"] = dict(policy=PROBE_MODES[mode], depth=info["read_depth"], owners=owners)
            if mode in "IM":
                extra["resume"] = resumption_snapshot(info, policy)
            if mode == "C":
                check(not info["checkpoints"] and not any(sum(o.values()) for o in cleaner),
                      "unexpected cleaning during control")
            digests.add(recover(folder, copies, result, info, final["bytes_written"],
                                epoch=2 * trial + 1, initial=initial, final=final, hashes=baseline,
                                cleaner=cleaner, combined=combined, trial_pct=pct, paced=paced, pacing=pacing,
                                **extra))
            check(len(digests) == 1, "changed workload across comparisons")
    check(not interrupted, f"interrupted trials: {interrupted}")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("output", type=Path)
    cli.add_argument("--count", type=int, default=16000)
    cli.add_argument("--compare-verifiers", action="store_true",
                     help="compare Python, native and paired value/TTL scans in both orders after cold verification")
    cli.add_argument("--seconds", type=int, default=60)
    cli.add_argument("--rate", type=int, default=3000)
    cli.add_argument("--read-seconds", type=int, default=0,
                     help="keep reading between mixed halves, included in --seconds")
    cli.add_argument("--capture-window", type=int, nargs=2, metavar=("FIRST", "LAST"),
                     help="record the same range of scheduled seconds on all read-interval arms")
    cli.add_argument("--capture-stages", action="store_true",
                     help="pair the bounded capture with owner stages on the same request slots")
    cpu = cli.add_mutually_exclusive_group()
    cpu.add_argument("--capture-cpu", action="store_true", help="record client poller CPU bounds")
    cpu.add_argument("--capture-attempts", action="store_const", dest="capture_cpu", const=2,
                     help="also measure CPU bounds around TLS transfer attempts")
    cli.add_argument("--capture-target", action="store_true",
                     help="with --capture-stages, also record gaps on the local SPDK target")
    cli.add_argument("--capture-even-pairs", action="store_true",
                     help="in an eight-trial client comparison, capture only pairs 2 and 4")
    cli.add_argument("--owner-window", type=int, help="cap unverified requests per owner")
    cli.add_argument("--sockets", type=int, choices=SOCKET_COUNTS, metavar="N",
                     help="partition the same live workload over 20 to 500 sockets in multiples of 20")
    cli.add_argument("--reopen-pct", type=int, choices=[75, 95], default=75)
    cli.add_argument("--compare-reads", "--compare-cleaning", "--compare-sockets", "--compare-layout",
                     "--compare-reclaim-width", "--compare-reclaim-yield", "--compare-probes", choices=ORDERS,
                     help="restore before each trial, A reads separately, B joins reads, C avoids cleaning, P paces by pages, "
                          "D paces by pages and drains after 100 ms of write inactivity, "
                          "H uses a 76 percent trigger, E adds page pacing and idle drain at that trigger, "
                          "J adds a 50 percent duty after overlapping GETs in E's idle drain, "
                          "K runs E with the client on separate guest cores, F pins the client and G adds prepared values, "
                          "T advances up to two ready sends per worker sweep in G, "
                          "Q resumes the front GET during an overwrite check and S can scan past a blocked head, "
                          "I scans during foreground publication, M also scans during maintenance, "
                          "U uses mixed socket placement, L sends to the owning reactor, "
                          "O uses ordinary set pages, R rotates through 512 descriptor pages, "
                          "lowercase inserts unrecorded controls, N and W compare four and seven extents, "
                          "Y gives one queued SET group priority over automatic cleaning")
    cli.add_argument("--record-publications", action="store_true",
                     help="capture every NVMe write and barrier for the layout comparison")
    cli.add_argument("--join-publications", action="store_true",
                     help="pair publication callbacks with same-kernel client and server requests")
    cli.add_argument("--trace-stages", action="store_true",
                     help="include request stages and single-core target gaps with stall timings")
    cli.add_argument("--trace-sockets", action="store_true",
                     help="record split socket dispatch, window admission and server stages on one kernel")
    cli.add_argument("--roomy-log", action="store_true",
                     help="size each split workload log for all writes without reaching the cleaning trigger")
    cli.add_argument("--nvme-stats", action="store_true",
                     help="include each owner's NVMe command ages and counters in failure snapshots")
    cli.add_argument("--coalesce-sets", action="store_true",
                     help="combine adjacent data writes in split workload SET groups")
    cli.add_argument("--coalesce-mset", action="store_true",
                     help="combine data in conditional inserts before a single mixed workload")
    cli.add_argument("--restore-sets", action="store_true",
                     help="audit recovery on both new layouts and the source, requires --reopen-pct 95")
    cli.add_argument("--trace-stalls", action="store_true",
                     help="capture same-VM client and owner timings for a bounded comparison")
    cli.add_argument("--settle-cleaning", action="store_true",
                     help="wait for automatic cleaning and expiry to become idle before killing the server")
    cli.add_argument("--post-cleanup", choices=("full", "cut"),
                     help="after settled recovery, finish or interrupt one explicit pass and verify again")
    args = cli.parse_args()
    if args.trace_sockets or args.roomy_log or args.coalesce_sets:
        check(args.sockets and args.sockets > 20 and not args.compare_reads and not args.read_seconds and
              20 <= args.rate and args.rate % 20 == 0 and 0 < args.rate * args.seconds <= 262144,
              "socket experiments need a mixed split run with at most 262144 commands")
    if args.capture_cpu:
        check(args.capture_window, "CPU capture requires --capture-window")
    if args.capture_target:
        check(args.capture_stages, "target capture requires --capture-stages")
    if args.capture_stages:
        check(args.capture_window, "stage capture requires --capture-window")
    if args.capture_even_pairs:
        check(args.capture_window and args.compare_reads in client_placement.EVEN_PAIRS,
              "paired controls require --capture-window and an eight-trial client comparison")
    if args.capture_window:
        import live_capture
        first, last = args.capture_window
        check(args.read_seconds and 1 <= first <= last <= args.seconds and
              0 < (last-first+1)*args.rate <= live_capture.LIMIT, "invalid read-interval capture window")
    if args.owner_window is not None:
        check(not args.compare_reads and not args.read_seconds and 1 <= args.owner_window <= min(args.sockets or 20, 256),
              "owner window requires a single mixed run and 1..min(sockets,256)")
    if args.sockets:
        check(not args.compare_reads and args.count >= args.sockets, "need one population with at least one key per socket")
    if args.join_publications:
        check(args.compare_reads in LAYOUT_ORDERS and args.compare_reads.isupper()
              and 2 <= args.seconds <= 87, "join requires an uppercase layout order and 2–87 seconds")
        args.record_publications = True
    if args.compare_reads in LAYOUT_ORDERS:
        check(args.record_publications or args.compare_reads.isupper(), "paired controls require recording")
        check(args.settle_cleaning and args.post_cleanup and not args.trace_stages and not args.trace_stalls,
              "layout comparison requires a settled checkpoint pass without other tracing")
    else:
        check(not args.record_publications, "publication recording requires a layout comparison")
    if args.compare_reads and args.compare_reads[0] in SOCKET_POLICIES:
        check(not args.trace_stages and not args.trace_stalls and args.rate == 3000 and args.reopen_pct == 95,
              "owner sockets require 3000/s and --reopen-pct 95 without timing descriptors")
    if args.post_cleanup:
        check(args.settle_cleaning and not args.trace_stalls and not args.trace_stages,
              "an explicit pass requires --settle-cleaning without tracing")
    if args.trace_stages:
        args.trace_stalls = True
    if args.trace_stalls:
        check(args.compare_reads and args.rate == 3000 and 2 <= args.seconds <= 87 and args.reopen_pct == 95,
              "stall tracing requires a 2–87 second comparison at 3000/s and --reopen-pct 95")
    if args.read_seconds:
        check(args.compare_reads in read_interval.ORDERS and args.settle_cleaning
              and not args.trace_stalls and not args.post_cleanup
              and (args.count, args.seconds, args.read_seconds, args.rate) in read_interval.FIXTURES,
              "read interval needs AD, HE, EJ, EK or FG controls, a supported schedule and settlement")
    elif args.compare_reads in ROOM_ORDERS:
        check(args.settle_cleaning and not args.trace_stalls and not args.post_cleanup
              and (args.count, args.seconds) in ((16000, 12), (1000000, 120)),
              "headroom needs 16K for 12 s or 1M for 120 s, --settle-cleaning and no tracing or checkpoint")
    elif args.compare_reads in read_interval.ORDERS:
        cli.error("this comparison needs --read-seconds")
    if args.compare_reads in PROBE_ORDERS:
        check(args.settle_cleaning and not args.post_cleanup and not args.trace_stalls and args.rate == 3000,
              "probe comparisons require settled mixed traffic at 3000/s without tracing")
    if args.compare_reads in DRAIN_ORDERS:
        check(args.settle_cleaning and not args.trace_stalls and not args.post_cleanup,
              "idle drain requires --settle-cleaning without tracing or a checkpoint")
    if args.settle_cleaning:
        check(args.compare_reads and (args.rate == 3000 or args.read_seconds) and args.reopen_pct == 95,
              "settlement requires a comparison at 3000/s or a read interval and --reopen-pct 95")
    check(20 <= args.count <= 1000000 and args.count % 20 == 0, "invalid fixture size")
    if args.compare_reads and "C" in args.compare_reads:
        check(20 <= args.rate <= 10000000 and args.rate % 20 == 0 and 1 <= args.seconds <= 604800,
              "invalid schedule for no-cleanup control")
    args.output.mkdir()
    with tempfile.TemporaryDirectory() as d:
        run(Path(d), args.output, args.count, args.seconds, args.rate, args.reopen_pct,
            args.compare_reads, args.settle_cleaning, args.trace_stalls, args.trace_stages,
            args.post_cleanup, args.record_publications, args.join_publications, args.sockets, args.read_seconds,
            args.capture_window, args.capture_even_pairs, args.capture_stages, capture_target=args.capture_target,
            capture_cpu=args.capture_cpu, owner_window=args.owner_window, trace_sockets=args.trace_sockets,
            roomy_log=args.roomy_log, coalesce_sets=args.coalesce_sets, compare_verifiers=args.compare_verifiers,
            coalesce_mset=args.coalesce_mset, restore_sets=args.restore_sets, nvme_stats=args.nvme_stats)
