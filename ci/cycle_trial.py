# SPDX-License-Identifier: BUSL-1.1
"""Versioned reads, overwrites and expiry across four SPDK owners."""
from contextlib import ExitStack, nullcontext
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

import reply_pass
from allocator_trial import OPTIONS
from cycle_ledger import expires, key, layout, replay, value
from cycle_report import (SPACE, WIRE_SUITES, array_sector_order, class_order, early_probe_order, group_probe_order,
                          independent_order, matched_mget_order, overwrite_order, paired_mget_order, probe_queue_order,
                          publish_order, pulse_cases, reply_order, reuse_order, sector_order, timeline_order, width_order)
from durable_report import check
from fill_report import read
from route_trial import measure, serve

FIELDS = ("durability", "shards", "ring", "cache_mib", "keys", "checkpoints", "logical_bytes",
          "nvme_namespace_pages", "nvme_shard_pages", "reactor_inbox_depth", "rejected_commands",
          "storage_refusals", "reactor_forwarded", "pages_written", "pages_read", "commit_generations",
          "read_depth", "async_writes", "async_probes", "async_reclaim", "coalesce_reclaim",
          "group_sets", "pace_groups", "queued_commit_gets", "work_budgets", "adaptive_wake",
          "poll_us", "rotate_accept", "expiry_budget", "async_expiry", "ring_start_pct",
          "scale_reclaim", "pack_reclaim")
PER_OWNER = ("cpu", "keys", "async_gets", "ring_inline_gets", "forwarded", "async_commits",
             "joined_sets", "storage_refusals", "key_limit_refusals", "probe_reads", "ttl_probe_reads",
             "ring_limit_hits", "ring_scaled_slices", "ring_early_slices", "ring_extra_slices",
             "ring_paced_groups", "ring_async_commits", "ring_async_extents", "expiry_reads",
             "expiry_commits", "gets_during_expiry_reads", "gets_during_expiry_commit")


def run(path, driver=None, *, mtls=None, capture=False, scratch=None, expiry_fd=None):
    label, count, policy, rep = path.name.rsplit("-", 3)
    traced = label.startswith(("cycle-trace-", "cycle-clock"))
    sector = path.name in sector_order()
    pulse = path.name in pulse_cases()
    reuse = path.name in reuse_order()
    roles = path.name in class_order() + timeline_order()
    width = roles or reuse or path.name in width_order()
    pass_mode = reply_pass.CASES.get(path.name)
    light = path.name in reply_order(True) or path.name in reply_pass.LIGHT
    replies = light or path.name in reply_order() or pass_mode is not None
    live = sector or pulse or replies or label == "cycle-live" or driver is not None
    switches = {"base": [], "probe": ["--ttl-probes"], "space": ["--ttl-reclaim"],
                "both": ["--async-ttl-sets"]}
    mode = label.removeprefix("cycle-trace-") if traced else "both"
    if live or mode == "compare":
        mode = "base"
    array_sectors = path.name in array_sector_order()
    arrays = array_sectors or path.name in matched_mget_order() + paired_mget_order()
    check(policy in ("single", "packed") and
          (rep in ("1", "2") or (capture and rep in ("3", "4"))), "workload")
    options = list(OPTIONS)
    if pass_mode in reply_pass.TRACED:
        options.extend(["--trace-reply-pass", pass_mode])
    elif pass_mode == "early" or (replies and label.endswith("1")):
        options.append("--early-replies")
    solo = pulse and label == "cycle-dpulsesolo"
    if solo:
        options[options.index("--group-sets")+1] = "1"
        options.remove("--pace-groups")
    if width and label.endswith("7"):
        options.append("--wide-reclaim")
    if pulse and label.startswith("cycle-dpulseyield"):
        options.append("--yield-reclaim")
    if reuse and "reuse" in label:
        options.append("--reuse-reclaim-reads")
    if reuse or (roles and label.endswith("7")) or (pulse and label.startswith("cycle-dpulsepaced")):
        options.append("--pace-reclaim")
    trim = label == "cycle-sectors" or label.startswith("cycle-nativeasyncarraysectors-")
    if (sector or array_sectors) and trim:
        options.append("--sector-gets")
    independent = path.name in independent_order()
    if independent and label.startswith("cycle-nativeindependent-"):
        options[options.index("--resume-gets")+1] = "independent"
    if arrays and label.startswith("cycle-nativeasyncarray"):
        options.append("--async-mget")
    early = path.name in early_probe_order() + early_probe_order(True)
    if early and label.startswith("cycle-nativeearly"):
        options.append("--early-probes")
    overwrite = path.name in overwrite_order() + overwrite_order(True)
    if overwrite and label.startswith("cycle-nativehotkey"):
        options.extend(["--overwrite-cache-mib", "1"])
    publish = path.name in publish_order() + publish_order(True)
    if publish and label.startswith("cycle-nativepublish"):
        options.append("--publish-during-gets")
    queued_probe = publish or path.name in probe_queue_order() + probe_queue_order(True)
    if publish or (queued_probe and label.startswith("cycle-nativeduringcheck")):
        options[options.index("--resume-gets")+1] = "probes"
    groups = early or overwrite or queued_probe or label.startswith(("cycle-nativeparallel-", "cycle-nativeserial-"))
    if label.startswith("cycle-nativeparallel-"):
        options.append("--group-probes")
    turnover = label.startswith("cycle-turn")
    profile = label.startswith(("cycle-nativejoin-", "cycle-nativehold-"))
    worker = label.startswith("cycle-nativeworker")
    handoff = worker or label.startswith(("cycle-nativeinlinehold-", "cycle-nativeinlinejoin-"))
    pipeline = bool(scratch and "pipe_rate" in scratch)
    policy_run = pipeline and "probe_policy" in scratch
    read_polls = bool(scratch and scratch.get("read_polls"))
    check(not read_polls or (policy_run and scratch["probe_policy"] in ("queued","early")),
          "unexpected completion polling schedule")
    if policy_run:
        from pipe_pair import POLICIES, PROBE_CASES
        check(122 <= scratch["slot"] < 122+len(PROBE_CASES) and
              scratch["region"] == f"pipe-{scratch['slot']-121:02}", "different probe region")
        if "isolated" in scratch:
            from isolated_hosts import schedule, target_route
            arms = schedule(path.name)
            i = scratch["slot"]-122
            check(i < len(arms) and read_polls and scratch["pci"] is None and
                  scratch["cleaner_delay_us"] == arms[i][1],"wrong isolated cleaner trial")
            arm,expected = arms[i][0],"early"
        else:
            arm = list(PROBE_CASES)[scratch["slot"]-122]
            expected = PROBE_CASES[arm]
        check(arm[0] == path.name and expected == scratch["probe_policy"] and
              scratch["pipe_rate"] == arm[1] and scratch["trace"] == arm[2] and
              "cache" not in scratch, "different probe schedule")
        resume,concurrent,advance = POLICIES[scratch["probe_policy"]]
        options[options.index("--resume-gets")+1] = resume
        if concurrent:
            options.append("--publish-during-gets")
        if advance:
            options.append("--early-probes")
    handoff = handoff or WIRE_SUITES.get(path.name) in SPACE or pipeline
    admission = (independent or arrays or profile or handoff or
                 label.startswith("cycle-nativeburst-") or (turnover and mtls is not None))
    if admission:
        from admission_report import COUNTERS, PROFILE
        options.extend(["--mtls-pending", "32"])
        if profile:
            options.append("--profile-handshakes")
    options[options.index("--ring-start-pct")+1] = "93"
    options.extend(["--scale-reclaim", *switches[mode]])
    if traced:
        options.extend(["--trace-owners", "--trace-capacity", "--trace-progress"])
    if policy == "packed":
        options.append("--pack-reclaim")
    trace = ["--trace-capacity"] if traced else []
    route = ["--auth", "6380"]
    if pass_mode:
        check(mtls and mtls[0] == "127.0.0.1" and driver is None, "expected local TLS client")
        host, root = mtls
        route = ["--tls", host, root/"server-ca.crt", root/"client.crt", root/"client.key", "6502"]
    cmd = ["taskset", "-c", "10,11", "./latency", *trace, "--churn-ms", "100", "--windows-local",
           "--poll-workers", "2", *route, "20", "4000" if light else "16000",
           "60" if sector else "6" if traced or (live and not pulse) else "12", count]
    count = int(count)
    server = (path/"server").open("x") if traced else nullcontext(subprocess.DEVNULL)
    fixture = dict(limit=2048, mtls=mtls)
    if scratch is not None:
        check(handoff and count == 58000 and mtls and driver, "wrong scratch fixture")
        fixture.update(limit=16384, startup=180, scratch=scratch)
        if "isolated" in scratch:
            check(policy_run and scratch["isolated"] is True,"isolated scratch policy required")
            fixture["transport"] = target_route(scratch["serial"])
        if "cache" in scratch:
            options.extend(["--cache-mib", str(scratch["cache"])])
        if scratch.get("ring_cache"):
            options.append("--ring-cache")
        if scratch.get("reply_slots"):
            options.append("--reply-slots")
        if scratch.get("source"):
            options.append("--coalesce-reclaim-reads")
        if scratch.get("ahead"):
            options.append("--reclaim-probes")
        if scratch.get("duty"):
            options.extend(["--reclaim-duty-pct", str(scratch["duty"])])
        if scratch.get("pace"):
            options.append("--pace-reclaim")
        if "cleaner_delay_us" in scratch:
            delay = scratch["cleaner_delay_us"]
            check(read_polls and not scratch.get("pci") and delay in (0,250),
                  "cleaner slots require the disposable TCP poll fixture")
            if delay:
                options.extend(["--scratch-cleaner-delay-us",str(delay)])
    if worker:
        options.extend(["--handshake-cpu", "5"])
        fixture["allowed"] = (2, 4, 5, 6, 8)
    multi = label.startswith("cycle-multidrive-")
    if multi:
        from spdk_group import controller_bytes, four_controllers
        fixture.update(limit=81920, nvme_set=four_controllers(path), startup=120)
        check(controller_bytes() == [0] * 4, "expected fresh targets")
    with ExitStack() as stack, server as log:
        fd = None
        timing = {}
        if pulse:
            from owner_watch import sealed_recording
            from descriptor_pulses import PLAN_SIZE, TIMING_SIZE, plan
            pulse_fd = stack.enter_context(sealed_recording(PLAN_SIZE))
            timing_fd = stack.enter_context(sealed_recording(TIMING_SIZE))
            fixture["pulse"] = (pulse_fd, plan(path.name))
            if roles:
                from descriptor_pulses import CLASSES_SIZE, SLOTS
                classes_fd = stack.enter_context(sealed_recording(CLASSES_SIZE))
                fixture["pulse_classes"] = classes_fd
            timing["timing_fd"] = timing_fd
            cmd[3] = "./latency_scratch"
            cmd[6:6] = ["--cycle-timing-fd", str(timing_fd)]
        if capture:
            from owner_watch import recorder, snapshot
            check((multi or arrays) and not traced, "invalid owner fixture")
            fd = stack.enter_context(recorder(4))
        requests = publication_fd = None
        if roles:
            # One request per timed operation. Preserve each clock decision
            # even if the client refuses to publish a ledger after a mismatch.
            from expiry_decisions import ROW
            decision_bytes = SLOTS * ROW.size
            requests = stack.enter_context(sealed_recording(decision_bytes))
            cmd.insert(4, "--trace-requests")
        if scratch and scratch.get("trace"):
            from owner_watch import PUBLICATION_STRIDE, recorder, sealed_recording
            fd = stack.enter_context(recorder(4, timing=True))
            if scratch.get("publications"):
                publication_fd = stack.enter_context(sealed_recording(4*PUBLICATION_STRIDE))
                fixture["scratch"] = dict(scratch, publication_fd=publication_fd)
            seconds = 16 if WIRE_SUITES.get(path.name) == "pcie-space" else 60
            size = seconds * scratch.get("pipe_rate",16000) * 19 * 8
            if read_polls:
                from qpair_clock import POLL
                size += seconds * scratch["pipe_rate"] * POLL.size
            requests = stack.enter_context(sealed_recording(size))
        if expiry_fd is not None:
            check((queued_probe or path.name in group_probe_order()) and driver and not scratch and not capture,
                  "unexpected expiry recording")
        p, client = stack.enter_context(serve(4, "--initialize", *options, stdout=log, watch_fd=fd,
                                              request_fd=requests if expiry_fd is None else expiry_fd,
                                              expiry_watch=expiry_fd is not None, **fixture))
        base = client.info()
        if admission or pass_mode:
            # Exclude the readiness TCP probe and the control session.
            deadline = time.monotonic() + 10
            while base["mtls_pending"] or base["connected_clients"] != 1:
                check(time.monotonic() < deadline, "initial handshake still active")
                time.sleep(.005)
                base = client.info()
        check(base["async_ttl_sets"] == (mode != "base") and
              base["ttl_probes"] == (mode in ("probe", "both")) and
              base["ttl_reclaim"] == (mode in ("space", "both")) and
              base["keys"] == base["checkpoints"] == 0 and
              base["commit_generations"] == 4,
              "fresh target")
        try:
            result = driver(path, p) if driver else measure(path, cmd, p, capacity=True, **timing)
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            if roles:
                from group_probe_trial import capture_stopped
                try:
                    capture_stopped(path, p, 4)
                except (OSError, subprocess.SubprocessError) as error:
                    print("Could not preserve interrupted image", error, file=sys.stderr, flush=True)
                finally:
                    (path/"expiry.bin").write_bytes(os.pread(requests, decision_bytes, 0))
                    (path/"classes.bin").write_bytes(os.pread(classes_fd, CLASSES_SIZE, 0))
                    (path/"pulses.bin").write_bytes(os.pread(pulse_fd, PLAN_SIZE, 0))
            raise
        if expiry_fd is not None or roles:
            result["expiry_watch"] = 1
        end = time.monotonic() + 10
        m = client.info()
        while any(m[f"reactor_{i}_publishing"] for i in range(4)):
            check(time.monotonic() < end, "publication did not drain")
            time.sleep(.005)
            m = client.info()
        info = {k: m[k] for k in FIELDS}
        if policy_run:
            info.update({k:m[k] for k in ("queued_probe_gets","probe_scan","independent_gets",
                                         "maintenance_gets","publish_during_gets","early_probes",
                                         "group_probes","reclaim_probes")})
            info["overwrite_cache_mib"] = m.get("overwrite_cache_mib",0)
        if replies:
            info["early_replies"] = m["early_replies"]
        if reuse:
            info["reuse_reclaim_reads"] = m["reuse_reclaim_reads"]
        if width:
            info["wide_reclaim"] = m["wide_reclaim"]
        if pulse:
            info.update(yield_reclaim=m["yield_reclaim"], pace_reclaim=m["pace_reclaim"])
        if sector or array_sectors:
            info.update(sector_gets=m["sector_gets"], share_gets=m["share_gets"])
            check(m["sector_gets"] == trim and not m["share_gets"], "read policy")
        if scratch is not None and "pace" in scratch:
            info["pace_reclaim"] = m["pace_reclaim"]
        if scratch is not None:
            info.update({k: m[k] for k in ("scratch_slot", "scratch_device_pages", "scratch_pcie")})
            if "reply_slots" in scratch:
                for k in ("reply_slots", "reuse_replies", "early_replies"):
                    info[k] = m[k]
                check(info["reply_slots"] == scratch["reply_slots"], "unexpected reply slots")
            if "source" in scratch:
                info["coalesce_reclaim_reads"] = m["coalesce_reclaim_reads"]
            if "ahead" in scratch or "source" in scratch:
                info["reclaim_probes"] = m["reclaim_probes"]
            if "duty" in scratch:
                info.update(reclaim_duty_pct=m["reclaim_duty_pct"], reclaim_pause_us=m["reclaim_pause_us"])
            if "cleaner_delay_us" in scratch:
                info["scratch_cleaner_delay_us"] = m.get("scratch_cleaner_delay_us",0)
                check(info["scratch_cleaner_delay_us"] == scratch["cleaner_delay_us"],
                      "wrong cleaner slot delay")
            if "cache" in scratch:
                check(m["cache_mib"] == base["cache_mib"] == 4*scratch["cache"], "cache size")
                ring_cache = int(scratch.get("ring_cache", False))
                check(base.get("ring_cache", 0) == m.get("ring_cache", 0) == ring_cache, "cache order")
                if ring_cache:
                    info["ring_cache"] = ring_cache
                for k in ("cache_page_hits", "cache_page_misses", "pages_read"):
                    info["trial_" + k] = m[k]-base[k]
            if "rotation" in scratch:
                check(m["scratch_descriptor_pages"] == scratch["rotation"], "wrong descriptor count")
                info["scratch_descriptor_pages"] = m["scratch_descriptor_pages"]
        if arrays:
            check(base["mtls_pending_limit"] == m["mtls_pending_limit"] == 32, "array admission")
            info["async_mget"] = m["async_mget"]
        if independent:
            info.update({k: m[k] for k in ("independent_gets", "group_probes", "async_mget")})
        if overwrite:
            info["overwrite_cache_mib"] = m.get("overwrite_cache_mib", 0)
            info["overwrite_cache_bytes"] = m.get("overwrite_cache_bytes", 0)
        if publish:
            info["publish_during_gets"] = m["publish_during_gets"]
        if queued_probe:
            info.update({k: m[k] for k in ("queued_probe_gets", "maintenance_gets", "independent_gets")})
            info["overwrite_cache_mib"] = m.get("overwrite_cache_mib", 0)
        if early or overwrite or queued_probe:
            info["early_probes"] = m["early_probes"]
        if groups:
            info["group_probes"] = m["group_probes"]
        if multi:
            info.update({k: m[k] for k in ("nvme_set_members", "nvme_set_pages")})
        if admission:
            check(all((k in m and k in base) if profile else (k not in m and k not in base)
                      for k in PROFILE), "unexpected handshake profiling")
            info.update({k: m[k]-base[k] for k in (*COUNTERS, *PROFILE) if k in m})
            info.update(mtls_pending_limit=m["mtls_pending_limit"], mtls_pending=m["mtls_pending"])
            check(("mtls_handshake_cpu" in m) == worker, "unexpected handshake placement")
            if worker:
                info["mtls_handshake_cpu"] = m["mtls_handshake_cpu"]
                info.update({k: m[k]-base[k] for k in ("mtls_submitted", "mtls_handoffs")})
        if pass_mode:
            result["reply_pass"] = reply_pass.snapshot(m)
        if multi or turnover or pass_mode or label.startswith("cycle-native"):
            info["native_mtls"] = m["native_mtls"]
        info["owners"] = []
        for i in range(4):
            prefix = f"reactor_{i}_"
            o = {k: m[prefix+k] for k in PER_OWNER if not (solo and k == "ring_paced_groups")}
            if policy_run:
                o["gets_during_probe"] = m[prefix+"gets_during_probe"]
                for enabled,fields in (
                        (resume != "queued",("ring_queued_probe_gets","ring_queued_probe_reads")),
                        (resume == "probe-scan",("ring_probe_scan_gets","ring_probe_scan_checks")),
                        (concurrent,("overlap_publications","overlap_readers","overlap_unchecked",
                                     "overlap_conflicts","overlap_checked_prefix")),
                        (advance,("early_probe_reads","early_probe_cached"))):
                    for field in fields:
                        check((prefix+field in m) == enabled,"unexpected policy counter")
                        if enabled:
                            o[field] = m[prefix+field]
            if replies:
                for k in ("early_local", "early_forwarded", "early_partial", "early_failed"):
                    check((prefix+k in m) == bool(m["early_replies"]), "missing reply counter")
                    o[k] = m.get(prefix+k, 0)
            if scratch and "reply_slots" in scratch:
                field = prefix+"reply_slots"
                check((field in m) == bool(scratch["reply_slots"]), "missing slot counter")
                o["reply_slots"] = m.get(field, 0)-base.get(field, 0)
            if scratch and "source" in scratch:
                for k in ("ring_async_reads_saved", "ring_reclaim_read_pages", "ring_reclaim_reused_pages"):
                    o[k] = m[prefix+k]
            if scratch and scratch.get("ahead"):
                for k in ("reclaim_probe_reads", "reclaim_probe_ready"):
                    o[k] = m[prefix+k]
            if scratch and "cleaner_delay_us" in scratch:
                o["ring_min_free_pages"] = m[prefix+"ring_min_free_pages"]
                for k in ("cleaner_deferred","cleaner_elapsed","cleaner_urgent"):
                    check((prefix+k in m) == bool(scratch["cleaner_delay_us"]),"cleaner counters")
                    o[k] = m.get(prefix+k,0)
            if scratch and "duty" in scratch:
                o["ring_min_free_pages"] = m[prefix+"ring_min_free_pages"]
                if scratch["duty"]:
                    for k in ("ring_reclaim_growth", "ring_reclaim_timer", "ring_reclaim_pressure"):
                        o[k] = m[prefix+k]
            if scratch and scratch.get("cache"):
                for k in ("cached_gets", "unplanned_gets", "cached_expiry_sources"):
                    o[k] = m[prefix+k]
            if independent:
                for k in ("ring_queued_commit_gets", "ring_before_clean_gets",
                          "ring_independent_gets", "ring_independent_checks"):
                    if prefix+k in m:
                        o[k] = m[prefix+k]
            if arrays and m["async_mget"]:
                for k in ("mgets", "mget_reads", "mget_shared", "mget_collisions", "gets_during_mget"):
                    o[k] = m[prefix+k]
                if array_sectors or path.name in paired_mget_order():
                    o["mget_paired"] = m[prefix+"mget_paired"]
                if array_sectors:
                    for k in ("mget_read_bytes","mget_trimmed_reads","mget_bytes_saved"):
                        o[k] = m[prefix+k]
            if publish and m["publish_during_gets"]:
                for k in ("overlap_publications", "overlap_readers"):
                    o[k] = m[prefix+k]
            if queued_probe:
                o["gets_during_probe"] = m[prefix+"gets_during_probe"]
                for k in ("ring_queued_probe_gets", "ring_queued_probe_reads"):
                    if prefix+k in m:
                        o[k] = m[prefix+k]
            if overwrite:
                o["overwrite_hits"] = m.get(prefix+"overwrite_hits", 0)
            if early and m["early_probes"]:
                for k in ("early_probe_reads", "early_probe_cached"):
                    o[k] = m[prefix+k]
            if groups and m["group_probes"]:
                for k in ("group_probe_reads", "group_probe_cached", "group_probe_joins"):
                    o[k] = m[prefix+k]
            if reuse:
                for k in ("ring_reclaim_read_pages", "ring_reclaim_reused_pages"):
                    o[k] = m[prefix+k]
            if width and m["wide_reclaim"]:
                o["ring_wide_commits"] = m[prefix+"ring_wide_commits"]
            if width or WIRE_SUITES.get(path.name) in SPACE or pipeline:
                for field in ("ring_retired_pages", "ring_relocated_pages", "ring_async_reads", "ring_async_writes"):
                    o[field] = m[prefix + field]
            o["accepted"] = m[prefix+"accepted"] - base[prefix+"accepted"]
            o["saved"] = m.get(prefix+"ring_packed_pages_saved", 0)
            if live:
                for k in ("ring_extra_runs", "ring_extra_ns", "ring_extra_max_ns", "ring_extra_ge_250us"):
                    o[k] = m[prefix+k]
            if pulse:
                for k in ("ring_reclaim_yields", "ring_reclaim_growth", "ring_reclaim_timer", "ring_reclaim_pressure"):
                    if prefix+k in m:
                        o[k] = m[prefix+k]
            if (sector or array_sectors) and m["sector_gets"]:
                for k in ("get_sector_bytes", "trimmed_gets", "get_bytes_saved"):
                    o[k] = m[prefix+k]
            info["owners"].append(o)
        result["info"] = info
        if traced or live:
            info.update({k: m[k] for k in ("ttl_probes", "ttl_reclaim")})
        if traced:
            # Trace buffers are dumped only after the owner threads have joined.
            p.terminate()
            check(p.wait(45) == 0, "trace shutdown")
        else:
            p.kill()
            check(p.wait(12) == -signal.SIGKILL, "expected process loss")
        if pulse:
            del fixture["pulse"]
            if roles:
                del fixture["pulse_classes"]
                (path/"expiry.bin").write_bytes(os.pread(requests, decision_bytes, 0))
                requests = None
                (path/"classes.bin").write_bytes(os.pread(classes_fd, CLASSES_SIZE, 0))
            (path/"pulses.bin").write_bytes(os.pread(pulse_fd, PLAN_SIZE, 0))
            (path/"timings.bin").write_bytes(os.pread(timing_fd, TIMING_SIZE, 0))
        if requests is not None:
            data = os.pread(requests, size, 0)
            check(len(data) == size, "short SSD recording")
            if read_polls:
                from qpair_clock import split
                data,windows = split(data)
                (path/"polls.bin").write_bytes(windows)
            (path/"requests.bin").write_bytes(data)
            (path/"observers.bin").write_bytes(os.pread(fd, os.fstat(fd).st_size, 0))
            if publication_fd is not None:
                with (path/"publications.bin").open("xb") as out:
                    for i in range(4):
                        chunk = os.pread(publication_fd, PUBLICATION_STRIDE, i*PUBLICATION_STRIDE)
                        check(len(chunk) == PUBLICATION_STRIDE, "short publication recording")
                        out.write(chunk)
                fixture["scratch"] = scratch
                result["publication_trace"] = 1
        if capture:
            load, = [line for line in (path / "client").read_text().splitlines() if line.startswith("LOAD ")]
            fields = dict(pair.split("=") for pair in load.split()[1:])
            duration = 300_000_000_000 + int(fields["drain_ns"])
            if arrays:
                from mget_report import watch_duration
                duration = watch_duration(result["arrays"], int(fields["drain_ns"]))
            result["owner_watch"] = snapshot(fd, 4, result.pop("_origin"), duration)
    if multi:
        result["controller_bytes"] = controller_bytes()
    (path/"result").write_text(json.dumps(result) + "\n")
    return recover(path, fixture, count, multi, worker)


def verify_versions(client, versions, timed, *, expiry_wait_ms=None):
    """Check every expected record and its final expiry status on a quiescent store."""
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
    from recovery_reads import EXPIRY_WAIT_MS, check_population, read_batch
    counts = []
    persistent = 0
    owners = layout(len(versions))
    with client.pipeline(transaction=False) as pipe:
        for owner in range(4):
            ids = [i for i, s in enumerate(owners) if s == owner]
            for start in range(0, len(ids), 32):
                part = ids[start:start+32]
                got = read_batch(pipe, (key(i) for i in part), grouped=True,
                                 context=f"owner {owner} offset {start}")
                expected = [None if timed and expires(versions[i]) else value(i, versions[i]) for i in part]
                check(got == expected, "recovery value or expiry mismatch")
                persistent += sum(v is not None for v in expected)
            counts.append(len(ids))
    check_population(client, persistent, len(versions),
                     EXPIRY_WAIT_MS if expiry_wait_ms is None else expiry_wait_ms)
    return counts


def recover(path, fixture, count, multi, worker):
    """Check a stopped trial using the saved client ledger. Never initialize on reopen."""
    row = read(path)
    info = row["info"]
    scratch = fixture.get("scratch")
    events, versions, digest = replay(row)
    check(row.pop("VERSIONS") == {f"k{i}": v for i, v in enumerate(versions)}, "client ledger")
    row.update(digest=digest, model=events)
    time.sleep(.12)  # Every acknowledged PX 100 deadline has now elapsed.
    begin = time.monotonic_ns()
    if scratch is not None and "pipe_rate" in scratch:
        row["pipeline_trial"] = scratch["slot"] - (61 if scratch.get("sustain") else 121)
        if scratch.get("read_polls"):
            row["read_polls"] = 1
    elif scratch is not None and "cache" in scratch:
        row["cache_trial"] = scratch["slot"] - (113 if "reply_slots" in scratch else 61)
    elif scratch is not None and "rotation" in scratch and "duty" not in scratch:
        row["rotation_trial"] = scratch["slot"] - 53
    if scratch is not None and scratch["pci"] is None:
        check(info["scratch_pcie"] == 0, "PCIe requires a rebind hook")
    elif scratch is not None:
        # Never try a direct SPDK attach after killing the UIO owner.
        # The operator supplies a local hook for this disposable controller.
        subprocess.run([scratch["rebind"], scratch["pci"]], check=True, timeout=60)
        row["rebind_ns"] = time.monotonic_ns() - begin
        begin = time.monotonic_ns()
    reopen_options = ["--handshake-cpu", "5"] if worker else []
    with serve(4, "--ring", *reopen_options, **fixture) as (_, client):
        after = client.info()
        if path.name in reply_pass.CASES:
            check(after["native_mtls"] == 1 and not after["cache_mib"] and
                  reply_pass.snapshot(after) == dict(mode=0, owners=[], slots=0, reuse=0),
                  "expected uninstrumented cold recovery")
            row["reopened_trace"] = after.get("trace_reply_pass", 0)
        if path.name in reply_order()+reply_order(True) or path.name in reply_pass.CASES:
            row["reopened_early_replies"] = after["early_replies"]
        if path.name in sector_order() + array_sector_order():
            row["reopened_sector_gets"] = after["sector_gets"]
            check(not after["sector_gets"] and not after["cache_mib"], "recovery requires cold page reads")
        if multi or scratch is not None:
            row["reopen_ns"] = time.monotonic_ns() - begin
            check(after["native_mtls"] == 1, "reopen route")
            if multi:
                check(after["nvme_set_members"] == 4, "reopen members")
            if scratch is not None:
                check(all(after[k] == info[k] for k in ("scratch_slot", "scratch_device_pages", "scratch_pcie")),
                      "changed scratch device")
                if "cache" in scratch:
                    check(after["cache_mib"] == after.get("ring_cache", 0) == 0,
                          "recovery requires cold storage reads")
                    row["reopened_cache_mib"] = after["cache_mib"]
                if "reply_slots" in scratch:
                    row["reopened_reply_slots"] = after["reply_slots"]
                    check(not after["reply_slots"], "reopen requires ordinary replies")
                if "source" in scratch:
                    check(not after["coalesce_reclaim_reads"], "reopen with separate source reads")
                if "ahead" in scratch or "source" in scratch:
                    check(not after["reclaim_probes"], "reopen must use ordinary verification")
                if "duty" in scratch:
                    check(after["cache_mib"] == after["reclaim_duty_pct"] == after["reclaim_pause_us"] == 0,
                          "cold recovery settings")
                    row["cold_reopen"] = 1
                if "cleaner_delay_us" in scratch:
                    check("scratch_cleaner_delay_us" not in after and not after["cache_mib"],
                          "cold recovery without cleaner slots")
                if "rotation" in scratch:
                    check(after["scratch_descriptor_pages"] == info["scratch_descriptor_pages"],
                          "changed descriptor layout")
        check(not after["pack_reclaim"] and after["commit_generations"] >= info["commit_generations"],
              "reopen settings")
        check(len(versions) == count, "recovery key count")
        counts = verify_versions(client, versions, bool(row["plan"]["churn_ms"]))
        if multi or scratch is not None:
            row["verified_by_owner"] = counts
        row.update(checked=count, reopened=after["commit_generations"])
    return row


if __name__ == "__main__":
    path = Path(sys.argv[1])
    os.sched_setaffinity(0, {9})
    if path.name in reply_pass.CASES:
        import tempfile
        from tls import certificates
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            certificates(root)
            result = run(path, mtls=("127.0.0.1", root))
    else:
        result = run(path)
    (path / "verified").write_text(json.dumps(result, separators=(",", ":"))+"\n")
    print("verified", path.name, result["info"]["storage_refusals"], "refused,",
          result["checked"], "recovered", flush=True)
