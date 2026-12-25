# SPDX-License-Identifier: BUSL-1.1
"""Check all four owners against an independent replay and summarize the runs."""
import argparse
import json
from pathlib import Path

import reply_pass
from cycle_ledger import SIZES, expires, key_id, layout, replay, stream, width
from dispatch_report import windows
from durable_report import check
from fill_report import check_replies
from independent_report import widths


def order(timed):
    prefix = "cycle-ttl" if timed else "cycle"
    return [f"{prefix}-{keys}-{arm}" for keys in (6600, 7780)
            for arm in ("single-1", "packed-1", "packed-2", "single-2")]


def paired_order():
    # Match the order of the independently built revisions in cycle_pair.sh.
    base, timed = order(False)[4:], order(True)[4:]
    return [case for i, pair in enumerate(zip(base, timed))
            for case in (pair if i < 2 else reversed(pair))]


def pulse_order(pilot=False, paired=False):
    arms = ("plain", "spaced", "burst", "yield", "paced")
    if paired:
        arms = tuple(arm+"pair" for arm in arms[1:])
    elif not pilot:
        arms += ("solo",)
    return [f"cycle-dpulse{arm}-7820-packed-{i}" for i in (1, 2)
            for arm in (arms if i == 1 else reversed(arms))]


def width_order():
    # Keep eight copies of the same sequence, in four pairs as before.
    arms = ("burst4", "burst7", "paced7", "paced4")
    return [f"cycle-dpulse{arm}-7820-packed-{i}" for i in (1, 2)
            for arm in (arms if i == 1 else reversed(arms))]


def reuse_order():
    # Hold page pacing fixed in both the paired bursts and the no-delay controls.
    arms = ("plainread4", "plainreuse4", "plainreuse7", "plainread7",
            "pacedread7", "pacedreuse7", "pacedreuse4", "pacedread4")
    return [f"cycle-dpulse{arm}-7820-packed-{i}" for i in (1, 2)
            for arm in (arms if i == 1 else reversed(arms))]


def class_order():
    # Keep delay count and requested hold time constant across writer classes.
    arms = ("plainroles4", "allroles4", "setroles4", "cleanroles4",
            "cleanroles7", "setroles7", "allroles7", "plainroles7")
    return [f"cycle-dpulse{arm}-7820-packed-{i}" for i in (1, 2)
            for arm in (arms if i == 1 else reversed(arms))]


def timeline_order():
    # Keep four-extent cleanup and grouping fixed. Replay the two paired
    # layouts from the rotation comparison and both earlier SSD captures.
    sources = (0, 5, 6, 7, 8, 9, 10)
    return [f"cycle-dpulsetime{run}w4-7820-packed-{i}" for i in (1, 2)
            for run in (sources if i == 1 else reversed(sources))]


def pulse_cases():
    return pulse_order() + pulse_order(paired=True) + width_order() + reuse_order() + class_order() + timeline_order()


def sector_order():
    return [f"cycle-{mode}-7820-packed-{i}" for mode, i in
            (("pages", 1), ("sectors", 1), ("sectors", 2), ("pages", 2))]


def reply_order(light=False):
    prefix = "cycle-light" if light else "cycle-send"
    return [f"{prefix}{enabled}-7820-packed-{rep}" for rep, enabled in ((1, 0), (1, 1), (2, 1), (2, 0))]


def live_order():
    return [f"cycle-live-7820-{arm}" for arm in ("single-1", "packed-1", "packed-2", "single-2")]


PARTIAL = (64, 124, 124, 64)
CACHES = (0, 128, 128, 0, 128, 0, 0, 128)
ROTATIONS = (2, 512, 512, 2, 512, 2, 2, 512)
DUTIES = (0, 33, 33, 0, 33, 0, 0, 33)
PROBE_ORDER = (0, 1, 1, 0, 1, 0, 0, 1)


def wire_order(suite="wire"):
    if suite == "pcie-slots":
        # Each four-minute block contains all four settings. Reverse
        # both paired comparisons over the second block.
        return [f"cycle-nativeinlineslots{i%2}cache{size}-16000-mtls-58000-packed-{i//4+1}"
                for i, size in enumerate(CACHES)]
    if suite == "pcie-partial":
        return [f"cycle-nativeinlinepartial{size}plain-16000-mtls-58000-packed-{i//2+1}"
                for i, size in enumerate(PARTIAL)]
    paired = {"pcie-rotation": ("rotate", ROTATIONS), "pcie-cache": ("cache", CACHES),
              "pcie-duty": ("duty", DUTIES), "pcie-ahead": ("ahead", PROBE_ORDER),
              "pcie-source": ("source", PROBE_ORDER)}
    if suite in paired:
        kind, sizes = paired[suite]
        return [f"cycle-nativeinline{kind}{size}{mode}-16000-mtls-58000-packed-{i//4+1}"
                for i, size in enumerate(sizes)
                for mode in ["trace" if i % 4 < 2 else "plain"]]
    if suite == "pcie-commands":
        return [f"cycle-nativeinlinewrite{arm}-16000-mtls-58000-packed-{rep}"
                for rep, arm in [(1, "trace"), (1, "plain"), (2, "plain"), (2, "trace")]]
    if suite == "pcie-maintenance":
        arms = ("trace", "plain", "pace", "pacetrace")
        return [f"cycle-nativeinlinemaint{arm}-16000-mtls-58000-packed-{rep}"
                for rep in (1, 2) for arm in (arms if rep == 1 else reversed(arms))]
    if suite == "pcie-minute":
        return ["cycle-nativeinlineminute-16000-mtls-58000-packed-1"]
    if suite in ("pcie-space", "pcie-sockets"):
        arms = (("near", "wide", "widetrace", "neartrace") if suite == "pcie-space"
                else ("near20", "near60", "wide60", "wide20"))
        return [f"cycle-nativeinline{arm}-16000-mtls-58000-packed-{rep}"
                for rep in (1, 2) for arm in (arms if rep == 1 else reversed(arms))]
    if suite in ("handoff", "pcie"):
        modes = ("inlinehold", "workerhold", "workerjoin", "inlinejoin")
        keys = 58000 if suite == "pcie" else 7820
        return [f"cycle-native{mode}-16000-mtls-{keys}-packed-{rep}"
                for rep in (1, 2) for mode in (modes if rep == 1 else reversed(modes))]
    if suite == "burst":
        return [f"cycle-nativeburst-16000-mtls-7820-packed-{rep}" for rep in (1, 2)]
    if suite == "turnover":
        paths = (("hold", "mtls"), ("hold", "peer"), ("join", "peer"), ("join", "mtls"))
        return [f"cycle-turn{policy}-16000-{route}-7820-packed-{rep}"
                for rep in (1, 2) for policy, route in (paths if rep == 1 else reversed(paths))]
    if suite == "admission":
        return [f"cycle-native{policy}-16000-mtls-7820-packed-{rep}"
                for policy, rep in (("hold", 1), ("join", 1), ("join", 2), ("hold", 2))]
    if suite in MULTI:
        return [f"cycle-multidrive-16000-mtls-300000-packed-{MULTI.index(suite)+1}"]
    if suite in ("native", "nativecheck"):
        return [f"cycle-{suite}-16000-mtls-7820-packed-1",
                f"cycle-{suite}poll1-16000-peer-7820-packed-1"]
    if suite == "pulse":
        return [f"cycle-pulse{mode}1-16000-peer-7820-packed-1" for mode in ("wait", "poll")]
    if suite == "stream":
        return [f"cycle-stream{mode}1-16000-peer-7820-packed-1" for mode in ("poll", "wait")]
    if suite in ("proxy", "clock"):
        modes = (("wait1", "poll1", "wait2", "poll2") if suite == "proxy"
                 else ("clockwait1", "clockpoll1"))
        return [f"cycle-{mode}-16000-peer-7820-packed-{rep}"
                for rep in (1, 2) for mode in (modes if rep == 1 else reversed(modes))]
    if suite in ("minute", "gaps"):
        return [f"cycle-{suite}-16000-{route}-7820-packed-{rep}"
                for rep in (1, 2) for route in (("direct", "peer") if rep == 1 else ("peer", "direct"))]
    check(suite == "wire", "unknown wire suite")
    routes = ("direct", "proxy", "tls", "peer")
    return [f"cycle-wire-{rate}-{route}-7820-packed-{rep}"
            for rate in (4500, 16000) for rep in (1, 2)
            for route in (routes if rep == 1 else reversed(routes))]


TARGET_WATCHED = ("targetwatch", "reportcpu")
OWNER_WATCHED = ("ownerwatch", *TARGET_WATCHED)
MULTI = ("multidrive", *OWNER_WATCHED)
COMMANDS = ("pcie-commands", "pcie-rotation", "pcie-cache", "pcie-duty", "pcie-ahead", "pcie-source")
MAINTENANCE = ("pcie-maintenance", *COMMANDS, "pcie-partial", "pcie-slots")
SPACE = ("pcie-space", "pcie-sockets", "pcie-minute", *MAINTENANCE)
PCIE = ("pcie", *SPACE)
ADMISSIONS = ("admission", "turnover", "burst", "handoff", *PCIE)
WIRE_MODES = (*ADMISSIONS, "minute", "gaps", "proxy", "clock", "stream", "pulse", "native", "nativecheck", *MULTI)
PROFILED = ("turnover", "proxy", "clock", "stream", "pulse", "native", "nativecheck")
WATCHED = ("pulse", "native", *MULTI)
STREAMING = ("stream", *WATCHED)
WIRE_SUITES = {case: suite for suite in ("wire", *WIRE_MODES) for case in wire_order(suite)}


def space_arm(case):
    """Fixed disjoint reservations, including when a control changes geometry."""
    suite = WIRE_SUITES.get(case)
    check(suite in SPACE, "unknown space trial")
    if suite == "pcie-minute":
        return dict(region="minute-1", slot=25, pages=131072, trace=True, clients=20)
    index = wire_order(suite).index(case) + 1
    if suite == "pcie-slots":
        return dict(region=f"replies-{index}", slot=index+113, pages=131072, clients=20,
                    trace=False, pace=False, rotation=512, cache=CACHES[index-1], reply_slots=(index-1)%2)
    if suite == "pcie-source":
        return dict(region=f"source-{index}", slot=index+105, pages=131072, clients=20,
                    trace="trace" in case, pace=False, rotation=512, duty=0, source=PROBE_ORDER[index-1])
    if suite == "pcie-ahead":
        return dict(region=f"ahead-{index}", slot=index+97, pages=131072, clients=20,
                    trace="trace" in case, pace=False, rotation=512, duty=0, ahead=PROBE_ORDER[index-1])
    if suite == "pcie-duty":
        return dict(region=f"duty-{index}", slot=index+89, pages=131072, clients=20,
                    trace="trace" in case, pace=False, rotation=512, duty=DUTIES[index-1])
    if suite == "pcie-partial":
        return dict(region=f"partial-{index}", slot=index+69, pages=131072, clients=20,
                    trace=False, pace=False, rotation=512, cache=PARTIAL[index-1])
    if suite == "pcie-cache":
        return dict(region=f"cache-{index}", slot=index+61, pages=131072, clients=20,
                    trace="trace" in case, pace=False, rotation=512, cache=CACHES[index-1])
    if suite == "pcie-rotation":
        return dict(region=f"rotate-{index}", slot=index+53, pages=131072, clients=20,
                    trace="trace" in case, pace=False, rotation=ROTATIONS[index-1])
    if suite == "pcie-commands":
        return dict(region=f"write-{index}", slot=index+33, pages=131072, clients=20,
                    trace="trace" in case, pace=False)
    if suite == "pcie-maintenance":
        return dict(region=f"maint-{index}", slot=index+25, pages=131072, clients=20,
                    trace="trace" in case, pace="pace" in case)
    arm = "wide" if "wide" in case else "near"
    sockets = suite == "pcie-sockets"
    prefix = "split-" if sockets else ""
    return dict(region=f"{prefix}{arm}-{index}", slot=index + (16 if sockets else 8),
                pages=524288 if arm == "wide" else 131072, trace="trace" in case,
                clients=60 if case.split("-")[1].endswith("60") else 20)


def proxy_mode(case):
    if WIRE_SUITES[case] == "turnover":
        return "poll1"
    return case.split("-")[1].removeprefix(WIRE_SUITES[case])


def wire_arguments(cli):
    mode = cli.add_mutually_exclusive_group()
    cli.set_defaults(suite="wire")
    for suite in WIRE_MODES:
        mode.add_argument("--" + suite, dest="suite", action="store_const", const=suite)


def compare_order():
    arms = ("7780-single", "7780-packed", "7820-packed", "7820-single")
    return [f"cycle-trace-compare-{arm}-{run}"
            for run in (1, 2) for arm in (arms if run == 1 else reversed(arms))]


def mget_order():
    return [f"cycle-native{kind}array-16000-mtls-7820-packed-{rep}"
            for kind, rep in (("inline", 1), ("async", 1), ("async", 2), ("inline", 2),
                              ("async", 3), ("inline", 3), ("inline", 4), ("async", 4))]


def matched_mget_order():
    modes = ("asyncarrayplain", "inlinearrayplain", "inlinearraywatch", "asyncarraywatch")
    return [f"cycle-native{mode}-16000-mtls-7820-packed-{rep}"
            for rep in (1, 2) for mode in (modes if rep == 1 else reversed(modes))]


def paired_mget_order():
    return [f"cycle-native{kind}arraypaired-16000-mtls-7820-packed-{rep}"
            for kind, rep in (("inline", 1), ("async", 1), ("async", 2), ("inline", 2))]


def array_sector_order():
    return [f"cycle-nativeasyncarray{mode}-16000-mtls-7820-packed-{rep}"
            for mode,rep in (("pages",1),("sectors",1),("sectors",2),("pages",2))]


def independent_order():
    return [f"cycle-native{policy}-16000-mtls-7820-packed-{rep}"
            for policy, rep in (("fifo", 1), ("independent", 1), ("independent", 2), ("fifo", 2))]


def publish_order(delay=False):
    suffix = "delay" if delay else ""
    return [f"cycle-native{kind}{suffix}-16000-mtls-7820-packed-{rep}"
            for kind, rep in (("drainwrite", 1), ("publish", 1), ("publish", 2), ("drainwrite", 2))]


def probe_queue_order(delay=False):
    suffix = "delay" if delay else ""
    return [f"cycle-native{kind}{suffix}-16000-mtls-7820-packed-{rep}"
            for kind, rep in (("postcheck", 1), ("duringcheck", 1), ("duringcheck", 2), ("postcheck", 2))]


def overwrite_order(delay=False):
    suffix = "delay" if delay else ""
    return [f"cycle-native{kind}{suffix}-16000-mtls-7820-packed-{rep}"
            for kind, rep in (("diskkey", 1), ("hotkey", 1), ("hotkey", 2), ("diskkey", 2))]


def early_probe_order(delay=False):
    suffix = "delay" if delay else ""
    return [f"cycle-native{kind}{suffix}-16000-mtls-7820-packed-{rep}"
            for kind, rep in (("drain", 1), ("early", 1), ("early", 2), ("drain", 2))]


def group_probe_order():
    return [f"cycle-native{kind}-16000-mtls-7820-packed-{rep}"
            for kind, rep in (("serial", 1), ("parallel", 1), ("parallel", 2), ("serial", 2))]


def trace_order():
    modes = ("base", "probe", "space", "both")
    return [f"cycle-trace-{mode}-7780-single-{run}"
            for run in (1, 2) for mode in (modes if run == 1 else reversed(modes))]


def outcomes(row):
    hit, miss = row["GET_HIT"], row["GET_MISS"]
    c = row["CHURN"]
    check(hit["samples"] + miss["samples"] == row["GET"]["samples"] and
          0 <= miss["samples"] <= c["ttl_reads"] <= c["updated_reads"] and
          0 <= c["uncertain"] <= c["ttl_reads"] and
          max(hit["max_ns"], miss["max_ns"]) == row["GET"]["max_ns"], "hit and miss counts")
    for kind in ("GET_HIT", "GET_MISS"):
        g, t = row[kind], row[kind + "_SUM"]
        check(0 <= g["p50_ns"] <= g["p99_ns"] <= g["p999_ns"] <= g["p9999_ns"] <= g["max_ns"]
              and 0 <= max(g["dispatch_p99_ns"], g["rtt_p99_ns"]) <= g["p99_ns"]
              and min(t.values()) >= 0 and t["dispatch_ns"] + t["rtt_ns"] == t["elapsed_ns"]
              and 0 <= t["elapsed_ns"] <= g["samples"] * g["max_ns"], "outcome latency")
    for field, t in row["GET_SUM"].items():
        check(row["GET_HIT_SUM"][field] + row["GET_MISS_SUM"][field] == t, "latency totals")


def verify_drives(row, events):
    m = row["info"]
    counts = row["controller_bytes"]
    check(row["reopen_ns"] > 0 and row["verified_by_owner"] == [e["initial"] for e in events]
          and len(counts) == 4, "controller recovery")
    # A commit per preloaded record and one setup page per drive.
    # INFO precedes SIGKILL, so a last maintenance pass can add writes.
    check(all(size % 4096 == 0 and size // 4096 >= 1 + e["initial"] + e["pages"]
              for size, e in zip(counts, events)) and sum(counts) >= m["pages_written"] * 4096,
          "per-drive writes")


def response_control(data):
    check(data["seconds"] == 10, "response control duration")
    counts = [0]*3
    for i, write in stream(58000, 160000):
        if not write:
            counts[width(i)] += 1
    late = 0
    for i, (_, size) in enumerate(SIZES):
        prefix = f"{size}_"
        check(data[prefix+"samples"] == counts[i] and
              0 <= data[prefix+"late"] <= counts[i] and
              data[prefix+"p99_ns"] >= data[prefix+"rtt_p99_ns"] > 0, "response size schedule")
        late += data[prefix+"late"]
    check(sum(counts) == data["samples"] == 136000 and data["late"] == late and
          data["p99_ns"] >= data["rtt_p99_ns"] > 0, "response control totals")


def validate(row, *, local_maintenance=False, ring_cache=False):
    timed = row["case"].startswith("cycle-ttl-")
    traced = row["case"] in trace_order() + compare_order()
    early = row["case"] in early_probe_order() + early_probe_order(True)
    overwrite = row["case"] in overwrite_order() + overwrite_order(True)
    publish = row["case"] in publish_order() + publish_order(True)
    queued_probe = publish or row["case"] in probe_queue_order() + probe_queue_order(True)
    grouped = early or overwrite or queued_probe or row["case"] in group_probe_order()
    suite = "group-probes" if grouped else WIRE_SUITES.get(row["case"])
    if row["case"] in independent_order():
        suite = "independent"
    array_sectors = row["case"] in array_sector_order()
    if array_sectors or row["case"] in mget_order() + matched_mget_order() + paired_mget_order():
        suite = "arrays"
    if local_maintenance:
        check(suite == "pcie-minute" and row["fixture"] == "file-nvme-tcp", "local maintenance fixture")
    gaps = suite == "gaps" or (local_maintenance and "poll_gaps" in row["plan"])
    sector = row["case"] in sector_order()
    minute = sector or suite in ("minute", "gaps", "proxy", "group-probes", "independent", *ADMISSIONS)
    wire = suite is not None
    pulse = row["case"] in pulse_cases()
    pass_mode = reply_pass.CASES.get(row["case"])
    light = row["case"] in reply_order(True) or row["case"] in reply_pass.LIGHT
    replies = light or row["case"] in reply_order() or pass_mode is not None
    live = sector or pulse or replies or row["case"] in live_order() or wire
    rate = int(row["case"].split("-")[2]) if wire else 4000 if light else 16000
    check(traced or live or row["case"] in order(timed), "unknown trial")
    seconds = 300 if suite in STREAMING else 60 if minute else 6 if traced or (live and not pulse) else 12
    control = space_arm(row["case"]) if suite in SPACE else None
    clients = control["clients"] if control else 20
    if suite in MAINTENANCE:
        gaps = control["trace"]
    if suite == "pcie-space" and control["trace"]:
        seconds = 16
    if suite == "arrays":
        seconds = 12
    label, keys, policy, _ = row["case"].rsplit("-", 3)
    n, pack = int(keys), policy == "packed"
    flags = {"poll_gaps": 1} if gaps else {}
    streaming = suite in STREAMING or suite == "pcie-sockets"
    check(("STREAM" in row) == streaming, "unexpected stream mode")
    check(("WATCH" in row) == (suite in WATCHED), "unexpected observer mode")
    if suite in WATCHED:
        flags["watch_cpu"] = 7
    if suite == "reportcpu":
        flags["report_cpu"] = 5
    if streaming:
        flags["stream_slots"] = 16384
        peaks = [w["peak_kib"] for w in row["windows"]]
        check(0 < row["STREAM"]["peak_per_lane"] <= flags["stream_slots"] and
              len(peaks) == seconds and min(peaks) > 0 and peaks == sorted(peaks),
              "stream queue or resident memory")
    if clients != 20:
        flags["key_lanes"] = 20
    check(row["plan"] == dict(keys=n, clients=clients, rate=rate, seconds=seconds, windows=1, poll_workers=2,
                              mixed_records=1, write_keys=n, max_value_bytes=8192, max_key_bytes=256,
                              capacity=1, churn_ms=100, **flags) and row["checked"] == n and
          ("start_ns" not in row if wire else row["start_ns"] > 0) and
          min(row[k] for k in ("ticks", "hz", "client_cpu_ns")) > 0 and
          row["elapsed_ns"] >= seconds*10**9 + row["LOAD"]["drain_ns"], "benchmark setup")
    m = row["info"]
    expected = dict(durability="durable", shards=4, ring=1, cache_mib=0, nvme_namespace_pages=16384,
                    nvme_shard_pages=4096, reactor_inbox_depth=0, read_depth=8, async_writes=1,
                    async_probes=1, async_reclaim=1, coalesce_reclaim=1, scale_reclaim=1,
                    pack_reclaim=int(pack), group_sets=8, pace_groups=1, queued_commit_gets=1,
                    work_budgets=1, adaptive_wake=1, poll_us=250, rotate_accept=1, expiry_budget=8,
                    async_expiry=1, ring_start_pct=93, rejected_commands=0)
    check(("reply_pass" in row) == ("reopened_trace" in row) == bool(pass_mode), "reply trace identity")
    if pass_mode:
        expected.update(native_mtls=1)
        reply_pass.validate_pass(row, pass_mode)
    if replies:
        expected["early_replies"] = int(pass_mode in ("early", "send") if pass_mode else label.endswith("1"))
        check(row["reopened_early_replies"] == 0, "early sends enabled during recovery")
    if pulse:
        reuse = row["case"] in reuse_order()
        if reuse:
            expected.update(reuse_reclaim_reads=int("reuse" in label))
        roles = row["case"] in class_order() + timeline_order()
        if reuse or roles or row["case"] in width_order():
            expected.update(wide_reclaim=int(label.endswith("7")))
        if label == "cycle-dpulsesolo":
            expected.update(group_sets=1, pace_groups=0)
        expected.update(yield_reclaim=int(label.startswith("cycle-dpulseyield")),
                        pace_reclaim=int(reuse or (roles and label.endswith("7")) or
                                         label.startswith("cycle-dpulsepaced")))
    if sector or array_sectors:
        trim = label == "cycle-sectors" or label.startswith("cycle-nativeasyncarraysectors-")
        expected.update(sector_gets=int(trim), share_gets=0)
        check(row["reopened_sector_gets"] == 0, "sector reads enabled on recovery")
    scratch_fields = {"scratch_slot", "scratch_device_pages", "scratch_pcie"}
    slot_test = suite == "pcie-slots"
    cache = slot_test or suite in ("pcie-cache", "pcie-partial") or (local_maintenance and "cache_trial" in row)
    check(("reply_slots" in m) == ("reopened_reply_slots" in row) == slot_test, "reply mode identity")
    if slot_test:
        expected.update(reply_slots=control["reply_slots"], reuse_replies=0, early_replies=0)
        check(row["reopened_reply_slots"] == 0 and not gaps, "wrong slot recovery or timing mode")
    check(("cache_trial" in row) == ("reopened_cache_mib" in row) == cache, "cache trial identity")
    ahead = suite == "pcie-ahead"
    source = suite == "pcie-source"
    duty = suite == "pcie-duty" or ahead or source
    if source:
        expected.update(coalesce_reclaim_reads=control["source"], reclaim_probes=0)
    check(("reclaim_probes" in m) == (ahead or source), "unexpected reclaim probe mode")
    if ahead:
        expected.update(reclaim_probes=control["ahead"])
    check(("reclaim_duty_pct" in m) == duty, "unexpected duty control")
    check(("SIZ" in row) == (cache and not slot_test) and not (cache and "rotation_trial" in row) and
          ("rotation_trial" in row or cache or duty) == ("scratch_descriptor_pages" in m), "missing control identity")
    if "publication_trace" in row:
        check(row["publication_trace"] == 1 and gaps and suite in SPACE, "invalid publication recording")
    if "worker_gaps" in row:
        check(row["worker_gaps"] == 1 and row.get("socket_trace") == "tls", "unexpected worker timing")
    if "socket_trace" in row:
        check(local_maintenance and cache and row["cache_trial"] in (2, 5) and gaps and
              row["socket_trace"] in ("tls", "poll"), "invalid socket trace")
    check(("ring_cache" in m) == ring_cache and
          (not ring_cache or (local_maintenance and cache and not gaps and m["ring_cache"] == 1 and
                              row["cache_trial"] in range(9, 13))), "unexpected ring cache")
    if cache:
        if not slot_test:
            response_control(row["SIZ"])
        trial = row["cache_trial"]
        check(type(trial) is int and trial in range(1, 13) and row["reopened_cache_mib"] == 0 and
              ((not gaps or trial in (2, 5) or trial > len(CACHES)) if local_maintenance
               else control["slot"] == trial + (113 if slot_test else 61)),
              "cache schedule")
        partial = trial > len(CACHES)
        expected.update(cache_mib=4*(CACHES+PARTIAL)[trial-1], scratch_descriptor_pages=512)
        hits, misses, reads = (m["trial_"+k] for k in ("cache_page_hits", "cache_page_misses", "pages_read"))
        if partial and ring_cache:
            check(hits > 0 and misses == reads >= 0, "ring cache activity")
        elif partial:
            check(min(hits, misses, reads) > 0, "partial cache needs both hits and reads")
        elif expected["cache_mib"]:
            check(hits >= row["GET_HIT"]["samples"] and misses == reads == 0, "resident cache evidence")
        else:
            check(hits == misses == 0 and reads >= row["GET_HIT"]["samples"], "uncached evidence")
    if duty:
        expected.update(reclaim_duty_pct=control["duty"], reclaim_pause_us=0, scratch_descriptor_pages=512)
        check(row.get("cold_reopen") == 1 and bool(row.get("publication_trace")) == gaps,
              "missing duty comparison evidence")
    if suite == "pcie-rotation":
        check(row.get("rotation_trial") == control["slot"]-53, "missing rotation schedule")
        expected["scratch_descriptor_pages"] = control["rotation"]
    elif "rotation_trial" in row:
        check(local_maintenance, "unexpected rotation")
    if local_maintenance:
        expected.update(nvme_namespace_pages=131072, nvme_shard_pages=32768, scratch_pcie=0,
                        scratch_slot=1, scratch_device_pages=262144)
        if cache:
            expected.update(scratch_slot=61+trial, scratch_device_pages=160*262144, pace_reclaim=0)
        if "rotation_trial" in row:
            trial = row["rotation_trial"]
            check(type(trial) is int and trial in range(1, 9) and (not gaps or "publication_trace" in row),
                  "rotation schedule")
            expected.update(scratch_slot=53+trial, scratch_device_pages=128*262144, pace_reclaim=0,
                            scratch_descriptor_pages=ROTATIONS[trial-1])
        check("rebind_ns" not in row and row["reopen_ns"] > 0 and
              row["verified_by_owner"] == [layout(n).count(i) for i in range(4)],
              "local restart coverage")
    elif suite in PCIE:
        pages = control["pages"] if control else 131072
        expected.update(nvme_namespace_pages=pages, nvme_shard_pages=pages//4, scratch_pcie=1,
                        scratch_slot=control["slot"] if control else wire_order(suite).index(row["case"])+1)
        if suite in MAINTENANCE:
            expected["pace_reclaim"] = int(control["pace"])
        regions = {"pcie": 9, "pcie-space": 48, "pcie-sockets": 80, "pcie-minute": 81,
                   "pcie-maintenance": 113, "pcie-commands": 129, "pcie-rotation": 226, "pcie-cache": 258,
                   "pcie-partial": 274, "pcie-duty": 370, "pcie-ahead": 402, "pcie-source": 434,
                   "pcie-slots": 466}[suite]
        check(m["scratch_device_pages"] >= regions*131072 and row.get("rebind_ns", 0) > 0
              and row["reopen_ns"] > 0
              and row["verified_by_owner"] == [layout(n).count(i) for i in range(4)],
              "scratch geometry or restart coverage")
    else:
        check(scratch_fields.isdisjoint(m), "unexpected scratch target")
    if suite in MULTI:
        expected.update(nvme_namespace_pages=262144, nvme_shard_pages=262144, nvme_set_members=4,
                        nvme_set_pages=1048576, native_mtls=1)
    if suite == "arrays":
        expected.update(native_mtls=1, async_mget=int(label.startswith("cycle-nativeasyncarray")))
        # The archived inline label selected the handshake experiment by prefix.
        # Its async counterpart used the default limit. Do not mix the series.
        if array_sectors or row["case"] in matched_mget_order() + paired_mget_order() or not expected["async_mget"]:
            expected.update(mtls_pending_limit=32, mtls_pending=0, mtls_limit_refused=0,
                            mtls_abandoned=0, mtls_handshakes=22, mtls_authenticated=22)
        else:
            check(not any(k.startswith("mtls_") for k in m), "unexpected legacy admission data")
    if suite == "independent":
        expected.update(native_mtls=1, group_probes=0, async_mget=0, mtls_pending_limit=32,
                        mtls_pending=0, mtls_limit_refused=0, mtls_abandoned=0,
                        mtls_handshakes=21, mtls_authenticated=21,
                        independent_gets=int(label.startswith("cycle-nativeindependent-")))
    if queued_probe:
        enabled = publish or label.startswith("cycle-nativeduringcheck")
        if publish:
            expected.update(publish_during_gets=int(label.startswith("cycle-nativepublish")))
        expected.update(queued_probe_gets=int(enabled), early_probes=0, overwrite_cache_mib=0,
                        maintenance_gets=0, independent_gets=0)
        check(row.get("schedule_ns", 0) > 0, "missing probe queue schedule")
    if overwrite:
        enabled = label.startswith("cycle-nativehotkey")
        expected.update(overwrite_cache_mib=int(enabled), early_probes=0)
        check(("schedule_ns" in row) == (row["case"] in overwrite_order(True))
              and m["overwrite_cache_bytes"] == (2560 * 272 if enabled else 0),
              "wrong overwrite cache setup")
    if early:
        expected.update(early_probes=int(label.startswith("cycle-nativeearly")))
        check(("schedule_ns" in row) == (row["case"] in early_probe_order(True)),
              "wrong controlled read schedule")
    if suite == "group-probes":
        expected.update(native_mtls=1, group_probes=int(label.startswith("cycle-nativeparallel-")))
    if suite in ("native", "nativecheck", *ADMISSIONS):
        expected["native_mtls"] = int(label.endswith("-mtls"))
    if traced or live:
        mode = label.removeprefix("cycle-trace-")
        expected.update(ttl_probes=int(mode in ("probe", "both")),
                        ttl_reclaim=int(mode in ("space", "both")))
    check(all(m[k] == v for k, v in expected.items()), "server settings")
    owners = m["owners"]
    check([o["cpu"] for o in owners] == [2, 4, 6, 8], "owner layout")
    if slot_test:
        # One authenticated preload connection and twenty timed connections.
        check(sum(o["accepted"] for o in owners) == 21 and
              all(o["reply_slots"] == o["accepted"]*m["reply_slots"] for o in owners),
              "expected one slot per forwarding connection")
    check_replies(row, m, row["GET"]["samples"], rate * 17 // 20 * seconds, rate * seconds)
    windows(row)
    check(all(w["gets"] == rate * 17 // 20 for w in row["windows"]) and
          all(sum(w[k] for w in row["windows"]) == row["DISPATCH"][k]
              for k in ("blocked_ns", "other_ns")), "window mix or scheduling")
    widths(row)
    outcomes(row)
    events, _, digest = replay(row)
    check(events == row["model"] and digest == row["digest"], "reconstructed versions")
    if suite in MULTI:
        verify_drives(row, events)
    ttl_refusals = [0] * len(owners)
    for k in row["REFUSED_SLOTS"]:
        slot = int(k[1:])
        if expires(slot + 1):
            ttl_refusals[layout(n)[key_id(slot, n)]] += 1
    for e, o, refused_px in zip(events, owners, ttl_refusals):
        if sector or array_sectors:
            for field in ("get_sector_bytes", "trimmed_gets", "get_bytes_saved"):
                check((field in o) == bool(expected["sector_gets"]), "sector counter coverage")
            if expected["sector_gets"]:
                trimmed, saved = o["trimmed_gets"], o["get_bytes_saved"]
                check(o["get_sector_bytes"] == 512 and 0 < trimmed <= o["async_gets"] and
                      saved % 512 == 0 and trimmed * 512 <= saved <= trimmed * (12288 - 512),
                      "sector activity")
        if publish:
            for field in ("overlap_publications", "overlap_readers"):
                check((field in o) == bool(m["publish_during_gets"]), "unexpected publication counters")
            if m["publish_during_gets"]:
                groups, reads = o["overlap_publications"], o["overlap_readers"]
                check(0 < groups <= min(o["async_commits"], o["probe_reads"])
                      and groups <= reads <= min(o["gets_during_probe"], groups*(m["read_depth"]-1)),
                      "inconsistent overlap counts")
        if queued_probe:
            for k in ("ring_queued_probe_gets", "ring_queued_probe_reads"):
                check((k in o) == enabled, "unexpected queued probe counter")
            check(0 < o["gets_during_probe"] <= min(o["async_gets"], o["probe_reads"]*(m["read_depth"]-1)),
                  "invalid GETs during probes")
            if enabled:
                resumed = o["ring_queued_probe_gets"]
                reads = o["ring_queued_probe_reads"]
                check(0 < reads <= min(resumed, o["gets_during_probe"]) and
                      resumed <= min(e["reads"], o["probe_reads"]*(m["read_depth"]-1)) and
                      resumed-reads <= e["reads"]-o["async_gets"], "invalid queued probe GETs")
        if overwrite:
            hits = o["overwrite_hits"]
            check(type(hits) is int and 0 <= hits <= e["writes"]
                  and (hits > 0) == enabled and hits + o["probe_reads"] <= e["writes"] + e["errors"],
                  "inconsistent overwrite counts")
        if source:
            reads = o["ring_async_reads"]
            saved = o["ring_async_reads_saved"]
            sources = reads+saved
            source_pages = o["ring_reclaim_read_pages"]
            check(all(type(n) is int for n in (reads, saved, source_pages)) and
                  0 < reads <= sources <= 4*reads and sources <= source_pages <= 3*sources and
                  (saved > 0) == bool(control["source"]) and not o["ring_reclaim_reused_pages"],
                  "invalid cleaner source accounting")
        if ahead:
            fields = ("reclaim_probe_reads", "reclaim_probe_ready")
            check(all((k in o) == bool(control["ahead"]) for k in fields), "reclaim probe counters")
            if control["ahead"]:
                reads, ready = (o[k] for k in fields)
                check(0 <= ready <= reads <= min(o["ring_async_commits"], o["probe_reads"]) and
                      reads > 0, "reclaim probe bounds")
        if duty:
            check(3 <= o["ring_min_free_pages"] < 32768 and o["ring_retired_pages"] > 0 and
                  o["ring_relocated_pages"] <= o["ring_retired_pages"], "cleaner reserve or progress")
            fields = ("ring_reclaim_growth", "ring_reclaim_timer", "ring_reclaim_pressure")
            check(all((k in o) == bool(control["duty"]) for k in fields), "cleaner timer coverage")
            if control["duty"]:
                growth, timer, pressure = (o[k] for k in fields)
                # The first automatic slice starts without a predecessor.
                # A start can race the final INFO sample before process loss.
                check(growth == 0 and timer >= 0 and pressure >= 0 and
                      timer + pressure in (o["ring_async_commits"]-1, o["ring_async_commits"]),
                      "cleaner timer accounting")
        check(("ttl_probe_reads" in o) == (timed or traced or live), "wrong probe coverage")
        if live:
            runs, peak = o["ring_extra_runs"], o["ring_extra_max_ns"]
            slow, ns = o["ring_extra_ge_250us"], o["ring_extra_ns"]
            check(slow <= runs <= o["ring_extra_slices"] <= 16 * runs and
                  o["ring_limit_hits"] <= runs and
                  (peak >= 250000) == bool(slow) and 250000 * slow <= ns and
                  peak <= ns <= peak * runs, "extra slice duration accounting")
        if (traced or live) and not m["ttl_probes"]:
            check(o["ttl_probe_reads"] == 0, "inactive TTL probe")
        elif timed or traced:
            check(0 < o["ttl_probe_reads"] <= min(o["probe_reads"], e["ttl"] + refused_px),
                  "expiring probe count")
        # A resident read during reclamation increments both cached_gets
        # and ring_inline_gets. Never add those overlapping populations.
        expiry_sources = o["expiry_reads"]
        if cache:
            check(all((field in o) == bool(m["cache_mib"]) for field in
                      ("cached_gets", "unplanned_gets", "cached_expiry_sources")), "cache owner metrics")
            if m["cache_mib"]:
                expiry_sources += o["cached_expiry_sources"]
                check(o["cached_gets"] > 0 and
                      o["async_gets"] + o["cached_gets"] + o["unplanned_gets"] == e["reads"],
                      "cached owner reads")
                if partial and ring_cache:
                    check(o["async_gets"] + o["expiry_reads"] + o["ring_async_reads"] +
                          o["probe_reads"] <= reads, "unexpected ring cache reads")
                elif partial:
                    check(o["async_gets"] > 0, "partial cache served no GETs from SSD")
                else:
                    check(o["async_gets"] == o["expiry_reads"] == o["ring_async_reads"] == 0,
                          "resident owner reads")
        check(min(o.values()) >= 0 and
              o["ring_scaled_slices"] <= o["ring_early_slices"] <= o["ring_extra_slices"] and
              o["storage_refusals"] == e["errors"] and o["key_limit_refusals"] == 0 and
              e["initial"] - e["expired"] <= o["keys"] <= e["initial"] and
              o["async_commits"] + o["joined_sets"] == e["initial"] + e["writes"] and
              o["async_gets"] + o["ring_inline_gets"] <= e["reads"] and
              # At the space reserve the ring cleaner can retire expired
              # records directly without issuing separate expiry tombstones.
              0 <= o["expiry_commits"] <= min(expiry_sources, e["ttl"]) and
              (o["expiry_commits"] or (o["ring_async_commits"] and o["ring_limit_hits"] and
                                       o["keys"] == e["initial"] - e["expired"])) and
              (o["saved"] > 0) == (pack and not (control and control["pages"] == 524288)), "owner activity")

    def total(k):
        return sum(o[k] for o in owners)

    if replies:
        fields = ("early_local", "early_forwarded", "early_partial", "early_failed")
        for o in owners:
            check(all(type(o[k]) is int and o[k] >= 0 for k in fields), "invalid early send counts")
        attempts = sum(total(k) for k in fields)
        check(total("early_failed") == 0 and attempts <= n+row["CAPACITY"]["offered"] and
              total("early_forwarded") <= total("forwarded") and
              (min(total("early_local"), total("early_forwarded")) > 0 if m["early_replies"]
               else attempts == 0), "wrong early reply activity")
    connections = 22 if suite == "arrays" else clients + 1
    if suite in ADMISSIONS:
        from admission_report import connections as extra_sessions
        connections += extra_sessions(row["case"])
    # Missing keys and values in staged extents can finish without a read plan.
    inline = (total("cached_gets") + total("unplanned_gets") if cache and m["cache_mib"]
              else total("ring_inline_gets"))
    check(total("expiry_commits") > 0 and
          row["GET_HIT"]["samples"] <= total("async_gets") + inline and
          total("accepted") == connections and total("forwarded") == m["reactor_forwarded"] and
          total("keys") == m["keys"] and total("ring_async_commits") == m["checkpoints"] and
          4 + total("async_commits") + total("expiry_commits") + m["checkpoints"] ==
          m["commit_generations"] <= row["reopened"], "publication or read accounting")


def comparison(rows):
    check([r["case"] for r in rows] == paired_order(), "missing or reordered comparison")
    print("| Run | Revision | Refused | Of which PX | GET p99 ms | Dispatch p99 ms | RTT p99 ms | Peak backlog at second boundaries |")
    print("|---|---|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        validate(r)
        run = "-".join(r["case"].split("-")[-2:])
        version = "TTL" if r["case"].startswith("cycle-ttl-") else "Base"
        px = sum(expires(int(k[1:])+1) for k in r["REFUSED_SLOTS"])
        g = r["GET"]
        print(f'| {run} | {version} | {r["CAPACITY"]["refused"]} | {px} | {g["p99_ns"]/1e6:,.3f} | '
              f'{g["dispatch_p99_ns"]/1e6:,.3f} | {g["rtt_p99_ns"]/1e6:,.3f} | '
              f'{max(w["backlog"] for w in r["windows"]):,} |')


def report(rows, timed=False):
    check([r["case"] for r in rows] == order(timed), "missing or reordered trial")
    print("| Keys | Run | Refused | Of which PX | GET p99 µs | GET p99.9 ms | SET p99 µs | Misses | Pages written |")
    print("|---:|---|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        validate(r)
        px = sum(expires(int(k[1:])+1) for k in r["REFUSED_SLOTS"])
        run = "-".join(r["case"].split("-")[-2:])
        print(f'| {r["checked"]:,} | {run} | {r["CAPACITY"]["refused"]} | '
              f'{px} | {r["GET"]["p99_ns"]/1000:.1f} | {r["GET"]["p999_ns"]/1e6:.3f} | '
              f'{r["SET"]["p99_ns"]/1000:.1f} | {r["GET_MISS"]["samples"]:,} | '
              f'{r["info"]["pages_written"]:,} |')


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--collect", type=Path, help="directory with verified trials, emit JSONL")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--timed", action="store_true", help="use trials with asynchronous TTL probes")
    mode.add_argument("--paired", action="store_true", help="use alternating high-fill trials")
    parser.add_argument("--results", type=Path)
    args = parser.parse_args()
    if args.collect:
        for name in (paired_order() if args.paired else order(args.timed)):
            path = args.collect
            if args.paired:
                path = path / ("ttl" if name.startswith("cycle-ttl-") else "base")
            row = json.loads((path/name/"verified").read_text())
            check(row["case"] == name, "wrong case")
            validate(row)
            print(json.dumps(row, separators=(",", ":")))
    else:
        variant = "-pair" if args.paired else "-ttl" if args.timed else ""
        file = f"docker-cycle{variant}.jsonl"
        path = args.results or Path(__file__).resolve().parents[1] / "docs/results" / file
        rows = list(map(json.loads, path.read_text().splitlines()))
        if args.paired:
            comparison(rows)
        else:
            report(rows, args.timed)
