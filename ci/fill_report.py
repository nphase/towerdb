# SPDX-License-Identifier: BUSL-1.1
"""Account for every rejection and every page at two live fill levels."""
import argparse
import json
from pathlib import Path

from durable_report import check

ORDER = [f"fill-{n}-{mix}-{policy}" for n in (1536, 2304) for mix in ("uniform", "hot")
         for policy in ("full-1", "defer-1", "defer-2", "full-2")]


def read(path):
    row = json.loads((path / "result").read_text())
    check(row["case"] == path.name, "wrong case")
    streamed = {}
    watched = row.get("expiry_watch") == 1 and path.name.startswith(
        ("cycle-steps-", "cycle-ends-", "cycle-queueclock-", "cycle-dpulse", "cycle-nativepostcheck", "cycle-nativeduringcheck", "cycle-nativeparallel-", "cycle-nativeserial-"))
    for line in (path / "client").read_text().splitlines():
        key, *parts = line.split()
        if path.name.startswith(("mark-", "span-", "tick-", "pair-", "path-", "resume-", "hold-", "issued-")) and key in ("CLIENT", "LOOPBACK_START"):
            continue
        if path.name.startswith(("watch-", "cycle-", "prefix-reads-", "progress-", "expiry-", "expiry100-", "expirywait-", "expiryio-")) and key == "LOOPBACK_START":
            check("start_ns" not in row and len(parts) == 1, "wrong local clock")
            row["start_ns"] = int(parts[0])
            continue
        if key == "WINDOW" and path.name.startswith(("protect-", "shared-", "sectors512-", "sectors4096-", "steady-", "ramp-", "watch-", "cycle-", "alloc-", "prefix-", "progress-", "expiry-", "expiry100-", "expirywait-", "expiryio-")):
            row.setdefault("windows", []).append({k: int(v) for k, v in (p.split("=") for p in parts)})
            continue
        if key == "SCHEDULE_NS" and (watched or path.name.startswith((
                "cycle-ends-pair-", "cycle-queueclock-", "cycle-pipeline-",
                "cycle-nativeearlydelay-", "cycle-nativedraindelay-", "cycle-nativehotkeydelay-",
                "cycle-nativediskkeydelay-", "cycle-nativepublish", "cycle-nativedrainwrite",
                "cycle-nativepostcheck", "cycle-nativeduringcheck"))):
            check(len(parts) == 1 and "schedule_ns" not in row and int(parts[0]) > 0, "invalid origin")
            row["schedule_ns"] = int(parts[0])
            continue
        if key == "SCHEDULE_NS" and path.name.startswith("cycle-match-"):
            check(len(parts) == 1 and "start_ns" not in row and int(parts[0]) > 0, "invalid origin")
            row["start_ns"] = int(parts[0])
            continue
        if key == "ADMISSION":
            check(path.name.startswith(("cycle-nativejoin-", "cycle-nativehold-", "cycle-turn", "cycle-nativeburst-",
                                       "cycle-nativeinline", "cycle-nativeworker")) and
                  key not in row and len(parts) == 1, "unexpected admission record")
            row[key] = json.loads(parts[0])
            continue
        if key == "WATCH":
            check("watch_cpu" in row["plan"] and key not in row and len(parts) == 1, "unexpected watch")
            row[key] = json.loads(parts[0])
            continue
        if key == "REFUSED_SLOT":
            check(row["plan"].get("stream_slots") and len(parts) == 1 and
                  parts[0].startswith("slot=") and "REFUSED_SLOTS" not in row, "unexpected refusal")
            slot = int(parts[0][5:])
            check(slot >= 0 and f"s{slot}" not in streamed, "duplicate or invalid refusal")
            streamed[f"s{slot}"] = 1
            continue
        if key == "REFUSED_SLOTS" and row["plan"].get("stream_slots"):
            check(not parts and key not in row, "invalid streaming footer")
            row[key] = streamed
            continue
        if path.name.startswith(("cycle-steps-", "cycle-ends-", "cycle-queueclock-")) and key in ("WORKER", "STEP"):
            continue
        if key == "CLIENT" and watched:
            continue
        if key in ("SEGMENT","RECEIVE") and path.name.startswith("cycle-nativeinlinepipe-segments-"):
            continue
        if key == "CLIENT" and path.name.startswith(("cycle-trace-", "cycle-clock", "cycle-pipeline-", "cycle-nativeinlinepipe-", "cycle-replytcp-", "cycle-nativeinlineneartrace-",
                                                    "cycle-nativeinlinewidetrace-", "cycle-nativeinlineminute-",
                                                    "cycle-nativeinlinewritetrace-",
                                                    "cycle-nativeinlinerotate2trace-",
                                                    "cycle-nativeinlinerotate512trace-",
                                                    "cycle-nativeinlinecache0trace-",
                                                    "cycle-nativeinlinecache128trace-",
                                                    "cycle-nativeinlineahead0trace-",
                                                    "cycle-nativeinlineahead1trace-",
                                                    "cycle-nativeinlinesource0trace-",
                                                    "cycle-nativeinlinesource1trace-",
                                                    "cycle-nativeinlineduty0trace-",
                                                    "cycle-nativeinlineduty33trace-",
                                                    "cycle-nativeinlinemainttrace-", "cycle-nativeinlinemaintpacetrace-")):
            continue
        if key == "TIMING" and path.name.startswith("dispatch-"):
            continue
        if key.startswith("keys="):
            parts.insert(0, key)
            key = "plan"
        check(key not in row, "duplicate client record")
        row[key] = {k: int(v) for k, v in (p.split("=") for p in parts)}
    if row.get("plan", {}).get("stream_slots"):
        check("REFUSED_SLOTS" in row and "STREAM" in row and "VERSIONS" in row, "incomplete stream")
    return row


def check_capacity(r, n, mix, peak, gets, *, spin_us=60, poll_workers=0, dispatch=False,
                   schedule=None, hot_keys=128):
    plan = dict(keys=n, value_bytes=8192, clients=16, rate=16000, seconds=12, capacity=1, key_bytes=256)
    if peak:
        plan.update(rate=32000, seconds=6)
    expected_gets = 163122
    if schedule:
        rate, seconds, expected_gets = schedule
        plan.update(rate=rate, seconds=seconds, windows=1)
    offered = plan["rate"] * plan["seconds"]
    if poll_workers:
        plan["poll_workers"] = poll_workers
    if dispatch:
        plan["trace_dispatch"] = 1
    if spin_us != 60:
        plan['spin_us'] = spin_us
    if mix == "hot":
        plan.update(hot_keys=hot_keys, hot_percent=90)
        check(r["GET_HOT"]["samples"] + r["GET_COLD"]["samples"] == expected_gets, "hot sample counts")
    check(r["plan"] == plan and r["checked"] == n, "workload or recovery")
    check(r["ticks"] > 0 and r["hz"] > 0 and r["elapsed_ns"] >= plan["seconds"]*10**9, "process counters")
    return check_replies(r, r["info"], gets, expected_gets, offered)


def check_replies(r, info, gets, expected_gets, offered):
    expected_sets = offered - expected_gets
    c, load = r["CAPACITY"], r["LOAD"]
    rejected, accepted = r["REFUSED"]["samples"], r["SET"]["samples"]
    check(r["status"] == (3 if rejected else 0) and 0 <= c["refused_in_window"] <= rejected ==
          c["refused"] <= expected_sets and accepted + rejected == expected_sets, "refusal counts")
    if "storage_refusals" in info:
        check(info["storage_refusals"] == rejected, "storage refusal counter")
    check(gets == r["GET"]["samples"] == expected_gets and
          load["completed"] == expected_gets + accepted and
          load["completed"] + rejected == c["offered"] == offered and
          0 <= load["in_window"] <= load["completed"] and load["drain_ns"] >= 0 and
          (load["in_window"] + c["refused_in_window"] == offered) == (load["drain_ns"] == 0),
          "arrival totals")
    d = r["DISPATCH"]
    check(min(d.values()) >= 0 and
          d["after_get"] + d["after_set"] <= r["GET"]["samples"] and
          d["blocked_ns"] + d["other_ns"] == r["GET_SUM"]["dispatch_ns"], "GET dispatch totals")
    for k in ("GET", "SET", "REFUSED"):
        m, times = r[k], r[k + "_SUM"]
        check(times["elapsed_ns"] == times["dispatch_ns"] + times["rtt_ns"] and
              min(times.values()) >= 0 and
              0 <= m["p50_ns"] <= m["p99_ns"] <= m["p999_ns"] <= m["max_ns"] and
              bool(m["samples"]) == bool(m["max_ns"]) == bool(times["elapsed_ns"]), "latency")
    return accepted, rejected


def validate(r):
    kind, live, mix, mode, _ = r["case"].split("-")
    n, deferred = int(live), mode == "defer"
    circular = kind in ("size", "gate", "flow", "span", "tick", "fuse", "pair") or (kind in ("ring", "peak") and mode == "fifo")
    overlap = kind in ("span", "tick", "fuse", "pair") or (kind == "flow" and mode == "async")
    if kind in ("flow", "span", "tick", "fuse", "pair"):
        choices = {"span": ("plain", "trace"), "tick": ("wall", "cpu"),
                   "flow": ("sync", "async"), "fuse": ("split", "join"),
                   "pair": ("split", "join")}[kind]
        if kind in ("tick", "fuse", "pair") or "trace_reclaim_cpu" in r["info"]:
            check(r["info"]["trace_reclaim_cpu"] == int(mode in ("trace", "cpu")), "CPU tracing")
        check(mode in choices and r["info"]["ring"] == 1 and
              r["info"]["ring_start_pct"] == 94 and r["info"]["async_reclaim"] == int(overlap)
              and "storage_refusals" in r["info"], "reclamation settings")
    if kind == "gate":
        check(mode in ("75", "94") and r["info"]["ring"] == 1 and
              r["info"]["ring_start_pct"] == int(mode) and
              "storage_refusals" in r["info"], "trigger settings")
    if kind == "size":
        check(mode in ("64m", "32m") and r["info"]["ring"] == 1 and
              "storage_refusals" in r["info"], "size settings")
    if kind in ("ring", "peak"):
        deferred = not circular
        check(r["info"]["ring"] == int(circular) and mode in ("fifo", "bank") and
              r["info"]["checkpoint_step_pct"] == 50 and
              "storage_refusals" in r["info"], "ring settings")
    scanning = kind in ("scan", "mark")
    skip = scanning and mode == "skip"
    if scanning:
        deferred = True
        check(r["info"]["checkpoint_step_pct"] == 50 and
              "storage_refusals" in r["info"], "scan settings")
    if kind == "dest":
        deferred = True
        check(r["info"]["checkpoint_step_pct"] == 50 and
              "storage_refusals" in r["info"], "destination settings")
    if kind == "step":
        deferred = True
        check(r["info"]["checkpoint_step_pct"] == int(mode) and
              "storage_refusals" in r["info"], "step or counter missing")
    info = r["info"]
    gets = info["async_gets"] + info.get("ring_inline_gets", 0)
    accepted, rejected = check_capacity(r, n, mix, kind == "peak", gets)
    check(info["durability"] == "durable" and info["keys"] == n and info["read_depth"] == 8 and
          info["defer_mirrors"] == int(deferred) and info["skip_empty"] == int(skip) and
          info["async_checkpoint"] == int(not circular) and
          all(info[k] == 1 for k in ("async_writes", "work_budgets", "group_sets"))
          and not any(info[k] for k in ("cache_mib", "rejected_commands", "reactor_queue_depth",
                                        "async_probes")), "server settings")
    count, switches = n + accepted, info["checkpoints"]
    check(info["logical_bytes"] == 8468 * count and info["async_commits"] == count and
          count + switches == info["commit_generations"] == r["last_epoch"] - 1 and
          r["reopened"] >= r["last_epoch"], "publication or generation")
    s = {k[11:]: v for k, v in info.items() if k.startswith("checkpoint_")}
    if circular:
        span = 8190 if mode == "32m" or kind in ("gate", "flow", "span", "tick", "fuse", "pair") else 16382
        records, padding = divmod(span, 3)
        check(min(s.values()) >= 0 and s["bank_pages"] == span and
              not any(s[k] for k in ("read_pending", "skipped_slots",
                                     "deferred_records", "mirrored_records", "aborts", "shadow_pages")),
              "unexpected shadow work")
        scanned = info["ring_scanned_extents"]
        copied = info["ring_relocated_pages"]
        gap = info["ring_gap_pages"]
        if kind in ("flow", "span", "tick", "fuse", "pair"):
            # Exactly one three-page probe per SET attempt, even on refusal.
            check(info["pages_read"] == 3 * (info["async_gets"] + 28878 + scanned),
                  "foreground, overwrite and cleaner read balance")
            extra = info.get("ring_extra_slices", 0)
            early = info.get("ring_early_slices", 0)
            limits = info.get("ring_limit_hits", 0)
            cap = info.get("ring_early_limit", 1)
            check(cap in (1, 4) and 0 <= early <= min(extra, cap * (switches - extra)) and
                  extra <= (switches * 16 // 17 if overlap else 0) and
                  (not early or s["min_free_pages"] <= 15 + cap * 48) and
                  (early == extra or s["min_free_pages"] == 15) and
                  0 <= limits <= min((extra - early) // 16, rejected),
                  "extra cleaner work")
        if overlap:
            if kind in ("fuse", "pair"):
                extents, writes = info["ring_async_extents"], info["ring_async_writes"]
                # Each live subset is appended contiguously, possibly split
                # at the wrap. A dead-only slice issues no data commands.
                check(info["coalesce_reclaim"] == int(mode == "join") and cap == 4 and
                      ("ring_limit_hits" in info) and 0 < writes <= extents <= 4 * writes and
                      (writes <= switches + info["ring_wraps"] if mode == "join" else writes == extents),
                      "relocation command accounting")
            admitted = info["ring_gets_during_reclaim"]
            completed = info["ring_gets_completed"]
            check(s["read_peak"] == 4 and s["reads"] == scanned and
                  info["ring_async_commits"] == switches and
                  3 * info["ring_async_extents"] == copied and
                  0 <= info["ring_inline_gets"] <= completed <= admitted <= 163122 and
                  admitted - info["ring_inline_gets"] <= 2 * switches * info["read_depth"],
                  "async source or publication accounting")
        else:
            check(not s["read_peak"] and not s["reads"] and
                  not any(info.get(k, 0) for k in ("ring_async_commits", "ring_async_extents",
                          "ring_gets_during_reclaim", "ring_gets_completed", "ring_inline_gets")),
                  "unexpected async reclamation")
        # Three-page records wrap immediately on an exact fit. Otherwise
        # the first subsequent append accounts for the skipped suffix.
        check(0 < switches <= scanned <= 4 * switches and
              3 * scanned == s["retired_pages"] and
              0 <= 3 * s["copied_records"] == copied == s["published_pages"] <= 3 * scanned and
              info["pages_written"] == count * 4 + switches + copied, "relocation accounting")
        wraps = (count + s["copied_records"] - bool(padding)) // records
        check(0 < info["ring_wraps"] == wraps and
              info["ring_skipped_pages"] == padding * wraps ==
              info["ring_released_padding"] + gap and gap in (0, padding), "wrap accounting")
        reserve = 15 if kind in ("size", "gate", "flow", "span", "tick", "fuse", "pair") else 6
        check(3 * n <= s["active_pages"] - gap == 3 * count + copied - 3 * scanned <= span - reserve
              and reserve - padding <= s["min_free_pages"] <= span - 3 * n, "ring page balance")
        return s
    check(min(s.values()) >= 0 and s["bank_pages"] == 8191 and 1 <= s["read_peak"] <= 4 and
          s["read_pending"] <= s["read_peak"] and bool(s["skipped_slots"]) == skip and
          bool(s["deferred_records"]) == deferred and
          s["mirrored_records"] + s["deferred_records"] <= count, "checkpoint settings")
    # Each window consumes a disjoint set of positions. Allow one
    # unfinished scan, and one incomplete pass per abandoned destination.
    if scanning:
        check(s["skipped_slots"] + s["reads"] <=
              10240 * (switches + s["aborts"] + 1), "positions scanned")
    # Three data pages per record, one descriptor per successful SET and
    # per bank switch. Include incomplete and abandoned destination writes.
    check(s["shadow_pages"] == 3 * (s["copied_records"] + s["mirrored_records"]) and
          info["pages_written"] == count*4 + switches + s["shadow_pages"], "page writes")
    check(3*n <= s["active_pages"] <= 8191 and
          3*count + s["published_pages"] == s["active_pages"] + s["retired_pages"] and
          3*n*switches <= s["published_pages"] <= min(s["shadow_pages"], 8191*switches) and
          0 < switches and s["retired_pages"] <= (8191 - s["min_free_pages"]) * switches,
          "bank accounting")
    if kind == "dest":
        enabled = mode == "async"
        batches, extents = info["append_batches"], info["append_extents"]
        depth, concurrent = info["append_peak"], info["gets_during_append"]
        check(info["async_appends"] == int(enabled), "destination policy")
        if enabled:
            # There is no partial page at these fixed sizes. Even the last
            # window of an aborted copy can have sealed extents.
            check(0 < batches <= extents <= s["copied_records"] and
                  1 <= depth <= 4 and extents <= depth * batches and
                  0 <= concurrent <= min(info["async_gets"], batches * info["read_depth"]),
                  "asynchronous destination totals")
        else:
            check(not any((batches, extents, depth, concurrent)), "unexpected destination DMA")
    return s


RINGS = {kind: [f"{kind}-2304-{mix}-{policy}" for mix in ("uniform", "hot")
                for policy in ("bank-1", "fifo-1", "fifo-2", "bank-2")]
         for kind in ("ring", "peak")}
for kind in ("pair", "fuse"):
    RINGS[kind] = [f"{kind}-2304-{mix}-{policy}" for mix in ("uniform", "hot")
                   for policy in ("split-1", "join-1", "join-2", "split-2")]
TICKS = [f"tick-2304-{mix}-{policy}" for mix in ("uniform", "hot")
         for policy in ("wall-1", "cpu-1", "cpu-2", "wall-2")]
SPANS = [f"span-2304-{mix}-{policy}" for mix in ("uniform", "hot")
         for policy in ("plain-1", "trace-1", "trace-2", "plain-2")]
RINGS["flow"] = [f"flow-2304-{mix}-{policy}" for mix in ("uniform", "hot")
                 for policy in ("sync-1", "async-1", "async-2", "sync-2")]
RINGS["gate"] = [f"gate-2304-{mix}-{policy}" for mix in ("uniform", "hot")
                 for policy in ("75-1", "94-1", "94-2", "75-2")]
RINGS["size"] = [f"size-2304-{mix}-{policy}" for mix in ("uniform", "hot")
                 for policy in ("64m-1", "32m-1", "32m-2", "64m-2")]
DEST = [f"dest-2304-{mix}-{policy}" for mix in ("uniform", "hot")
        for policy in ("sync-1", "async-1", "async-2", "sync-2")]
SCANS = [f"scan-2304-{mix}-{policy}" for mix in ("uniform", "hot")
         for policy in ("window-1", "skip-1", "skip-2", "window-2")]
STEPS = [f"step-2304-{mix}-{policy}" for mix in ("uniform", "hot")
         for policy in ("50-1", "25-1", "10-1", "10-2", "25-2", "50-2")]


def report(rows, order=ORDER):
    check([r["case"] for r in rows] == order, "fill trial coverage")
    print("| Case | GET P99 | GET P99.9 | SET P99 | SET OK | Refused | In window | Good ops/s | CPU µs/attempt |")
    print("|---|" + "---:|"*8)
    for r in rows:
        validate(r)
        g, load = r["GET"], r["LOAD"]
        rate = load["completed"] * 1e9 / (r["plan"]["seconds"] * 1e9 + load["drain_ns"])
        cpu = r["ticks"] * 1e6 / r["hz"] / (192000 + r["checked"])
        print(f"| {r['case'][5:]} | {g['p99_ns']/1000:,.1f} | {g['p999_ns']/1000:,.1f} | "
              f"{r['SET']['p99_ns']/1000:,.1f} | {r['SET']['samples']:,} | "
              f"{r['REFUSED']['samples']:,} | {load['in_window']:,} | {rate:,.0f} | {cpu:.2f} |")
    print()
    if order in RINGS.values() or order in (SPANS, TICKS):
        print("| Case | GC commits | Pages retired | Data pages copied or mirrored | Min free pages | Wraps | Pages written | WA | Drain ms |")
        print("|---|" + "---:|"*8)
        for r in rows:
            s, info = validate(r), r["info"]
            copies = info.get("ring_relocated_pages", s["shadow_pages"])
            wa = 4096 * info["pages_written"] / info["logical_bytes"]
            print(f"| {r['case'][5:]} | {info['checkpoints']:,} | {s['retired_pages']:,} | "
                  f"{copies:,} | {s['min_free_pages']:,} | {info.get('ring_wraps', '–')} | "
                  f"{info['pages_written']:,} | {wa:.2f} | {r['LOAD']['drain_ns']/1e6:,.2f} |")
        if order in (RINGS["flow"], RINGS["fuse"], RINGS["pair"], SPANS, TICKS):
            print()
            pressure = "ring_extra_slices" in rows[0]["info"]
            proactive = "ring_early_slices" in rows[0]["info"]
            cap = rows[0]["info"].get("ring_early_limit")
            check((pressure or not proactive) and (cap is None or (proactive and cap == 4)) and
                  all(r["info"].get("ring_early_limit") == cap and
                      ("ring_extra_slices" in r["info"]) == pressure and
                      ("ring_early_slices" in r["info"]) == proactive and
                      ("ring_limit_hits" in r["info"]) == proactive for r in rows),
                  "mixed cleaner versions")
            column = " Extra slices |" if pressure else ""
            if proactive:
                column += " Early | Limit hits |"
            commands = order in (RINGS["fuse"], RINGS["pair"])
            data = "Extents | Data commands" if commands else "Data writes"
            print(f"| Case | Source reads | {data} | GETs admitted | GETs ready | Inline GETs |" + column)
            print("|---|" + "---:|"*(5 + commands + pressure + 2 * proactive))
            for r in rows:
                m = r["info"]
                if m["async_reclaim"]:
                    extra = f" {m['ring_extra_slices']:,} |" if pressure else ""
                    if proactive:
                        extra += f" {m['ring_early_slices']:,} | {m['ring_limit_hits']:,} |"
                    count = f"{m['ring_async_writes']:,} | " if commands else ""
                    print(f"| {r['case'][5:]} | {m['checkpoint_reads']:,} | {m['ring_async_extents']:,} | {count}"
                          f"{m['ring_gets_during_reclaim']:,} | {m['ring_gets_completed']:,} | "
                          f"{m['ring_inline_gets']:,} |{extra}")
        return
    scan = order == SCANS or order[0].startswith("mark-")
    columns = " Skipped | Source reads |" if scan else ""
    print(f"| Case | Switches | Aborts | Min free pages | SETs left |{columns} Mirrored | Deferred | "
          "Shadow pages | Total pages written | WA |")
    print("|---|" + "---:|"*(11 if scan else 9))
    for r in rows:
        s = validate(r)
        m = r["info"]
        free = s["min_free_pages"]
        remaining = max(0, free-1) // 3
        wa = 4096 * m["pages_written"] / m["logical_bytes"]
        extra = f"{s['skipped_slots']:,} | {s['reads']:,} | " if scan else ""
        print(f"| {r['case'][5:]} | {m['checkpoints']} | {s['aborts']} | {free:,} | {remaining:,} | {extra}"
              f"{s['mirrored_records']:,} | {s['deferred_records']:,} | {s['shadow_pages']:,} | "
              f"{m['pages_written']:,} | {wa:.2f} |")


    if order == DEST:
        print()
        print("| Case | Batches | Extents | Max batch | GETs during append | GET dispatch P99 µs | GET RTT P99 µs | Drain ms |")
        print("|---|" + "---:|"*7)
        for r in rows:
            info, g = r["info"], r["GET"]
            fields = ("append_batches", "append_extents", "append_peak", "gets_during_append")
            print(f"| {r['case'][5:]} | " + " | ".join(f"{info[k]:,}" for k in fields) +
                  f" | {g['dispatch_p99_ns']/1000:,.1f} | {g['rtt_p99_ns']/1000:,.1f} | "
                  f"{r['LOAD']['drain_ns']/1e6:,.2f} |")

    if scan:
        print()
        print("| Case | Dispatch P99 µs | RTT P99 µs | GETs blocked | Share of total GET time blocked | Drain ms |")
        print("|---|" + "---:|"*5)
        for r in rows:
            g, d = r["GET"], r["DISPATCH"]
            print(f"| {r['case'][5:]} | {g['dispatch_p99_ns']/1000:,.1f} | {g['rtt_p99_ns']/1000:,.1f} | "
                  f"{d['after_get']+d['after_set']:,} | {d['blocked_ns']/r['GET_SUM']['elapsed_ns']:.3%} | "
                  f"{r['LOAD']['drain_ns']/1e6:,.2f} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("input", type=Path)
    cli.add_argument("--save", type=Path)
    experiment = cli.add_mutually_exclusive_group()
    experiment.add_argument("--step", action="store_true")
    experiment.add_argument("--scan", action="store_true")
    experiment.add_argument("--dest", action="store_true")
    experiment.add_argument("--ring", choices=RINGS)
    args = cli.parse_args()
    order = DEST if args.dest else STEPS if args.step else SCANS if args.scan else ORDER
    if args.ring:
        order = RINGS[args.ring]
    rows = ([read(args.input / name) for name in order] if args.input.is_dir()
            else [json.loads(line) for line in args.input.read_text().splitlines()])
    report(rows, order)
    if args.save:
        with args.save.open("x") as f:
            for row in rows:
                print(json.dumps(row, separators=(",", ":")), file=f)
