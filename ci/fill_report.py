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
    for line in (path / "client").read_text().splitlines():
        key, *parts = line.split()
        if path.name.startswith("mark-") and key in ("CLIENT", "LOOPBACK_START"):
            continue
        if key.startswith("keys="):
            parts.insert(0, key)
            key = "plan"
        check(key not in row, "duplicate client record")
        row[key] = {k: int(v) for k, v in (p.split("=") for p in parts)}
    return row


def validate(r):
    kind, live, mix, mode, _ = r["case"].split("-")
    n, deferred = int(live), mode == "defer"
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
    plan = dict(keys=n, value_bytes=8192, clients=16, rate=16000, seconds=12, capacity=1, key_bytes=256)
    if mix == "hot":
        plan.update(hot_keys=128, hot_percent=90)
        check(r["GET_HOT"]["samples"] + r["GET_COLD"]["samples"] == 163122, "hot sample counts")
    check(r["plan"] == plan and r["checked"] == n, "workload or recovery")
    c, info, load = r["CAPACITY"], r["info"], r["LOAD"]
    rejected, accepted = r["REFUSED"]["samples"], r["SET"]["samples"]
    check(r["status"] == (3 if rejected else 0) and 0 <= c["refused_in_window"] <= rejected ==
          c["refused"] <= 28878 and accepted + rejected == 28878, "refusal counts")
    if "storage_refusals" in info:
        check(info["storage_refusals"] == rejected, "storage refusal counter")
    check(info["async_gets"] == r["GET"]["samples"] == 163122 and
          load["completed"] == 163122 + accepted and
          load["completed"] + rejected == c["offered"] == 192000 and
          0 <= load["in_window"] <= load["completed"] and load["drain_ns"] >= 0 and
          (load["in_window"] + c["refused_in_window"] == 192000) == (load["drain_ns"] == 0),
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
    check(info["durability"] == "durable" and info["keys"] == n and info["read_depth"] == 8 and
          info["defer_mirrors"] == int(deferred) and info["skip_empty"] == int(skip) and
          all(info[k] == 1 for k in ("async_writes", "async_checkpoint", "work_budgets", "group_sets"))
          and not any(info[k] for k in ("cache_mib", "rejected_commands", "reactor_queue_depth",
                                        "async_probes")), "server settings")
    check(r["ticks"] > 0 and r["hz"] > 0 and r["elapsed_ns"] >= 12*10**9, "process counters")
    count, switches = n + accepted, info["checkpoints"]
    check(info["logical_bytes"] == 8468 * count and info["async_commits"] == count and
          count + switches == info["commit_generations"] == r["last_epoch"] - 1 and
          r["reopened"] >= r["last_epoch"], "publication or generation")
    s = {k[11:]: v for k, v in info.items() if k.startswith("checkpoint_")}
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
        rate = load["completed"] * 1e9 / (12e9 + load["drain_ns"])
        cpu = r["ticks"] * 1e6 / r["hz"] / (192000 + r["checked"])
        print(f"| {r['case'][5:]} | {g['p99_ns']/1000:,.1f} | {g['p999_ns']/1000:,.1f} | "
              f"{r['SET']['p99_ns']/1000:,.1f} | {r['SET']['samples']:,} | "
              f"{r['REFUSED']['samples']:,} | {load['in_window']:,} | {rate:,.0f} | {cpu:.2f} |")
    print()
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
    args = cli.parse_args()
    order = DEST if args.dest else STEPS if args.step else SCANS if args.scan else ORDER
    rows = ([read(args.input / name) for name in order] if args.input.is_dir()
            else [json.loads(line) for line in args.input.read_text().splitlines()])
    report(rows, order)
    if args.save:
        with args.save.open("x") as f:
            for row in rows:
                print(json.dumps(row, separators=(",", ":")), file=f)
