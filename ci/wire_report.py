# SPDX-License-Identifier: BUSL-1.1
"""Check route, connection, ledger, latency and foreground publication totals."""
import argparse
import json
from pathlib import Path

from cycle_ledger import write_volume
from cycle_report import (ADMISSIONS, OWNER_WATCHED, PCIE, PROFILED, SPACE, STREAMING, TARGET_WATCHED, WATCHED, WIRE_SUITES,
                          proxy_mode, validate, wire_arguments, wire_order)
import admission_report
import burst_report
import owner_watch
import pulse_report
import target_watch
import wire_hosts
from proxy_clock import combine, print_clock, verify_clock
from durable_report import check


GAP_FIELDS = {"slow_rtt", "slow_tight", "slow_gap", "max_rtt_ns", "max_rtt_gap_ns",
              "head_get", "head_set", "head_gap", "head_dispatch", "head_tight"}


def check_clients(rows, folder):
    """Re-read the compact server evidence and compare each original client ledger."""
    from cycle_ledger import replay
    from fill_report import read
    import tempfile

    with tempfile.TemporaryDirectory() as tmp:
        for row in rows:
            case = row["case"]
            original = folder/case
            check(json.loads((original/"verified").read_text()) == row, "different recovery report")
            # Give the parser only the case name. Every other field it
            # returns must come from the client, including all versions.
            work = Path(tmp)/case
            work.mkdir()
            (work/"result").write_text(json.dumps(dict(case=case)))
            (work/"client").write_bytes((original/"client").read_bytes())
            client = read(work)
            _, versions, digest = replay(client)
            check(client.pop("VERSIONS") == {f"k{i}": v for i, v in enumerate(versions)}
                  and digest == row["digest"], "client version ledger")
            check(all(row[k] == v for k, v in client.items()), "client summary differs")


def verify_gaps(row, late):
    totals = dict(slow_rtt=0, head_get=0, head_set=0)
    for w in row["windows"]:
        check(GAP_FIELDS <= w.keys(), "missing poll diagnostic")
        for key in totals:
            totals[key] += w[key]
        slow, peak, gap = w["slow_rtt"], w["max_rtt_ns"], w["max_rtt_gap_ns"]
        check(w["rtt_p99_ns"] <= peak <= w["max_ns"] and 0 < gap <= peak and
              bool(slow) == (peak >= 250000) and
              w["slow_gap"] + w["slow_tight"] <= slow <= w["late"], "GET poll intervals")
        if slow:
            check((gap >= 250000 and w["slow_gap"]) or
                  (gap < 50000 and w["slow_tight"]) or
                  (50000 <= gap < 250000 and w["slow_gap"] + w["slow_tight"] < slow),
                  "longest RTT gap category")
        blocked = w["head_get"] + w["head_set"]
        check(max(w["head_dispatch"], w["head_gap"]) + w["head_tight"] <= blocked <= w["late"]
              and (not blocked or w["blocked_ns"] > 0), "backlog classification")
    check(totals["slow_rtt"] == late["rtt_only"] + late["both"] and
          totals["head_get"] + totals["head_set"] == late["blocked"], "poll window totals")


def verify_proxy(row):
    mode = proxy_mode(row["case"])
    threads = int(mode[-1])
    cfg = row["proxy"]
    cpus = [5] if WIRE_SUITES[row["case"]] == "turnover" else [3, 5][:threads]
    check(cfg["threads"] == threads and cfg["busy"] == int(mode.startswith("poll")) and
          [t["cpu"] for t in cfg["workers"]] == cpus, "proxy mode or affinity")
    runtime = sum(t["run_ns"] for t in cfg["workers"])
    # Aggregate process ticks and per-thread schedstat have different
    # granularity. The stats socket queries also straddle the timing interval.
    check(abs(runtime - row["proxy_ticks"] * 1e9 / row["hz"]) < 1e8, "proxy CPU mismatch")
    for t in cfg["workers"]:
        check(0 < t["run_ns"] <= row["server_elapsed_ns"] + 100000000 and
              0 <= t["wait_ns"] <= row["server_elapsed_ns"] and t["slices"] > 0,
              "proxy task counters")


def verify(row):
    check(row["case"] in WIRE_SUITES, "unexpected path")
    # The streaming client reports resident memory. Absolute peak exchange
    # timestamps and all other peak diagnostics remain loopback-only.
    allowed = {"peak_kib"} if WIRE_SUITES[row["case"]] in (*STREAMING, "pcie-sockets") else set()
    check(all({k for k in w if k.startswith("peak_")} == allowed for w in row["windows"]), "local timing")
    check(not {"_origin", "domain", "origin"}.intersection(row), "local clock in report")
    suite = WIRE_SUITES[row["case"]]
    check(("ADMISSION" in row) == (suite in ADMISSIONS), "unexpected or missing admission data")
    if suite in ADMISSIONS:
        admission_report.verify(row)
    check(("owner_watch" in row) == (suite in OWNER_WATCHED), "missing or unexpected owner trace")
    check(("target_watch" in row) == (suite in TARGET_WATCHED), "missing or unexpected target trace")
    if "target_watch" in row:
        target_watch.validate(row["target_watch"], 300_000_000_000 + row["LOAD"]["drain_ns"])
    if "owner_watch" in row:
        owner_watch.validate(row["owner_watch"], 4, 300_000_000_000 + row["LOAD"]["drain_ns"])
    validate(row)
    profiled = WIRE_SUITES[row["case"]] in PROFILED and row["route"] != "mtls"
    check(("proxy" in row) == profiled, "unexpected proxy profile")
    check(("clock" in row) == (WIRE_SUITES[row["case"]] == "clock"), "unexpected proxy timings")
    if "proxy" in row:
        verify_proxy(row)
    route = row["case"].split("-")[3]
    check(row["route"] == route and row["tls"] is (route in ("tls", "peer", "mtls")), "wrong transport")
    check(min(row[k] for k in ("client_retransmits", "server_retransmits", "proxy_ticks")) >= 0
          and row["server_elapsed_ns"] >= row["plan"]["seconds"] * 10**9, "process counters")
    if route in ("direct", "mtls"):
        check("backend" not in row and not row["proxy_ticks"], "proxy on direct route")
    else:
        px = row["backend"]
        extra = admission_report.connections(row["case"]) if suite == "turnover" else 0
        check(px["stot"] == 21 + extra and 20 <= px["smax"] <= 21 + extra and px["qmax"] >= 0 and
              px["econ"] == px["eresp"] == 0 and row["proxy_ticks"] > 0, "proxy totals")
    late = row["GET_LATE"]
    if row["plan"].get("poll_gaps"):
        verify_gaps(row, late)
    else:
        check(all(GAP_FIELDS.isdisjoint(w) for w in row["windows"]), "unexpected poll diagnostic")
    total, d = row["GET_SUM"], row["DISPATCH"]
    budget = 250000
    n = sum(w["late"] for w in row["windows"])
    fast = row["GET"]["samples"] - n
    check(n == sum(late[k] for k in ("dispatch_only", "rtt_only", "both", "combined")) and
          min(late.values()) >= 0 and late["blocked"] <= min(n, d["after_set"] + d["after_get"]) and
          bool(late["blocked"]) == bool(late["blocked_ns"]) and
          late["blocked_ns"] <= min(late["dispatch_ns"], d["blocked_ns"]) and
          late["dispatch_ns"] - late["blocked_ns"] <= d["other_ns"], "late counts")
    if "WATCH" in row:
        pulse_report.verify_watch(row["plan"], row["WATCH"], row)
        pulse_report.backlog_floor(row["plan"], row["WATCH"]["exchanges"], row["windows"])
    if "clock" in row:
        verify_clock(row)
    for k in ("dispatch", "rtt"):
        t = k + "_ns"
        check((late[k+"_only"] + late["both"]) * budget <= late[t] <= total[t], "late intervals")
    elapsed = late["dispatch_ns"] + late["rtt_ns"]
    check(n * budget <= elapsed <= n * row["GET"]["max_ns"] and
          0 <= total["elapsed_ns"] - elapsed <= fast * (budget - 1), "late latency sum")


def minute_detail(rows):
    print()
    print("| Worker | Minute | Slow seconds | Late GETs | Worst second | GET p99 then (ms) | Peak backlog | Waiting for prior replies (s) |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    for row in rows:
        mode = "Poll" if row["proxy"]["busy"] else "Wait"
        for start in range(0, 300, 60):
            group = row["windows"][start:start + 60]
            worst = max(group, key=lambda w: w["p99_ns"])
            print(f'| {mode} | {start // 60 + 1} | {sum(w["p99_ns"] >= 250000 for w in group)} | '
                  f'{sum(w["late"] for w in group):,} | {worst["second"]} | {worst["p99_ns"]/1e6:,.3f} | '
                  f'{max(w["backlog"] for w in group):,} | {sum(w["blocked_ns"] for w in group)/1e9:,.2f} |')


def native_detail(rows):
    print()
    print("| Path | Server CPU | Proxy CPU | Client CPU | GET p50 µs | GET RTT p99 µs | Worst second p99 ms | Drain µs | Verified after restart |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        cores = 1e9 / (r["hz"] * r["server_elapsed_ns"])
        peak = max(w["p99_ns"] for w in r["windows"])
        print(f'| {pulse_report.route_name(r)} | {r["ticks"] * cores:.2f} | '
              f'{r["proxy_ticks"] * cores:.2f} | {r["client_cpu_ns"] / r["elapsed_ns"]:.2f} | '
              f'{r["GET"]["p50_ns"]/1000:,.1f} | {r["GET"]["rtt_p99_ns"]/1000:,.1f} | '
              f'{peak/1e6:,.3f} | {r["LOAD"]["drain_ns"]/1000:,.1f} | {r["checked"]:,} |')


def storage(rows):
    print()
    print("| Slot | TLS | New/s | Client MiB | Engine MiB written | Write ratio | Cleaner commits | Peak backlog | Drain ms | Rebind ms | Reopen ms |")
    print("|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for row in rows:
        m = row["info"]
        payload, _ = write_volume(row)
        written = m["pages_written"] * 4096
        backlog = max(w["backlog"] for w in row["windows"])
        print(f'| {m["scratch_slot"]} | {admission_report.path(row)} | {row["ADMISSION"]["hz"]} | '
              f'{payload/2**20:,.2f} | {written/2**20:,.2f} | {written/payload:.2f} | '
              f'{m["checkpoints"]:,} | {backlog:,} | {row["LOAD"]["drain_ns"]/1e6:,.3f} | '
              f'{row["rebind_ns"]/1e6:,.1f} | {row["reopen_ns"]/1e6:,.1f} |')


def report(rows, suite="wire", *, separate=False):
    if suite in PCIE:
        check(separate and rows and rows[0]["info"].get("scratch_device_pages") and
              len({r["info"].get("scratch_device_pages") for r in rows}) == 1,
              "expected two hosts and one PCIe geometry")
    wire_hosts.same_pair(rows, separate)
    check([r["case"] for r in rows] == wire_order(suite), "missing or reordered trial")
    if suite in ADMISSIONS:
        for row in rows:
            verify(row)
        if suite in SPACE:
            from pcie_space import report as compare_space
            compare_space(rows, suite)
            storage(rows)
        elif suite == "burst":
            burst_report.report(rows)
        elif suite in ("turnover", "handoff", "pcie"):
            admission_report.turnover(rows)
            if separate:
                admission_report.remote(rows)
            if suite == "pcie":
                storage(rows)
        else:
            admission_report.report(rows)
        return
    if suite == "clock":
        print("| Mode | GET p99 µs | Slow RTT | Outside | Admission | DB | Return | Outside µs | Admission µs | DB µs | Return µs |")
        print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    elif suite in STREAMING:
        print("| Worker | GET p99 µs | GET p99.9 ms | SET p99 µs | Seconds over budget | Late GETs | Peak backlog | Peak queue | Client peak KiB, first → last | Refused |")
        print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    elif suite == "proxy":
        print("| Mode | GET p99 µs | GET p99.9 ms | SET p99 µs | Seconds over budget | Late GETs | Proxy CPU | Wait ms | Slices | Refused |")
        print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    elif suite == "gaps":
        print("| Path | GET p99 µs | Late GETs | RTT ≥250 µs | Tight | Long gap | Blocked | GET first | SET first | First tight | First long gap |")
        print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    elif suite == "minute":
        print("| Path | GET p99 µs | GET p99.9 µs | SET p99 µs | Seconds over budget | Peak backlog | In window | Refused |")
        print("|---|---:|---:|---:|---:|---:|---:|---:|")
    else:
        print("| Rate | Path | GET p99 µs | GET p99.9 µs | SET p99 µs | Late GETs | Blocked | RTT only | Refused |")
        print("|---:|---|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        verify(r)
        g, s, late = r["GET"], r["SET"], r["GET_LATE"]
        if suite == "clock":
            print_clock(r)
            continue
        if suite in STREAMING:
            items = r["windows"]
            n = sum(w["late"] for w in items)
            late_seconds = sum(w["p99_ns"] >= 250000 for w in items)
            mode = pulse_report.route_name(r)
            print(f'| {mode} | {g["p99_ns"]/1000:,.1f} | {g["p999_ns"]/1e6:,.2f} | '
                  f'{s["p99_ns"]/1000:,.1f} | {late_seconds} | {n:,} | '
                  f'{max(w["backlog"] for w in items):,} | {r["STREAM"]["peak_per_lane"]:,} | '
                  f'{items[0]["peak_kib"]:,} → {items[-1]["peak_kib"]:,} | {r["CAPACITY"]["refused"]:,} |')
            continue
        if suite == "proxy":
            workers = r["proxy"]["workers"]
            cpu = sum(t["run_ns"] for t in workers) / r["server_elapsed_ns"]
            wait = sum(t["wait_ns"] for t in workers) / 1e6
            slices = sum(t["slices"] for t in workers)
            late_seconds = sum(w["p99_ns"] >= 250000 for w in r["windows"])
            n = sum(w["late"] for w in r["windows"])
            print(f'| {r["case"].split("-")[1]} {r["case"][-1]} | {g["p99_ns"]/1000:,.1f} | '
                  f'{g["p999_ns"]/1e6:,.2f} | {s["p99_ns"]/1000:,.1f} | {late_seconds} | {n:,} | '
                  f'{cpu:.2f} | {wait:,.1f} | {slices:,} | {r["CAPACITY"]["refused"]:,} |')
            continue
        if suite == "gaps":
            keys = ("late", "slow_rtt", "slow_tight", "slow_gap", "head_get", "head_set", "head_tight", "head_gap")
            counts = [sum(w[k] for w in r["windows"]) for k in keys]
            counts.insert(4, late["blocked"])
            print(f'| {r["route"]} {r["case"][-1]} | {g["p99_ns"]/1000:,.1f} | ' +
                  " | ".join(f"{n:,}" for n in counts) + " |")
            continue
        if suite == "minute":
            late_seconds = sum(w["p99_ns"] >= 250000 for w in r["windows"])
            peak = max(w["backlog"] for w in r["windows"])
            print(f'| {r["route"]} {r["case"][-1]} | {g["p99_ns"]/1000:,.1f} | '
                  f'{g["p999_ns"]/1000:,.1f} | {s["p99_ns"]/1000:,.1f} | {late_seconds} | '
                  f'{peak:,} | {r["LOAD"]["in_window"]:,} | {r["CAPACITY"]["refused"]:,} |')
            continue
        n = sum(w["late"] for w in r["windows"])
        print(f'| {r["plan"]["rate"]:,} | {r["route"]} {r["case"][-1]} | {g["p99_ns"]/1000:,.1f} | '
              f'{g["p999_ns"]/1000:,.1f} | {s["p99_ns"]/1000:,.1f} | {n:,} | '
              f'{late["blocked"]:,} | {late["rtt_only"]:,} | {r["CAPACITY"]["refused"]:,} |')
    if suite in WATCHED:
        if suite != "pulse":
            native_detail(rows)
        pulse_report.report(rows)
        if suite in OWNER_WATCHED:
            owner_watch.report(rows[0])
        if suite in TARGET_WATCHED:
            target_watch.report(rows[0])
    elif suite == "stream":
        minute_detail(rows)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group()
    source.add_argument("--collect", type=Path, help="directory containing the individual trial outputs")
    source.add_argument("--results", type=Path)
    cli.add_argument("--separate-kernels", action="store_true")
    cli.add_argument("--baseline", type=Path, help="original local handoff schedule for a clock repeat")
    wire_arguments(cli)
    args = cli.parse_args()
    if args.baseline and (args.suite != "handoff" or args.separate_kernels or not args.results):
        cli.error("--baseline requires a local --handoff --results comparison")
    if args.separate_kernels and args.suite not in ("turnover", "handoff", *PCIE):
        cli.error("--separate-kernels requires --turnover, --handoff or a PCIe schedule")
    if args.collect:
        pairs = []
        for case in wire_order(args.suite):
            row = json.loads((args.collect / case / "verified").read_text())
            check(row["case"] == case, "different route")
            if args.suite == "clock":
                row["clock"] = combine(args.collect/case, row)
            verify(row)
            pairs.append(row)
        wire_hosts.same_pair(pairs, args.separate_kernels)
        for row in pairs:
            print(json.dumps(row, separators=(",", ":")))
    else:
        suite = args.suite
        source = args.results or Path(__file__).resolve().parents[1] / "docs/results" / f"docker-cycle-{suite}.jsonl"
        rows = list(map(json.loads, source.read_text().splitlines()))
        report(rows, args.suite, separate=args.separate_kernels)
        if args.baseline:
            original = list(map(json.loads, args.baseline.read_text().splitlines()))
            check([r["case"] for r in original] == wire_order("handoff")
                  and all("kernels" not in r for r in rows + original), "expected local handoff schedules")
            for row in original:
                verify(row)
            print()
            admission_report.deadline_sources(original, rows)
