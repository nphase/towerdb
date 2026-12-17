# SPDX-License-Identifier: BUSL-1.1
"""Reconcile multicore maximum-size traffic, publication, storage and recovery."""
import argparse
import json
from pathlib import Path

from durable_report import check
from fill_report import check_capacity, read

VARIANTS = {
    "wide": ("sleep", "spin"),
    "wake": ("pipe", "adaptive"),
    "density": ("banks", "ring", "compact"),
    "headroom": ("compact",),
    "pace": ("normal", "paced"),
    "path": ("plain", "trace"),
    "front": ("wait", "read"),
    "resume": ("wait", "read"),
    "pending": ("clean", "commit"),
    "hold": ("clean", "commit"),
    "spread": ("two", "eight"),
    "admit": ("commit", "queued"),
    "issued": ("commit", "queued"),
    "margin": ("60us", "90us"),
    "drivers": ("threads", "poll"),
    "dispatch": ("threads", "poll"),
    "watch": ("poll",),
    "steady": ("poll",),
    "ramp": ("24k", "32k", "40k", "48k", "64k"),
}


def order(suite):
    if suite in ("steady", "watch"):
        return [f"{suite}-4-{mix}-poll-{rep}" for rep, mixes in ((1, ("uniform", "hot")),
                                                               (2, ("hot", "uniform"))) for mix in mixes]
    modes = VARIANTS[suite]
    return [f"{suite}-4-{mix}-{mode}-{rep}" for mix in ("uniform", "hot")
            for rep, cases in ((1, modes), (2, reversed(modes))) for mode in cases]


# Fixed 16-lane mt19937 streams, seeds 42..57, two draws per operation.
WINDOW_SUITES = ("steady", "ramp", "watch")
SCHEDULES = {144000: 122494, 192000: 163122, 240000: 203919, 288000: 244711,
             384000: 326116, 1920000: 1631752}


def schedule(suite, mode):
    rate = int(mode[:-1]) * 1000 if suite == "ramp" else 32000
    seconds = 60 if suite in ("steady", "watch") else 6
    return rate, seconds, SCHEDULES[rate * seconds]


CLIENT_SUITES = ("drivers", "dispatch", *WINDOW_SUITES)
PACED_SUITES = ("margin", *CLIENT_SUITES)
QUEUED_SUITES = ("admit", "issued", *PACED_SUITES)
COMMIT_SUITES = ("pending", "hold", "spread", *QUEUED_SUITES)
READ_SUITES = ("front", "resume", *COMMIT_SUITES)
TRACED_SUITES = ("resume", "hold", "issued")


def client_cpus(mode):
    # CPUs 1, 2, 4, 6 and 8 serve the target and the four owners.
    return [3, 5, 7, 9, 10, 11, 12, 13] if mode == "eight" else [10, 11]


def shard_pages(suite, mode):
    if suite in ("wide", "wake"):
        return 32768
    if suite == "density" and mode != "compact":
        return 8192
    return 4096


def validate(r):
    suite, _, mix, mode, _ = r["case"].split("-")
    check(r["case"] in order(suite), "unexpected trial")
    front = suite in READ_SUITES
    ring = front or suite == "path" or mode in ("ring", "compact", "normal", "paced")
    dense = front or suite in ("density", "headroom", "pace", "path")
    adaptive = mode == "adaptive" or dense
    count = 4608 if dense else 4096
    populations = [1121, 1149, 1197, 1141] if count == 4608 else [987, 1038, 1055, 1016]
    pages = shard_pages(suite, mode)
    info = r["info"]
    if suite in ("hold", "spread", *QUEUED_SUITES):
        check(r["client_cpus"] == client_cpus(mode), "wrong CPU assignment")
    if front or suite == "path":
        trace = mode == "trace" or suite in TRACED_SUITES
        check(info["pace_groups"] == int(suite in PACED_SUITES) and r["exit"] == (0 if trace else -9),
              "trace shutdown or pacing policy")
    owners = info["owners"]
    check(info["shards"] == len(owners) == 4 and info["keys"] == count and
          [o["cpu"] for o in owners] == [2, 4, 6, 8] and
          [o["keys"] for o in owners] == populations and
          info["nvme_namespace_pages"] == 4 * info["nvme_shard_pages"] == 4 * pages,
          "device, owner or population")
    check(info["durability"] == "durable" and info["read_depth"] == info["group_sets"] == 8 and
          all(info[k] == 1 for k in ("overlap_reads", "async_writes", "async_probes", "work_budgets"))
          and not any(info[k] for k in ("cache_mib", "rotate_accept", "rejected_commands",
                                        "reactor_inbox_depth"))
          and info["poll_us"] == (0 if mode == "sleep" else 250) and
          (suite == "wide" or info["adaptive_wake"] == int(adaptive)), "server settings")
    check(info["ring"] == int(ring) and all(info[k] == int(not ring) for k in
          ("async_checkpoint", "defer_mirrors", "async_appends")), "storage settings")
    if ring:
        check(info["ring_start_pct"] == 94 and info["async_reclaim"] == info["coalesce_reclaim"] == 1,
              "reclamation policy")
    if dense:
        check(r["marker_refusals"] >= 0, "marker refusals")
    gets = sum(o["async_gets"] + o.get("ring_inline_gets", 0) for o in owners)
    timing = schedule(suite, mode) if suite in WINDOW_SUITES else None
    accepted, refused = check_capacity(r, count, mix, True, gets,
                                       spin_us=90 if mode == "90us" else 60,
                                       poll_workers=2 if mode == "poll" or timing else 0,
                                       dispatch=suite == "dispatch", schedule=timing)
    check(0 < r["client_cpu_ns"] and 0 <= r["LOAD"]["drain_ns"] <= r["elapsed_ns"] - r["plan"]["seconds"] * 10**9
          and 0 < r["GET"]["rtt_p99_ns"] <= r["GET"]["p99_ns"] and
          0 <= r["GET"]["dispatch_p99_ns"] <= r["GET"]["p99_ns"], "client timing")
    for o in owners:
        leaders = o["async_commits"] - o["keys"]
        check(o["inflight"] == 0 and o["storage_refusals"] >= 0 and
              o["probe_reads"] == leaders + o["storage_refusals"] and
              0 <= o["joined_sets"] <= 7 * leaders and 0 <= o["forwarded"] <=
              o["async_gets"] + o.get("ring_inline_gets", 0) + o["async_commits"] +
              o["joined_sets"] + o["storage_refusals"], "owner counts")
        check(("pipe_signals" in o) == adaptive and o.get("pipe_signals", 0) >= 0, "wake mode")
        if front:
            check(info["resume_gets"] == int(mode != "wait") and
                  ("ring_resumed_gets" in o) == (mode != "wait") and
                  0 <= o.get("ring_resumed_gets", 0) <= o["async_gets"] + o["ring_inline_gets"],
                  "resumed reads")
        if suite in QUEUED_SUITES:
            check(info["queued_commit_gets"] == int(mode != "commit") and
                  ("ring_queued_commit_gets" in o) == (mode != "commit") and
                  o.get("ring_queued_commit_gets", 0) >= 0, "queued publication reads")
        if suite in COMMIT_SUITES:
            extra = o.get("ring_before_clean_gets", 0) + o.get("ring_queued_commit_gets", 0)
            check(info["commit_gets"] == int(mode != "clean") and
                  ("ring_before_clean_gets" in o) == bool(info["commit_gets"]) and
                  0 <= o.get("ring_before_clean_gets", 0) <= extra <= info["read_depth"] * leaders and
                  extra + o["ring_resumed_gets"] <=
                  o["async_gets"] + o["ring_inline_gets"], "reads before cleaning")
        if suite in ("pace", *PACED_SUITES):
            check(info["pace_groups"] == int(mode == "paced" or suite in PACED_SUITES) and
                  ("ring_paced_groups" in o) == bool(info["pace_groups"]) and
                  0 <= o.get("ring_paced_groups", 0) <= o["async_commits"], "pacing")
        if ring:
            check(0 < o["ring_async_writes"] <= o["ring_async_extents"] <= 4 * o["ring_async_writes"]
                  and 0 <= o["ring_inline_gets"] <= o["ring_gets_completed"] <=
                  o["async_gets"] + o["ring_inline_gets"], "owner relocation and reads")
        else:
            check(o["append_extents"] > 0, "missing bank copy")
    forwarded = sum(o["forwarded"] for o in owners)
    # The listener is shared. One reactor may accept every connection and
    # never receive an inbound transfer, while forwarding to the other three.
    check(0 < forwarded == info["reactor_forwarded"] and
          sum(o.get("pipe_signals", 0) for o in owners) <= 2 * forwarded, "routing or signals")
    writes = count + accepted
    check(sum(o["storage_refusals"] for o in owners) == refused == info["storage_refusals"]
          and sum(o["async_commits"] + o["joined_sets"] for o in owners) == writes
          and info["logical_bytes"] == writes * 8468, "mutations")
    switches, generations = info["checkpoints"], info["commit_generations"]
    check(switches > 0 and generations == switches + sum(o["async_commits"] for o in owners) and
          r["markers"] == 4 and r["reopened"] >= generations + 4 + r["markers"], "publication")
    extra = info["pages_written"] - generations - 3 * writes
    check(extra > 0 and extra % 3 == 0 and info["pages_read"] >= 3 * sum(o["async_gets"] for o in owners),
          "page traffic")
    if ring:
        check(sum(o["ring_async_commits"] for o in owners) == switches and
              3 * sum(o["ring_async_extents"] for o in owners) == extra, "relocation totals")


def report(suite, rows):
    check([r["case"] for r in rows] == order(suite), "incomplete or misordered trials")
    print("| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | "
          "Refused | In window | Good ops/s |")
    print("|---|" + "---:|" * 8)
    for r in rows:
        validate(r)
        g, load = r["GET"], r["LOAD"]
        rate = load["completed"] * 1e9 / (r["plan"]["seconds"] * 1e9 + load["drain_ns"])
        print(f"| {r['case'].split('-4-')[1]} | {g['p99_ns']/1e3:,.1f} | {g['p999_ns']/1e3:,.1f} | "
              f"{r['SET']['p99_ns']/1e3:,.1f} | {g['dispatch_p99_ns']/1e3:,.1f} | "
              f"{g['rtt_p99_ns']/1e3:,.1f} | {r['REFUSED']['samples']:,} | "
              f"{load['in_window']:,} | {rate:,.0f} |")
    print()
    policy = " Joined SETs | Groups limited |" if suite in ("pace", *PACED_SUITES) else ""
    print("| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | "
          "Maintenance commits | Engine WA |" + policy)
    print("|---|" + "---:|" * (9 if policy else 7))
    for r in rows:
        i, d = r["info"], r["DISPATCH"]
        extra = ""
        if policy:
            joined = sum(o["joined_sets"] for o in i["owners"])
            paced = sum(o.get("ring_paced_groups", 0) for o in i["owners"])
            extra = f" {joined:,} | {paced:,} |"
        signals = (sum(o["pipe_signals"] for o in i["owners"]) if i.get("adaptive_wake")
                   else 2 * i["reactor_forwarded"])
        print(f"| {r['case'].split('-4-')[1]} | {r['ticks']/r['hz']:.2f} | {r['client_cpu_ns']/1e9:.2f} | "
              f"{d['after_get']+d['after_set']:,} | {i['reactor_forwarded']:,} | {signals:,} | "
              f"{i['checkpoints']:,} | {4096*i['pages_written']/i['logical_bytes']:.2f}× |{extra}")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("suite", choices=VARIANTS)
    cli.add_argument("input", type=Path)
    cli.add_argument("--save", type=Path)
    args = cli.parse_args()
    rows = ([read(args.input / name) for name in order(args.suite)] if args.input.is_dir()
            else [json.loads(line) for line in args.input.read_text().splitlines()])
    report(args.suite, rows)
    if args.save:
        with args.save.open("x") as f:
            for row in rows:
                print(json.dumps(row, separators=(",", ":")), file=f)
