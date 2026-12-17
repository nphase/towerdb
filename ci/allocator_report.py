# SPDX-License-Identifier: BUSL-1.1
"""Keep timing, C++ allocation diagnostics and empty-index RSS separate."""
import argparse
import json
from pathlib import Path

from dispatch_report import windows
from durable_report import check
from fill_report import check_capacity, read

MIB = 1024**2
MEM = ("glibc", "mimalloc")
MIX = ("uniform", "skew")
ARMS = ("glibc-base", "glibc-reuse", "mimalloc-reuse", "mimalloc-base")
EMPTY = [f"footprint-{mem}-{cap}" for mem in MEM for cap in (2048, 2500000, 25000000)]
METER = [f"alloc-{mix}-{arm}-meter" for mix in MIX for arm in ARMS]
TIMED = [f"alloc-{mix}-{arm}-{rep}" for mix in MIX for rep in (1, 2)
         for arm in (ARMS if rep == 1 else reversed(ARMS))]
ORDER = EMPTY + METER + TIMED
POLL = [r[:-1]+"poll"+r[-1] for r in TIMED if "-glibc-" in r]


def memory(m):
    check(0 < m["RssAnon"] <= m["VmRSS"] <= m["VmHWM"] and m["VmSize"] >= m["VmRSS"],
          "resident memory")


def footprint(r):
    _, mem, cap = r["case"].split("-")
    check(r["allocator"] == mem and r["owners"] == 4 and r["keys"] == 0 and
          r["per_owner"] == int(cap) and "meter" not in r and "plan" not in r, "idle control")
    memory(r["memory"])
    slots = int(cap) + (int(cap) + 3) // 4
    regions = (slots + 255) // 256
    total = slots * 12 + regions * 8
    while regions > 1:
        regions = (regions + 63) // 64
        total += regions * 8
    return total * r["owners"]


def validate(r):
    if r["case"].startswith("prefix-"):
        _, mix, _, rep = r["case"].split("-")
        mem, choice = "glibc", "base"
    else:
        _, mix, mem, choice, rep = r["case"].split("-")
    reuse = choice == "reuse"
    memory(r["idle"])
    memory(r["loaded"])
    check(r["loaded"]["VmHWM"] >= r["idle"]["VmHWM"] and r["allocator"] == mem and
          ("meter" in r) == (rep == "meter"), "instrumentation or allocator")
    info = r["info"]
    expected = dict(shards=4, durability="durable", ring=1, cache_mib=0, keys=4608,
                    nvme_namespace_pages=16384, nvme_shard_pages=4096, read_depth=8,
                    reactor_inbox_depth=0, rejected_commands=0, reuse_replies=int(reuse),
                    async_writes=1, async_probes=1, async_reclaim=1, coalesce_reclaim=1,
                    group_sets=8, pace_groups=1, queued_commit_gets=1, work_budgets=1,
                    adaptive_wake=1, poll_us=250, rotate_accept=1, expiry_budget=8,
                    async_expiry=1, ring_start_pct=94)
    check(all(info[k] == v for k, v in expected.items()), "server settings")
    owners = info["owners"]

    def total(k):
        return sum(o[k] for o in owners)

    check([o["cpu"] for o in owners] == [2, 4, 6, 8] and
          [o["keys"] for o in owners] == [1121, 1149, 1197, 1141] and
          sorted(o["accepted"] for o in owners) == [4, 4, 4, 5], "owners")
    accepted, refused = check_capacity(r, 4608, "hot" if mix == "skew" else mix, False,
                                       r["GET"]["samples"], poll_workers=2,
                                       schedule=(16000, 12, 163122), hot_keys=1)
    windows(r)
    check(r["client_cpu_ns"] > 0 and r["LOAD"]["drain_ns"] <= r["elapsed_ns"] - 12*10**9,
          "client counters")
    if mix == "skew":
        check(r["GET_HOT"]["samples"] == 146967 and owners[1]["async_gets"] > 146000,
              "hot key load")
    else:
        check("GET_HOT" not in r and all(35000 < o["async_gets"] < 45000 for o in owners),
              "uniform load")
    for o in owners:
        check(o["inflight"] == 0 and o["storage_refusals"] >= 0 and o["async_gets"] > 0 and
              0 <= o["joined_sets"] <= 7 * (o["async_commits"] - o["keys"]) and
              0 <= o["loans"] <= o["forwarded"] and bool(o["loans"]) == reuse, "owner counts")
    # Some reads finish inline while cleaning. The first series retained
    # only DMA submissions by owner. Always reconcile all client replies.
    gets = r["GET"]["samples"]
    if any("ring_inline_gets" in o for o in owners):
        check(all(o.get("ring_inline_gets", -1) >= 0 for o in owners) and
              total("ring_inline_gets") + total("async_gets") == gets, "inline GETs")
    check(0 < total("async_gets") <= gets and total("loans") <= gets and
          0 < total("forwarded") == info["reactor_forwarded"] <= 192000 + 4608,
          "GET or routing counts")
    writes = 4608 + accepted
    check(total("storage_refusals") == refused and info["logical_bytes"] == writes * 8468 and
          total("async_commits") + total("joined_sets") == writes, "mutations")
    gen = info["commit_generations"]
    extra = info["pages_written"] - gen - 3 * writes
    check(info["checkpoints"] > 0 and gen == 4 + total("async_commits") + info["checkpoints"] and
          extra > 0 and extra % 3 == 0 and info["pages_read"] >= 3 * total("async_gets") and
          r["markers"] == 4 and r["reopened"] >= gen + 4, "publication and restart")
    if rep == "meter":
        m = r["meter"]
        check(0 < m["cross"] <= m["frees"] and m["calls"] > 0 and
              0 <= m["wide_cross"] <= m["cross"] and 0 <= m["wide"] <= m["calls"] and
              8202 * m["wide_cross"] <= m["cross_bytes"] and 8202 * m["wide"] <= m["bytes"],
              "allocation counters")
    return total("loans")


def report(rows):
    if [r["case"] for r in rows] == POLL:
        timing(rows)
        return
    check([r["case"] for r in rows] == ORDER, "missing or misordered case")
    base = {}
    print("| Allocator | Configured keys | Index + expiry MiB | RSS MiB | Extra RSS B/key |")
    print("|---|---:|---:|---:|---:|")
    for r in rows[:len(EMPTY)]:
        fixed = footprint(r)
        rss, n = r["memory"]["VmRSS"], r["per_owner"] * 4
        low = base.setdefault(r["allocator"], rss)
        delta = "—" if n == 8192 else f"{(rss-low)/(n-8192):.3f}"
        print(f"| {r['allocator']} | {n:,} | {fixed/MIB:.2f} | {rss/MIB:.2f} | {delta} |")
    print()
    print("| Run | Reused | C++ allocations | Cross-thread frees | Cross-thread MiB | 8,202 B allocations | 8,202 B cross-thread frees |")
    print("|---|---:|---:|---:|---:|---:|---:|")
    for r in rows[len(EMPTY):len(EMPTY)+len(METER)]:
        loans = validate(r)
        m = r["meter"]
        print(f"| {r['case'][6:-6]} | {loans:,} | {m['calls']:,} | {m['cross']:,} | "
              f"{m['cross_bytes']/MIB:.1f} | {m['wide']:,} | {m['wide_cross']:,} |")
    print()
    timing(rows[-len(TIMED):])


def timing(rows):
    print("| Run | Reused | GET p99 µs | GET p99.9 ms | SET p99 µs | CPU s | Peak MiB | RSS Δ MiB | In 12 s | Refused |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        loans = validate(r)
        delta = r["loaded"]["VmRSS"] - r["idle"]["VmRSS"]
        print(f"| {r['case'][6:]} | {loans:,} | {r['GET']['p99_ns']/1000:,.1f} | "
              f"{r['GET']['p999_ns']/1e6:.2f} | {r['SET']['p99_ns']/1000:,.1f} | "
              f"{r['ticks']/r['hz']:.2f} | {r['loaded']['VmHWM']/MIB:.1f} | "
              f"{delta/MIB:+.1f} | {r['LOAD']['in_window']:,} | {r['CAPACITY']['refused']:,} |")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--save", type=Path)
    parser.add_argument("--poll", action="store_true", help="read the eight retained-vector trials")
    args = parser.parse_args()
    if args.source.is_file():
        rows = [json.loads(line) for line in args.source.read_text().splitlines()]
    else:
        rows = [json.loads((args.source / name / "result").read_text()) if name in EMPTY
                else read(args.source / name) for name in (POLL if args.poll else ORDER)]
    report(rows)
    if args.save:
        args.save.write_text("".join(json.dumps(r, separators=(",", ":"))+"\n" for r in rows))
