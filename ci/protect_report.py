# SPDX-License-Identifier: BUSL-1.1
"""Validate replacement policy trials, replay all scheduled writes and account for I/O."""
from functools import lru_cache
from pathlib import Path
import sys

from cache_schedule import history
from compact_report import check, shard, table
from capacity_plan import trigger
from dispatch_report import TARGET, windows
from fill_report import check_capacity, read
from pcie_tail import bin_floor

ARCHIVE = Path(__file__).resolve().parents[1]/"docs/results/protect-cache"
ORDER = (0, 1, 1, 0)
FLOOR = 47_185_920


@lru_cache(maxsize=3)
def schedule(rate=16000, seconds=60):
    versions, reads, writes, hot, changed = history(8192, 16, rate*seconds, 512, 90)
    parts = [[0, 0, 0] for _ in range(4)]
    for k, version in enumerate(versions):
        check(not version or (version-1) % 16 == k % 16, "wrong final writer")
        owner = parts[shard(k.to_bytes(8, "little")+bytes(range(248)), 4)]
        owner[0] += 1
        owner[1] += reads[k]
        owner[2] += writes[k]
    return parts, hot, dict(updated_gets=changed, changed_keys=len(writes))


def prior_bound(r):
    d = r["DISPATCH"]
    return wait_bound(r["GET"], r["windows"], d["after_set"]+d["after_get"], d["blocked_ns"], d["other_ns"])


def window_bound(w):
    # Per-second totals omit the number of positive waits. Allow every
    # request to have waited, including those with a zero contribution.
    return wait_bound(dict(w,samples=w["gets"]), [w], w["gets"], w["blocked_ns"], w["other_ns"])


def wait_bound(get, windows, left, remaining, budget):
    # At least n//100+1 observations reach the p99 bin. Each dispatch
    # at that floor with a shorter prior wait needs other dispatch work.
    cost = bin_floor(get["dispatch_p99_ns"]) - FLOOR + 1
    ranked = max(0, get["samples"]//100 + 1 - budget//cost) if cost > 0 else 0

    # Bound total waiting even when the whole-minute p99 is low. In
    # each second sort waits by size. Each ranked wait is at most the
    # same rank of dispatch and of total elapsed time, even if the
    # underlying GETs differ. Respect the exact number of late GETs.
    ceilings = []
    for w in windows:
        n, late = w["gets"], w["late"]
        start = 0
        for end, upper in ((n//1000, w["max_ns"]), (n//100, w["p999_ns"]), (n, w["dispatch_p99_ns"])):
            slow = max(0, min(end, late)-start)
            ceilings.extend(((upper, slow), (min(upper, TARGET-1), end-start-slow)))
            start = end
    extra = []
    # Merge the seconds and intersect with whole-run ranks. Store
    # counts of equal ceilings so memory only scales with seconds.
    n, rank = get["samples"], 0
    for ceiling, count in sorted(ceilings, reverse=True):
        for end, limit in ((n//1000, get["max_ns"]), (n//100, get["p999_ns"]), (n, get["dispatch_p99_ns"])):
            use = min(left, count, max(0, end-rank))
            if not use:
                continue
            upper = min(ceiling, limit)
            remaining -= use * min(upper, FLOOR-1)
            if upper >= FLOOR:
                extra.append((upper-FLOOR+1, use))
            left -= use
            count -= use
            rank += use
    # Any positive remainder must come from waits reaching FLOOR.
    # Spend the largest potential excess first to minimize their count.
    long_waits = 0
    for bonus, slots in extra:
        if remaining <= 0:
            break
        need = min(slots, (remaining+bonus-1)//bonus)
        long_waits += need
        remaining -= need*bonus
    check(not left and remaining <= 0, "prior wait exceeds elapsed ceilings")
    return max(ranked, long_waits)


def counters(s, gets, puts, reads, written, read_bytes, group):
    occupied = s["ring_data_pages"] if group else s["checkpoint_active_pages"]-s["ring_gap_pages"]
    retired = s["ring_retired_pages"] if group else s["checkpoint_retired_pages"]
    data = s["pages_written"]-s["commit_generations"]
    check(s["async_commits"]+s["joined_sets"] == s["keys"]+puts and
          s["commit_generations"] == 1 + s["async_commits"] + s["ring_async_commits"] and
          written == (s["pages_written"]-1)*4096, "durable publication totals")
    check(3*s["keys"] <= occupied < trigger(8192, 93) and data == retired + occupied and
          data == 3*(s["keys"]+puts)+s["ring_relocated_pages"] and
          0 < s["ring_wraps"] == data//8190 and
          0 < s["ring_relocated_pages"] <= retired <= 12*s["ring_async_commits"],
          "incorrect active pages or cleanup")
    check(s["async_gets"]+s["cached_gets"]+s["unplanned_gets"] == gets and
          s["nvme_read_commands"] == reads and
          s["async_gets"]+s["probe_reads"]+s["ring_async_reads"] <= reads and
          read_bytes == 4096*(3*(reads-s["ring_async_reads"])+s["ring_reclaim_read_pages"]),
          "target read totals")


def validate(r, group, policy, hot, runtime=0, *, rate=16000):
    m, io = r["info"], r["device"]
    owners = 4 if group else 1
    keys = 2048*owners
    check(rate == 16000 or (group and rate == 4000), "unexpected rate")
    seconds, gets = (60,sum(p[1] for p in schedule(rate)[0])) if group else (4,54418)
    settings = dict(ring=1, cache_mib=4*owners, ring_cache=1, protect_cache=policy, keys=keys,
                    ring_start_pct=93, async_reclaim=1, async_probes=1, read_depth=8, group_sets=8,
                    work_budgets=1, storage_refusals=0, rejected_commands=0, durability="durable")
    check(all(m[k] == v for k,v in settings.items()), "unexpected owner settings")
    plan = r["plan"].copy()
    check(plan.pop("versioned", 0) == group, "wrong version mode")
    sets, refused = check_capacity(dict(r, plan=plan), keys, "hot" if hot else "uniform", False, gets,
                                   poll_workers=2, schedule=(rate,seconds,gets), hot_keys=hot)
    windows(r)
    check(not refused and r["elapsed_ns"] >= seconds*10**9 + r["LOAD"]["drain_ns"],
          "refused writes or incomplete traffic")
    if hot:
        check(r["GET_HOT"]["samples"] == (schedule(rate)[1] if group else 49042) and
              all(r["GET_SUM"][k] == r["GET_HOT_SUM"][k]+r["GET_COLD_SUM"][k] for k in r["GET_SUM"]),
              "hot and cold stream mismatch")
    else:
        check("GET_HOT" not in r and "GET_COLD" not in r, "unexpected split")
    if group:
        parts, _, expected = schedule(rate)
        check(m["native_mtls"] == 1 and m["shards"] == 4 and r["HISTORY"] == expected and
              r["verified"] == [p[0] for p in parts] and r["recovery_bytes"] == [0]*4,
              "wrong history or restart")
        check(len(r["start"]) == len(r["owners"]) == 4 and all(len(a) == 4 for a in io.values()) and
              sum(s["pages_written"] for s in r["owners"]) == m["pages_written"], "owner totals")
        for i, (count, lookups, puts) in enumerate(parts):
            s, start = r["owners"][i], r["start"][i]
            check(start["pages_written"] == start["commit_generations"] == 1 and
                  sum(start.values()) == 2 and s["keys"] == count and
                  s["ring_cleanup_pending"] == s["publishing"] == s["inflight"] == 0 and
                  s["nvme_flush_commands"] == 2*(s["commit_generations"]-1), "settlement or barrier totals")
            counters(s, lookups, puts, io["num_read_ops"][i], io["bytes_written"][i], io["bytes_read"][i], True)
        samples = r["owners"]
        start_reads, target_bytes = r["start_reads"], sum(io["bytes_read"])
    else:
        check(m["seastar"] == runtime and r["cold_seastar"] == 1-runtime and not r["recovery_bytes"] and
              r["reopened"] == m["commit_generations"]+1 and r["start"] ==
              dict(pages_written=1, commit_generations=1, pages_read=2, nvme_read_commands=0),
              "runtime or cold marker mismatch")
        counters(m, gets, sets, io["num_read_ops"], io["bytes_written"], io["bytes_read"], False)
        samples = [m]
        start_reads, target_bytes = 2, io["bytes_read"]
    cached = sum(s["cached_gets"] for s in samples)
    check(m["cache_page_misses"] == m["pages_read"]-start_reads == target_bytes//4096 and
          3*cached <= m["cache_page_hits"], "page accounting")
    total = sum(s["nvme_read_commands"] for s in samples)
    failures = [w for w in r["windows"] if w["late"] > w["gets"]//100]
    late = sum(w["late"] for w in r["windows"])
    wait = prior_bound(r)
    check(wait <= late and wait*FLOOR <= r["DISPATCH"]["blocked_ns"], "impossible wait floor")
    return dict(cached=cached, disk=sum(s["async_gets"] for s in samples), total=total,
                late=late, prior=wait, missed=len(failures),
                reply=sum(bin_floor(w["rtt_p99_ns"]) >= TARGET for w in failures),
                peak=max(w["backlog"] for w in r["windows"]))


def results(folder, group):
    suites = [(0,512)] if group else [(runtime,hot) for runtime in (0,1) for hot in (128,0)]
    for runtime, hot in suites:
        name = "group" if group else f"{runtime}-{hot}-4"
        for i, protect in enumerate(ORDER, 1):
            r = read(folder/f"protect-{name}-{i}")
            yield r, validate(r, group, protect, hot, runtime)


def report(folder=ARCHIVE):
    data = list(results(folder/"minute", True))
    table(["Run", "Policy", "Cached GETs", "GET reads", "Target reads", "GET p99 ms",
           "Dispatch p99 ms", "Reply p99 µs", "SETs", "Drain ms"],
          [(i, "Protected" if r["info"]["protect_cache"] else "LRU", a["cached"], a["disk"], a["total"],
            f'{r["GET"]["p99_ns"]/1e6:.3f}', f'{r["GET"]["dispatch_p99_ns"]/1e6:.3f}',
            f'{r["GET"]["rtt_p99_ns"]/1e3:.1f}', r["SET"]["samples"], f'{r["LOAD"]["drain_ns"]/1e6:.3f}')
           for i,(r,a) in enumerate(data, 1)])
    table(["Run", "Late GETs", "Missed seconds", "On reply alone", "Waited ≥47.186 ms",
           "Peak backlog", "Worst second", "Late in worst second", "Total GET time waiting on prior replies"],
          [(i, a["late"], a["missed"], a["reply"], a["prior"], a["peak"], w["second"], w["late"],
            f'{r["DISPATCH"]["blocked_ns"]/r["GET_SUM"]["elapsed_ns"]:.2%}')
           for i,(r,a) in enumerate(data, 1) for w in [max(r["windows"], key=lambda w:w["late"])]])
    table(["Protected vs LRU", "GET reads", "All reads", "Read bytes", "Write bytes"],
          [(f"{i+1} vs {j+1}", *(f"{data[i][1][k]/data[j][1][k]-1:+.2%}" for k in ("disk","total")),
            *(f'{sum(data[i][0]["device"][k])/sum(data[j][0]["device"][k])-1:+.2%}'
              for k in ("bytes_read", "bytes_written"))) for i,j in ((1,0),(2,3))])
    for name in ("short", "repeat"):
        table(["Runtime", "Keys getting 90%", "Policy", "GET reads", "All reads",
               "GET p99 µs", "Reply p99 µs", "Late GETs", "Recovered"],
              [("Seastar" if r["info"]["seastar"] else "Native", r["plan"].get("hot_keys", "Uniform"),
                "Protected" if r["info"]["protect_cache"] else "LRU", a["disk"], a["total"],
                f'{r["GET"]["p99_ns"]/1e3:,.1f}', f'{r["GET"]["rtt_p99_ns"]/1e3:,.1f}',
                a["late"], r["checked"]) for r,a in results(folder/name, False)])


if __name__ == "__main__":
    report(Path(sys.argv[1]) if len(sys.argv) > 1 else ARCHIVE)
