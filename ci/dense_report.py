# SPDX-License-Identifier: BUSL-1.1
"""Recheck circular probe counts, memory estimates and physical cold reads."""
from pathlib import Path
import sys

from compact_report import (ARCHIVE as COMPACT, FULL, LIMIT, N, PHASES, POP, aliases, check,
                            inspection, live, mixed, parse, plan, read, rows, table)
from capacity_plan import slot_count, tag_bits
from fua_report import traffic
from nvme_activity import queue_activity
from stream_check import fields

ARCHIVE = COMPACT.parent/"dense-index"


def capacity(bins):
    for owners in (4, 16, 64):
        r = plan(bins, owners, dense=True)
        total = r["slot_bytes"] + r["expiry_bytes"] + r["parent_bytes"]
        yield (owners, r["peak"], tag_bits(r["pages"], dense=True), r["slot_bytes"],
               total, 2**40-total)


def distances(hist, slots):
    # For each run of length k the final home takes one inspection,
    # the preceding home two, and the first takes k.
    check(hist and hist[0] == 0 and hist[-1] and
          all(type(c) is int and c >= 0 for c in hist), "bad segment histogram")
    remaining = total = probes = 0
    counts = []
    for i in range(len(hist)-1, 0, -1):
        remaining += hist[i]
        counts.append(remaining)
        total += remaining
        probes += i*remaining
    check(total == slots, "segment coverage")
    previous = 0
    ranks = []
    for i, n in enumerate(reversed(counts), 1):
        for p in (990, 999):
            if 1000*previous < p*total <= 1000*(previous+n):
                ranks.append(i)
        previous += n
    return (f"{probes/total:.3f}", *ranks, len(counts))


def profile(row, full, modes=("compact", "dense")):
    r = plan(full["bins"], 64, dense=True)
    n = r["peak"]
    check(all(row[k] == full[k] for k in ("first", "count", "hash_sum", "id_sum"))
          and full["count"] == LIMIT and row["owners"] == 64
          and row["owner"] == r["counts"].index(n) and row["keys"] == row["routed"] == n
          and 0 < row["workers"] <= 128, "wrong profile owner or population")
    for mode in modes:
        result = row[mode]
        slots = slot_count(n, mode == "dense", mode == "word")
        paths = result["max_crossing"]
        limit = 63 if mode == "word" else 511
        saturated = result["saturated"]
        check(result["slots"] == slots and 0 < paths <= n and (mode == "word" or paths < limit)
              and (0 < saturated <= slots if paths >= limit else saturated == 0)
              and saturated*limit <= result["probes"]-n
              and n+paths <= result["probes"] <= n+slots*paths, "invalid crossing counts")
        full_runs = result["until_empty"]
        short_runs = result["until_no_crossing"]
        check(sum(full_runs) == slots-n and sum(full_runs) <= sum(short_runs) <= slots,
              "invalid segment counts")
        # Each zero-crossing boundary partitions an occupied run.
        # Accumulate the number of homes whose search exceeds each cutoff.
        check(len(short_runs) <= len(full_runs), "longer maximum miss")
        long_full = long_short = homes_full = homes_short = 0
        for i in range(len(full_runs)-1, 0, -1):
            long_full += full_runs[i]
            long_short += short_runs[i] if i < len(short_runs) else 0
            homes_full += long_full
            homes_short += long_short
            check(homes_short <= homes_full, "longer bounded miss")
        for stop, values in (("empty", full_runs), ("zero crossings", short_runs)):
            yield (mode, f'{result["probes"]/n:.3f}', paths, stop, *distances(values, slots))


def resident(folder, full):
    routes = parse((COMPACT/"routes.json").read_text())
    check((routes["first"], routes["count"]) == (LIMIT-N, N), "wrong resident population")
    for mode in ("compact", "dense"):
        trial = read(folder/f"{mode}.json")
        dense = mode == "dense"
        size = plan(routes["bins"], 64, compact=not dense, dense=dense)
        check(trial["index"] == mode and trial["workers"] == 4 and
              all(trial[k] == routes[k] for k in ("first", "count", "hash_sum"))
              and trial["counts"] == size["counts"] and trial["bytes"] == size["slot_bytes"],
              "resident layout")
        if dense:
            pages = plan(full["bins"], 64)["pages"]
            check(trial["span"] == pages-2 and trial["tag_bits"] == tag_bits(pages, dense=True),
                  "wrong deployment span")
        for name in (*PHASES, "bounded"):
            p = trial[name]
            n = N//8 if name in ("erase", "refill") else N
            hits = n if name in ("lookup", "erase", "verify") else 0
            check(p["searches"] == n and p["hits"] == hits and p["anon_kib"]*1024 >= trial["bytes"]
                  and p["swap_kib"] == 0 and n <= p["probes"] <= n*p["maximum"]
                  and 0 <= p["extra"] <= p["probes"]-hits
                  and (0 < p["deleted"] <= n if name == "erase" else p["deleted"] == 0),
                  "incomplete index phase")
        for k in ("extra", "maximum", "probes"):
            check(trial["lookup"][k] == trial["insert"][k] and trial["bounded"][k] <= trial["miss"][k],
                  "wrong comparison")
        yield trial


def spans(trials, bins):
    sizes = [plan(bins, n)["pages"] for n in (4, 16, 64)]+[(1 << 39)+1]
    check(len(trials) == 8, "missing high-offset trial")
    for i, r in enumerate(trials):
        pages = sizes[i % 4]
        gap = (i % 4 + i // 4) % 3
        check(r["seastar"] is (i >= 4) and r["gap"] == gap and r["pages"] == pages and
              r["tag_bits"] == tag_bits(pages, dense=True) and r["warm"] == r["cold"] == [1, 2, 3, 3]
              and 11*4096 <= r["allocated"] < 1024*1024 and r["warm_bytes"] == 12*4096
              and r["cold_bytes"] == 0 and r["crc_rejections"] == 3 and
              r["fault_byte"] == (pages-gap-1)*4096+271, "high-offset verification")


def activity(row):
    samples = row["nvme"]
    check(len(samples) == 4, "missing initiator sample")
    for i, sample in enumerate(samples):
        for kind in ("read", "data", "descriptor", "flush"):
            n, late, slow, gap = (sample[kind+"_"+k] for k in ("commands", "late", "slow", "slow_gap"))
            check(n > 0 and 0 <= gap <= slow <= late <= n, "invalid initiator totals")
        stages = row["initial"], row["final"]
        def delta(name):
            return stages[1][name][i]-stages[0][name][i]
        check(sample["read_commands"] <= delta("num_read_ops") and
              sample["data_commands"]+sample["descriptor_commands"] <= delta("num_write_ops"),
              "initiator exceeds target")
    reads, _, flushes, *_ = queue_activity(1, row["initial"], row["final"])
    check(sum(s["flush_commands"] for s in samples) <= flushes, "missing flushes")
    groups, cleaned, moved, _, _, ratio = traffic(row)
    return (reads, sum(s["read_slow"] for s in samples),
            sum(s["read_slow"]-s["read_slow_gap"] for s in samples), groups, cleaned, moved, f"{ratio:.2f}")


def dispatch_share(path):
    total, = [fields(s.split()[1:]) for s in path.read_text().splitlines() if s.startswith("GET_SUM ")]
    wait, reply, elapsed = (total[k+"_ns"] for k in ("dispatch", "rtt", "elapsed"))
    check(wait >= 0 and reply > 0 and wait+reply == elapsed, "inconsistent GET time")
    return f"{100*wait/elapsed:.2f}%"


def report(folder):
    full = parse(FULL.read_text())
    table(["Owners", "Keys per owner", "Tag bits", "Slot bytes", "Bytes with expiry", "Bytes left in 1 TiB"],
          capacity(full["bins"]))
    table(["Layout", "Mean hit", "Max crossing", "Miss stop", "Mean miss", "p99", "p99.9", "Max miss"],
          profile(read(folder/"profile.json"), full))
    trials = list(resident(folder, full))
    table(["Layout", "Slot bytes", "Anonymous KiB", "Extra candidates on hits", "Delete markers"],
          ((r["index"], r["bytes"], r["insert"]["anon_kib"], r["lookup"]["extra"], r["erase"]["deleted"])
           for r in trials))
    table(["Layout", "Absent-key stop", "Probes", "Max probes", "Extra candidates"],
          ((r["index"], stop, r[k]["probes"], r[k]["maximum"], r[k]["extra"])
           for r in trials for stop, k in (("empty", "miss"), ("zero crossings", "bounded"))))
    inspection(folder)
    spans(rows(folder/"spans.jsonl"), full["bins"])
    aliases(rows(folder/"collisions.jsonl"), "dense")
    loads = live(rows(folder/"live.jsonl"), dense=True)
    table(["Loaded as", "Reopened as", "Load reads", "GET + PTTL reads", "Extra reads on hits", "Miss reads"],
          ((a, b, sum(r["load"]["nvme_reads"]), sum(r["verify"]["hit_reads"]),
            sum(r["verify"]["hit_reads"])-2*POP, sum(r["verify"]["nvme_reads"])-sum(r["verify"]["hit_reads"]))
           for r, a, b in zip(loads, ("dense", "compact"), ("compact", "dense"))))
    runs = list(mixed(folder/"minute", "CDDC"))
    table(["Run", "GET p99 ms", "Dispatch p99 ms", "Reply p99 ms", "Dispatch share of GET time",
           "SETs by cutoff", "Max backlog", "Drain ms"],
          ((name, f'{r["get_p99_ns"]/1e6:,.3f}', f'{g["dispatch_p99_ns"]/1e6:,.3f}',
            f'{g["rtt_p99_ns"]/1e6:,.3f}', dispatch_share(folder/"minute"/name/"stream.txt"),
            sum(r["owner_counts"]["sets_in_window"]), peak,
            f'{r["deadlines"]["drain_ns"]/1e6:,.2f}')
           for name, r, g, peak in runs))
    table(["Run", "Target reads", "Reads ≥5 ms", "Of those, all polls <250 µs apart",
           "SET groups", "Cleanups", "Relocated pages", "Bytes per SET payload byte"],
          ((name, *activity(read(folder/"minute"/name/"verified.json"))) for name, *_ in runs))


if __name__ == "__main__":
    report(Path(sys.argv[1]) if len(sys.argv) > 1 else ARCHIVE)
