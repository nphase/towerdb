# SPDX-License-Identifier: BUSL-1.1
"""Validate resident capacity, tag precision and cold SPDK evidence."""
import json

from compact_report import FULL, LIMIT, POP, aliases, check, live, mixed, parse, plan, read, rows, table
from capacity_plan import MASK
from dense_report import activity, dispatch_share, profile
from stream_check import fields, verify

ARCHIVE = FULL.parent/"word-index"
SPAN = 6_250_437_158
SAMPLE = 8_000_000
WIDTHS = (8, 10, 12, 14, 16)


def address_sum(counts, keys, span):
    # The first record has a three-page read hint. Each next record
    # advances three pages and every sixteenth record carries a TTL.
    base = (span - 3*keys)*4096 + 2 + (6 << 51)
    return sum(n*base + 3*4096*n*(n-1)//2 + ((n+15)//16)*(1 << 54) for n in counts) & MASK


def resident(runs, routes, absent):
    check([r["stage"] for r in runs] == ["fill", "verify", "miss"], "incomplete scan")
    sizing = plan(routes["bins"], 64, word=True)
    counts, keys = sizing["counts"], sizing["peak"]
    check(routes["first"] == 0 and routes["count"] == LIMIT and sizing["pages"] == SPAN+2,
          "unexpected routing fixture")
    expiry = sizing["expiry_bytes"] + sizing["parent_bytes"]
    total = sizing["slot_bytes"] + expiry
    previous = 0
    data = []
    for r in runs:
        n = LIMIT if r["stage"] != "miss" else (LIMIT+1023)//1024
        check(r["count"] == LIMIT and r["keys"] == keys and r["owners"] == 64 and
              r["workers"] == 32 and r["span"] == SPAN and r["tag_bits"] == 8 and
              r["slots"]*8 == r["bytes"] == sizing["slot_bytes"] and r["expiry_bytes"] == expiry,
              "inconsistent layout")
        check(r["rss_kib"] >= r["anon_kib"] >= (total+1023)//1024 and r["swap_kib"] == 0,
              "cannot establish residency")
        check(r["entries"] == sum(r["counts"]) == n and len(r["counts"]) == 64 and min(r["counts"]) > 0
              and 1 <= r["longest"] <= r["slots"]//64 and n <= r["probes"] <= n*r["longest"]
              and 0 <= r["extra"] <= r["probes"] - (n if n == LIMIT else 0)
              and r["elapsed_ms"] > previous, "incomplete pass")
        if n == LIMIT:
            check(r["counts"] == counts and r["hash_sum"] == routes["hash_sum"] and
                  r["location_sum"] == address_sum(counts, keys, SPAN) and
                  r["expiring"] == sum((k+15)//16 for k in counts), "wrong route, address or TTL")
            check(all(r[k] == runs[0][k] for k in ("probes", "longest", "extra")), "probe drift")
        else:
            check(r["expiring"] == r["location_sum"] == 0 and
                  r["hash_sum"] == absent["hash_sum"] == 601042472342937695
                  and r["counts"] == absent["counts"], "invalid misses")
        data.append((r["stage"], n, f'{(r["elapsed_ms"]-previous)/1000:,.3f}', r["anon_kib"],
                     f'{r["probes"]/n:.3f}', r["longest"], r["extra"]))
        previous = r["elapsed_ms"]
    return data


def precision(runs):
    check([r["index"] for r in runs] == ["word"] + ["word-shared"]*5, "missing comparisons")
    data = []
    for i, r in enumerate(runs):
        bits = WIDTHS[i-1]
        span = SPAN if i <= 1 else (1 << (41-bits))-1
        check(r["tag_bits"] == bits and r["span"] == span and r["first"] == LIMIT-SAMPLE and
              r["count"] == SAMPLE and r["workers"] == 4 and r["counts"] == [1998626,1998363,2002156,2000855]
              and r["hash_sum"] == 14678827555969022018 and r["bytes"] == 72077632, "precision population")
        for phase in ("insert", "lookup", "miss", "bounded", "erase", "refill", "verify"):
            s = r[phase]
            n = SAMPLE//8 if phase in ("erase", "refill") else SAMPLE
            hits = n if phase in ("lookup", "verify", "erase") else 0
            check(s["searches"] == n and s["hits"] == hits and n <= s["probes"] <= n*s["maximum"]
                  and 0 <= s["aliased"] <= min(n, s["extra"]) and s["extra"] <= s["probes"]-hits and
                  (0 < s["deleted"] <= n if phase == "erase" else s["deleted"] == 0), "precision phase")
            check(all(s[k] == runs[0][phase][k] for k in ("probes", "maximum", "deleted")), "path drift")
            if i > 1:
                check(all(s[k] <= runs[i-1][phase][k] for k in ("aliased", "extra")), "tag regression")
            if bits == 16:
                check(all(s[k] == runs[0][phase][k] for k in ("aliased", "extra")), "alignment mismatch")
        check(r["bounded"]["probes"] < r["miss"]["probes"] and
              all(r["lookup"][k] == r["insert"][k] for k in ("aliased", "extra")), "lookup accounting")
        data.append(("Aligned" if not i else "Offset 64", bits, span,
                     *(f'{r[phase]["aliased"]/SAMPLE:.4%}' for phase in ("lookup", "bounded", "verify"))))
    return data


def spans(runs):
    check(len(runs) == 8, "missing high LBA fixture")
    for i, r in enumerate(runs):
        bits = WIDTHS[i%4]
        pages = SPAN+2 if bits == 8 else (1 << (41-bits))+1
        gap = (i%4+i//4)%3
        check(r == dict(bits=bits, pages=pages, gap=gap, seastar=i >= 4, warm_bytes=12*4096, cold_bytes=0,
                        fault=(pages-3-gap)*4096 + 16 + 256 + 8192 - 1, rejected=3, packed=[1,1,2,2],
                        moved=[1,1,1,1], cold=[1,1,1,1]), "sparse record or corruption mismatch")


def recovery(runs):
    data = []
    for r in live(runs, word=True):
        s = r["verify"]
        hits = sum(s["hit_reads"])
        data.append(("Word" if s.get("word") else "Dense", POP, sum(s["controller_bytes"]),
                     hits-2*POP, sum(s["nvme_reads"])-hits))
    return data


def placement(measured, full):
    for row, modes in ((read(FULL.parent/"dense-index"/"profile.json"), ("compact", "dense")),
                       (measured, ("word",))):
        for mode, hit, maximum, stop, mean, p99, p999, longest in profile(row, full, modes):
            if stop == "zero crossings":
                yield (mode, hit, maximum, row[mode]["saturated"], mean, p99, p999, longest)


def traffic(folder):
    for name, result, get, peak in mixed(folder, "DWWD"):
        arm = folder/name
        reads, slow, regular, _, cleanings, _, ratio = activity(read(arm/"verified.json"))
        stream = arm/"stream.txt"
        timing = verify(stream, deadlines=True, timing=True)["timing"]
        late, = [fields(line.split()[1:]) for line in stream.read_text().splitlines()
                 if line.startswith("GET_LATE ")]
        replies = late["rtt_only"] + late["both"]
        yield ((name, f'{result["get_p99_ns"]/1e6:,.3f}', f'{get["dispatch_p99_ns"]/1e6:,.3f}',
                f'{get["rtt_p99_ns"]/1e6:,.3f}', dispatch_share(stream),
                f'{timing["blocked_ns"]/timing["dispatch_ns"]:.2%}', result["deadlines"]["late"], replies),
               (name, sum(result["owner_counts"]["sets_in_window"]), peak, result["deadlines"]["final_backlog"],
                f'{result["deadlines"]["drain_ns"]/1e6:,.2f}', reads, slow, regular, cleanings, ratio))


def mixed_tables(folder):
    timing, work = zip(*traffic(folder))
    table(("Run", "GET p99 ms", "Dispatch p99 ms", "Reply p99 ms", "Dispatch / GET time",
           "Prior reply / dispatch time", "Late GETs", "Reply ≥250 µs"), timing)
    table(("Run", "SETs by cutoff", "Peak backlog", "At cutoff", "Drain ms", "Target reads",
           "Initiator reads ≥5 ms", "Slow with poll gaps <250 µs", "Cleanups", "Bytes written / payload byte"), work)


def report(folder=ARCHIVE):
    spans(rows(folder/"spans.jsonl"))
    aliases(rows(folder/"collisions.jsonl"), "word")
    full = parse(FULL.read_text())
    table(("Pass", "IDs", "Seconds", "Anonymous KiB", "Probes/ID", "Longest", "Extra candidates"),
          resident(rows(folder/"resident.jsonl"), full, json.loads((folder/"misses.json").read_text())))
    table(("Layout", "Mean hit", "Max crossing", "Saturated", "Mean miss", "Miss p99", "Miss p99.9", "Max miss"),
          placement(read(folder/"profile.json"), full))
    table(("Start", "Tag bits", "Data pages", "Hits", "Misses", "Hits after refill"),
          precision(rows(folder/"precision.jsonl")))
    table(("Cold index", "Records", "Bytes written on reopen", "Extra hit reads", "Miss reads"),
          recovery(rows(folder/"live.jsonl")))
    mixed_tables(folder/"minute")


if __name__ == "__main__":
    report()
