# SPDX-License-Identifier: BUSL-1.1
"""Verify both ends of the four instrumented runs and all four controls."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import sys

from admission_report import exact_deadlines
from cycle_report import space_arm, wire_order
from durable_report import check
import queue_floor
import reply_tcp
from wire_hosts import same_pair
import wire_report


def schedule(rows):
    check([r["case"] for r in rows] == wire_order("pcie-cache"), "missing or reordered trial")
    same_pair(rows, required=True)
    check(len({r["digest"] for r in rows}) == len({r["info"]["scratch_device_pages"] for r in rows}) == 1,
          "changed device size or final ledger")
    for row in rows:
        wire_report.verify(row)
        m = row["info"]
        arm = space_arm(row["case"])
        check(row["checked"] == sum(row["verified_by_owner"]) == 58000 and
              row["CAPACITY"]["refused"] == m["storage_refusals"] == row["status"] == 0 and
              row["SET"]["samples"] == 144000 and row["GET"]["samples"] == 816000 and
              m["scratch_slot"] == arm["slot"] and m["cache_mib"] == 4*arm["cache"] and
              m["scratch_descriptor_pages"] == 512 and row["reopened_cache_mib"] == 0 and
              bool(row["plan"].get("poll_gaps")) == arm["trace"], "incomplete SSD run")


def verify(items):
    rows = [x["row"] for x in items]
    schedule(rows)
    seen = set()
    for item, row in zip(items, rows, strict=True):
        digest = item["client_sha256"]
        check(len(digest) == 64 and bytes.fromhex(digest).hex() == digest and digest not in seen,
              "bad or duplicated client digest")
        seen.add(digest)
        traced = space_arm(row["case"])["trace"]
        check(("tcp" in item) == traced, "unexpected or missing socket recording")
        if traced:
            check(item["tcp"]["client_sha256"] == digest, "different client capture")
            check("io" in item["tcp"] and ("backlog" in item["tcp"]) == bool(item["tcp"]["tail"]["scheduled"]), "missing backlog")
            reply_tcp.verify(row, item["tcp"])


def collect(folder, probes):
    rows = [json.loads((folder/case/"verified").read_text()) for case in wire_order("pcie-cache")]
    schedule(rows)
    wire_report.check_clients(rows, folder)
    items = []
    for row in rows:
        case = row["case"]
        path = folder/case
        item = dict(row=row, client_sha256=sha256((path/"client").read_bytes()).hexdigest())
        if space_arm(case)["trace"]:
            print("Checking", case, file=sys.stderr, flush=True)
            item["tcp"] = reply_tcp.report(path, probes/(case+".tcp"), probes/(case+".bin"),
                                           queue_phases=True)
            reply_tcp.verify(row, item["tcp"])
        items.append(item)
    verify(items)
    return items


def tables(items):
    yield "| Run | MiB | Trace | GET p99 µs | RTT p99 µs | 8 KiB GET p99 µs | Probe p99 µs | Late GETs | Passing seconds |"
    yield "|---:|---:|---|---:|---:|---:|---:|---:|---:|"
    for item in items:
        r = item["row"]
        d = exact_deadlines(r)
        trace = "yes" if "tcp" in item else "no"
        g = r["GET"]
        yield (f'| {r["cache_trial"]} | {r["info"]["cache_mib"]} | {trace} | {g["p99_ns"]/1000:,.1f} | '
               f'{g["rtt_p99_ns"]/1000:,.1f} | {r["GET_8192"]["p99_ns"]/1000:,.1f} | '
               f'{r["SIZ"]["p99_ns"]/1000:,.1f} | {d["late"]:,} | {60-d["missed_seconds"]} |')
    traced = [(x["row"]["cache_trial"], x["tcp"]) for x in items if "tcp" in x]
    yield ""
    yield "| Run | GET RTT misses | Both deltas zero | Changed | Open | Client during | Client between | Before send | Through next read |"
    yield "|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for i, t in traced:
        g = t["GET"]
        yield (f'| {i} | {g["late_rtt"]:,} | {g["no_change"]:,} | {g["changed"]:,} | {g["open_ends"]} | '
               f'{t["client_during"]} | {t["client_between"]} | {t["before_send"]} | {t["through_next_read"]} |')
    yield ""
    yield "| Run | RTT misses | Outside service | Outside admission to send | Outside poll to send | Unchanged | Tight | Minus one gap |"
    yield "|---:|---:|---:|---:|---:|---:|---:|---:|"
    for i, t in traced:
        counts = [sum(group[k] for group in t["outside"].values()) for k in reply_tcp.OUTSIDE]
        yield f"| {i} | " + " | ".join(f"{n:,}" for n in counts) + " |"
    yield ""
    yield "| Run | Slowest scheduled GET ms | Prior wait ms | Own RTT ms | Queue head | Head RTT ms | Max GET RTT ms | Max SET RTT ms |"
    yield "|---:|---:|---:|---:|---|---:|---:|---:|"
    for i, t in traced:
        g, first = t["slowest_get"], t["first"]
        yield (f'| {i} | {g["elapsed_ns"]/1e6:.3f} | {g["prior_ns"]/1e6:.3f} | {g["rtt_ns"]/1e6:.3f} | '
               f'{first["kind"]} {first["slot"]:,} | {first["rtt_ns"]/1e6:.3f} | '
               f'{t["longest_rtt_get"]["rtt_ns"]/1e6:.3f} | {t["longest_rtt_set"]["rtt_ns"]/1e6:.3f} |')


    yield ""
    yield "| Run | GETs ≥47.186 ms | Lanes | Prior ≥47.186 ms | RTT ≥47.186 ms | ≥80% prior | Prior wait s | Other dispatch s | Own RTT s |"
    yield "|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for i, t in traced:
        v, b = t["tail"], t.get("backlog", {})
        yield (f'| {i} | {v["scheduled"]:,} | {v["lanes"]} | {v["prior"]:,} | {v["rtt"]:,} | '
               f'{v["dominated"]:,} | {b.get("prior", 0)/1e9:,.3f} | {b.get("dispatch", 0)/1e9:,.3f} | '
               f'{b.get("rtt", 0)/1e9:,.3f} |')
    yield ""
    yield "| Run | Earlier op | RTT cost s | RTT ≥5 ms s | Counter changes s | Largest gap s | Before s | Queue s | Data s | Descriptor s | After s |"
    yield "|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for i, t in traced:
        if "backlog" not in t:
            continue
        for kind in ("GET", "SET"):
            op = t["backlog"][kind]
            d, s = op["diagnostic"], op["stages"]
            values = (op["wait"], d["five_ms"], d["changed"], d["gap"],
                      s["before"], s["queue"], s["data"], s["descriptor"], s["after"])
            yield f"| {i} | {kind} | " + " | ".join(f"{n/1e9:,.3f}" for n in values) + " |"


    yield ""
    yield "| Run | Data ≥250 µs | Descriptor ≥250 µs | Longest ms | ≥5 ms | ≥5 ms with gaps <50 µs | All four owners s |"
    yield "|---:|---:|---:|---:|---:|---:|---:|"
    for i, t in traced:
        io = t["io"]
        long = sum(x["long"] for x in io["owners"])
        tight = sum(x["long_tight"] for x in io["owners"])
        shared = queue_floor.concurrency(io["intervals"])[4]
        yield (f'| {i} | {io["data"]:,} | {io["descriptor"]:,} | {io["longest_ns"]/1e6:.3f} | '
               f'{long:,} | {tight:,} | {shared/1e9:.3f} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    action = cli.add_mutually_exclusive_group(required=True)
    action.add_argument("--collect", nargs=2, metavar=("SERVER", "PROBES"), type=Path)
    action.add_argument("--results", type=Path)
    args = cli.parse_args()
    if args.collect:
        for item in collect(*args.collect):
            print(json.dumps(item, separators=(",", ":")))
    else:
        items = list(map(json.loads, args.results.read_text().splitlines()))
        verify(items)
        print("\n".join(tables(items)))
