# SPDX-License-Identifier: BUSL-1.1
"""Subtract measured intervals per GET, keeping every other duration fixed."""
import argparse
from array import array
from hashlib import sha256
import json
from pathlib import Path

from cycle_ledger import layout, stream, width, SIZES
from dispatch_report import percentile, TARGET
from durable_report import check
from pcie_trace import REQUEST, durations

DIRECTORY = Path(__file__).resolve().parents[1] / "docs/results"
BASE = DIRECTORY / "gce-pcie-commands.jsonl"
ROTATION = DIRECTORY / "gce-rotation.jsonl"
CACHE = DIRECTORY / "gce-cache.jsonl"
FIELDS = ("elapsed", "rtt", "no_queue", "no_queue_or_handoff", "no_queue_or_data",
          "no_queue_handoff_data", "outside")


STAGES = ("queue", "handoff", "data", "work", "send", "scheduled_no_queue",
          "scheduled_no_handoff", "scheduled_no_queue_handoff")


def stages(elapsed, spans):
    """Use one server clock for each disjoint GET stage. Retain all dispatch time."""
    queue = spans[2]
    handoff = spans[0] + spans[1] + spans[10] + spans[11]
    return (queue, handoff, spans[5], spans[3]+spans[9], spans[12],
            elapsed-queue, elapsed-handoff, elapsed-queue-handoff)


def subtract(elapsed, rtt, spans):
    # A local read has zero post, inbox, release and return spans. The two
    # middle cases are siblings: they each start from a queue-free RTT.
    remaining = rtt - spans[2]
    handoff = spans[0] + spans[1] + spans[10] + spans[11]
    return (elapsed, rtt, remaining, remaining-handoff, remaining-spans[5],
            remaining-handoff-spans[5], rtt-sum(spans))


def recordings(rotation=False, cache=False):
    from cycle_report import wire_order
    source = CACHE if cache else ROTATION if rotation else BASE
    items = list(map(json.loads, source.read_text().splitlines()))
    check([item["row"]["case"] for item in items] ==
          wire_order("pcie-cache" if cache else "pcie-rotation" if rotation else "pcie-commands"), "wrong input schedule")
    return [item for item in items if "commands" in item]


def summarize(values):
    ordered = sorted(values)
    return dict(p99=percentile(ordered, 9900), late=sum(v >= TARGET for v in ordered),
                ns=sum(ordered))


def analyze(folder, item):
    row, trace = item["row"], item["trace"]
    path = folder / row["case"]
    raw, client = (path/"requests.bin").read_bytes(), (path/"client").read_bytes()
    check(sha256(raw).hexdigest() == trace["trace_sha256"] and
          sha256(client).hexdigest() == trace["client_sha256"], "unmatched recording")
    n = row["plan"]["keys"]
    schedule = stream(n, 960000)
    owners = layout(n)
    offsets = [-1]*len(schedule)
    for i, sample in enumerate(REQUEST.iter_unpack(raw)):
        slot = 20*sample[1] + sample[0]-1
        check(1 <= sample[0] <= 20 and slot < len(schedule) and offsets[slot] < 0, "server order")
        offsets[slot] = i * REQUEST.size
    check(min(offsets) >= 0, "missing server samples")
    detail = "cache_trial" in row
    fields = FIELDS + STAGES if detail else FIELDS
    groups = {(size, route): [array("q") for _ in fields]
              for _, size in SIZES for route in ("local", "forwarded")}
    lines = (line.split() for line in client.splitlines() if line.startswith(b"CLIENT "))
    for slot, parts in zip(range(len(schedule)), lines, strict=True):
        key, write = schedule[slot]
        if write:
            continue
        _, lane, seq, kind, scheduled, sent, finish = parts
        at, start, stop = map(int, (scheduled, sent, finish))
        sample = REQUEST.unpack_from(raw, offsets[slot])
        check((int(lane), int(seq), kind, at) == (slot % 20+1, slot//20, b"GET", slot*62500)
              and at <= start < stop and sample[2] == 1 and sample[4] == owners[key], "GET pairing")
        spans = durations(sample)
        route = "local" if sample[3] == sample[4] else "forwarded"
        bucket = groups[SIZES[width(key)][1], route]
        values = subtract(stop-at, stop-start, spans)
        if detail:
            values += stages(stop-at, spans)
        for field, t in zip(bucket, values, strict=True):
            field.append(t)
    rows = []
    for (size, route), columns in groups.items():
        rows.append(dict(size=size, route=route, count=len(columns[0]),
                         **{name: summarize(col) for name, col in zip(fields, columns, strict=True)}))
    merged = {name: summarize(v for cols in groups.values() for v in cols[i])
              for i, name in enumerate(fields)}
    rows.append(dict(size=0, route="all", count=sum(r["count"] for r in rows), **merged))
    result = dict(case=row["case"], trace_sha256=trace["trace_sha256"],
                  client_sha256=trace["client_sha256"], groups=rows)
    verify(result, item)
    return result


def verify_stages(group, resident):
    def duration(key):
        return group[key]["ns"]

    e, r, q, h, d, b, o = map(duration, FIELDS)
    queue, handoff, data, work, send, sq, sh, sb = map(duration, STAGES)
    check(r == queue+handoff+data+work+send+o and q == r-queue and
          h == q-handoff and d == q-data and b == d-handoff and
          sq == e-queue and sh == e-handoff and sb == e-queue-handoff, "unbalanced read stages")
    for name in STAGES:
        check(set(group[name]) == {"ns", "p99", "late"} and
              all(type(v) is int for v in group[name].values()) and
              group[name]["ns"] >= group[name]["late"] * TARGET and
              group[name]["p99"] <= group[name]["ns"], "invalid stage measurements")
    for metric in ("ns", "p99", "late"):
        values = [group[name][metric] for name in STAGES]
        check(min(values) >= 0 and
              group["elapsed"][metric] >= max(values[5:7]) >= min(values[5:7]) >=
              values[7] >= group["no_queue_or_handoff"][metric] and
              max(values[:5]) <= group["rtt"][metric], "stage ordering")
        if resident:
            check(values[2] == 0, "data transfer in resident control")
        if group["route"] == "local":
            check(values[1] == 0 and values[6] == group["elapsed"][metric] and
                  values[5] == values[7], "local GET crossed cores")


def verify(result, item):
    row, trace = item["row"], item["trace"]
    check(all(result[key] == trace[key] for key in ("case", "trace_sha256", "client_sha256"))
          and not trace["GET"]["negative"], "wrong input or signed residuals")
    *groups, total = result["groups"]
    check([(g["size"], g["route"]) for g in groups] ==
          [(size, route) for _, size in SIZES for route in ("local", "forwarded")]
          and total["route"] == "all" and total["size"] == 0, "missing group")
    check(sum(g["count"] for g in groups) == total["count"] == row["GET"]["samples"],
          "wrong read count")
    for _, size in SIZES:
        check(sum(g["count"] for g in groups if g["size"] == size)
              == row[f"GET_{size}"]["samples"], "wrong width count")
    detail = "cache_trial" in row
    if detail:
        for group in result["groups"]:
            check(all(name in group for name in STAGES), "missing read stages")
            verify_stages(group, row["info"]["cache_mib"])
        check(total["queue"]["ns"] == item["queue"]["GET"]["queue"], "owner queue mismatch")
        for name in ("queue", "data", "send"):
            check(total[name]["p99"] == trace["GET"]["p99"][name], "stage p99 mismatch")
    for name in (FIELDS + STAGES if detail else FIELDS):
        for column in ("late", "ns"):
            check(total[name][column] == sum(g[name][column] for g in groups), "bad sum")
    for group in result["groups"]:
        check(group["count"] > 0 and group["elapsed"]["late"] <= group["count"], "bad group size")
        for column in ("late", "ns", "p99"):
            e, r, q, h, d, b, o = [group[name][column] for name in FIELDS]
            check(e >= r >= q >= max(h, d) and min(h, d) >= b >= o >= 0, "duration order")
            if group["route"] == "local":
                check(h == q and b == d, "local handoff")
        check(group["no_queue"]["ns"] + group["no_queue_handoff_data"]["ns"] ==
              group["no_queue_or_handoff"]["ns"] + group["no_queue_or_data"]["ns"],
              "overlapping intervals")
    for name in ("elapsed", "rtt", "outside"):
        check(total[name]["p99"] == trace["GET"]["p99"][name], "p99 mismatch")
    check(total["elapsed"]["ns"] == row["GET_SUM"]["elapsed_ns"]
          and total["rtt"]["ns"] == row["GET_SUM"]["rtt_ns"]
          and total["elapsed"]["late"] == sum(w["late"] for w in row["windows"])
          and total["rtt"]["late"] == sum(trace["budget"].values())
          and total["outside"]["late"] == trace["budget"]["outside"] + trace["budget"]["both"],
          "client or server budget mismatch")


def cache_report(results, items):
    """Show direct stage measurements, including transfer time by route and width."""
    print("| Trial | Bytes | Owner | GETs | GET p99 | Queue | Handoff | Read I/O | Send | Outside |")
    print("|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|")
    for result, item in zip(results, items, strict=True):
        verify(result, item)
        for g in result["groups"]:
            if g["size"] not in (0, 8192):
                continue
            fields = ("elapsed", "queue", "handoff", "data", "send", "outside")
            cells = " | ".join(f'{g[name]["p99"]/1000:.1f}' for name in fields)
            print(f'| {item["row"]["cache_trial"]} | {g["size"] or "all"} | '
                  f'{g["route"]} | {g["count"]:,} | {cells} |')


def report(items):
    fields = FIELDS + STAGES if "send" in items[0]["groups"][0] else FIELDS
    print("| Run | Bytes | Route | GETs | " + " | ".join(fields) + " |")
    print("|---|---:|---|" + "---:|"*(len(fields)+1))
    for i, item in enumerate(items, 1):
        for g in item["groups"]:
            cells = " | ".join(f'{g[name]["p99"]/1000:.1f}' for name in fields)
            print(f'| {i} | {g["size"] or "all"} | {g["route"]} | {g["count"]} | {cells} |')
    print()
    print("| Run | " + " | ".join(fields) + " |")
    print("|---|" + "---:|"*len(fields))
    for i, item in enumerate(items, 1):
        cells = " | ".join(f'{item["groups"][-1][name]["late"]:,}' for name in fields)
        print(f"| {i} | {cells} |")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--cache", action="store_true", help="use the page cache recordings")
    mode.add_argument("--rotation", action="store_true", help="use the descriptor rotation recordings")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path)
    source.add_argument("--results", type=Path)
    args = parser.parse_args()
    if args.collect:
        for trial in recordings(args.rotation, args.cache):
            print(json.dumps(analyze(args.collect, trial), separators=(",", ":"), sort_keys=True))
    else:
        results = list(map(json.loads, args.results.read_text().splitlines()))
        for result, trial in zip(results, recordings(args.rotation, args.cache), strict=True):
            verify(result, trial)
        report(results)
        if args.cache:
            print()
            cache_report(results, recordings(cache=True))
