# SPDX-License-Identifier: BUSL-1.1
"""Measure recovery of one delayed lane and continuous load on the 15 other lanes."""
import argparse
import json
from pathlib import Path

from accept_report import validate as validate_tower
from durable_report import check
from route_report import load as load_tower
from stall_report import client_records

ORDER = [f"pause-{1 if arm.startswith('redis') else 4}-{mix}-{mode}-{arm}"
         for mix in ("uniform", "hot") for mode in ("plain", "trace")
         for arm in ("redis-1", "rotate-1", "rotate-2", "redis-2")]


def catch_up(rows, i, stride):
    # The first verified reply no later than its successor's target
    # frees the lane. There is no scheduled successor to the last row.
    for j in range(i, len(rows) - stride, stride):
        if rows[j].finish <= rows[j + stride].scheduled:
            return j
    return None


def recovery(client):
    rows, stats = client_records(client, grouped=True)
    records = [line.split()[1:] for line in client.splitlines() if line.startswith("PAUSE ")]
    check(len(records) == 1, "missing or duplicated pause")
    i, us, begin, end = map(int, records[0])
    stride = stats["plan"]["clients"]
    check((stride, i, us) == (16, 96000, 5000) and i + stride < len(rows), "pause plan")
    first = rows[i]
    check(max(first.scheduled, rows[i-stride].finish) <= begin <= end <= first.sent and
          end - begin >= us * 1000, "pause interval")
    free = catch_up(rows, i, stride)
    result = dict(slot=i, requested_us=us, begin=begin, end=end,
                  already_blocked=max(0, rows[i-stride].finish - first.scheduled),
                  sent=first.sent, finish=first.finish,
                  blocked=(free-i)//stride if free is not None else (len(rows)-1-i)//stride,
                  caught=rows[free].finish if free is not None else None)
    others = [r for r in rows if r.lane != 1 and r.op == "GET"]
    delays = sorted(r.finish - r.scheduled for r in others)
    result.update(other_gets=len(delays), other_late=sum(d >= 250000 for d in delays),
                  other_p99_ns=delays[(99*len(delays)-1)//100])
    # On a free lane, only dispatch and round trip make up the initial
    # miss. Measure subsequent occupied arrivals separately, including SETs.
    chains = dict(dispatch=0, roundtrip=0, censored=0, occupied=0, longest=0)
    for j, r in enumerate(rows[:-stride]):
        if r.lane == 1 or r.finish <= rows[j+stride].scheduled:
            continue
        if r.seq and rows[j-stride].finish > r.scheduled:
            continue
        after = catch_up(rows, j, stride)
        length = ((after if after is not None else len(rows)-1)-j)//stride
        chains["censored"] += after is None
        chains["occupied"] += length
        chains["longest"] = max(chains["longest"], length)
        chains["dispatch" if r.sent - r.scheduled >= r.finish - r.sent else "roundtrip"] += 1
    result["other_chains"] = chains
    return stats, result


def load(path):
    if "-trace-" not in path.name:
        return load_tower(path)
    client = (path / "client").read_text()
    stats, diagnostics = recovery(client)
    if "-redis-" in path.name:
        row = json.loads((path / "result").read_text())
        check(row["case"] == path.name and "TRACE_END" not in (path / "server").read_text(),
              "wrong control")
        row.update(stats)
    else:
        row = load_tower(path)
        check(all(row[k] == v for k, v in stats.items()), "trace mismatch")
    row["recovery"] = diagnostics
    return row


def verify(row):
    _, width, mix, mode, arm, _ = row["case"].split("-")
    check(row["client_cpu_ns"] > 0 and row["ticks"] > 0 and row["hz"] > 0 and
          row["elapsed_ns"] >= 6*10**9, "CPU accounting")
    if arm == "redis":
        m = row["info"]
        plan = dict(keys=4096, value_bytes=8192, clients=16, rate=32000, seconds=6)
        if mix == "hot":
            plan.update(hot_keys=128, hot_percent=90)
        check(row["plan"] == plan and row["checked"] == m["keys"] == 4096 and
              width == "1" and m["redis"] and m["cpu"] == 2 and
              m["errors"] == m["saves"] == m["aof"] == 0 and "trace" not in row,
              "wrong control")
        check(row["LOAD"]["completed"] == 192000 and 0 < row["LOAD"]["in_window"] <= 192000 and
              row["LOAD"]["drain_ns"] >= 0 and m["gets"] == row["GET"]["samples"] == 163122 and
              m["sets"] == row["SET"]["samples"] + 4096 == 32974, "Redis command accounting")
        for op in ("GET", "SET"):
            t = row[op + "_SUM"]
            check(t["elapsed_ns"] == t["dispatch_ns"] + t["rtt_ns"] and
                  0 < row[op]["p50_ns"] <= row[op]["p99_ns"] <= row[op]["p999_ns"], "client totals")
    else:
        validate_tower(row)
        if mode == "trace":
            for p in row["trace"]["polling"]:
                check(0 <= p["long_copy_ns"] <= min(p["long_wall_ns"], p["copy_ns"]) and
                      p["copy_ns"] <= p["total_ns"] and
                      0 <= p["long_concurrent"] <= min(p["concurrent"], p["over_10ms"]) and
                      p["concurrent"] <= p["gaps"] and
                      0 <= p["over_wall"] <= p["gaps"] and 0 <= p["long_low_cpu"] <=
                      p["low_cpu"] <= p["gaps"] - p["over_wall"] and
                      p["long_low_cpu"] <= p["over_10ms"] and
                      0 <= p["long_cpu_ns"] <= p["cpu_ns"] and
                      p["over_10ms"] * 10000001 <= p["long_wall_ns"] <= p["total_ns"] and
                      bool(p["long_wall_ns"]) == bool(p["over_10ms"]), "thread time accounting")
    check(("recovery" in row) == (mode == "trace"), "wrong pause control")
    if mode == "trace":
        r = row["recovery"]
        check(r["requested_us"] == 5000 and r["slot"] == 96000 and
              3*10**9 + r["already_blocked"] <= r["begin"] <= r["end"] - 5000000 and
              0 <= r["already_blocked"] and r["end"] <= r["sent"] <= r["finish"], "pause duration")
        check(10 <= r["blocked"] <= 5999, "occupied slots")
        if r["caught"] is None:
            check(r["blocked"] == 5999, "incomplete recovery")
        else:
            slot = 3*10**9 + r["blocked"] * 500000
            check(r["blocked"] < 5999 and r["finish"] <= r["caught"] and
                  slot < r["caught"] <= slot + 500000, "incorrect catch-up time")
        c = r["other_chains"]
        check(0 <= r["other_late"] <= r["other_gets"] <= 163122 and
              r["other_p99_ns"] > 0 and min(c.values()) >= 0 and
              c["censored"] <= min(15, c["dispatch"] + c["roundtrip"]) and
              c["dispatch"] + c["roundtrip"] <= c["occupied"] <= 15*11999 and
              c["longest"] <= min(11999, c["occupied"]), "other lane accounting")


def report(rows):
    check([r["case"] for r in rows] == ORDER, "missing trials")
    print("| Run | GET P99 | SET P99 | Dispatch P99 | RTT P99 | In window | Ops/s | Client CPU | Server CPU |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for row in rows:
        verify(row)
        g, load = row["GET"], row["LOAD"]
        vals = [g["p99_ns"], row["SET"]["p99_ns"], g["dispatch_p99_ns"], g["rtt_p99_ns"]]
        rate = 192000 * 1e9 / (6e9 + load["drain_ns"])
        server = row["ticks"] * 1e6 / row["hz"] / 196096
        client = row["client_cpu_ns"] / 1000 / 196096
        print(f"| {row['case'][8:]} | " + " | ".join(f"{v / 1000:,.1f}" for v in vals) +
              f" | {load['in_window']:,} | {rate:,.0f} | {client:.2f} | {server:.2f} |")
    print()
    print("| Traced run | Wait before pause | Pause | Missed slots | Catch-up after wake | Other GET P99 | Dispatch starts | RTT starts | Longest chain |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for row in rows:
        if "recovery" in row:
            r = row["recovery"]
            c = r["other_chains"]
            caught = "unfinished" if r["caught"] is None else f"{(r['caught']-r['end'])/1000:,.1f}"
            print(f"| {row['case'][8:]} | {(r['begin']-3e9)/1000:,.1f} | "
                  f"{(r['end']-r['begin'])/1000:,.1f} | {r['blocked']:,} | {caught} | "
                  f"{r['other_p99_ns']/1000:,.1f} | {c['dispatch']:,} | {c['roundtrip']:,} | "
                  f"{c['longest']:,} |")
    print()
    print("| TowerDB run | Gaps | Low CPU | Wall ms | CPU ms | Copy ms | Over 10 ms | Long and low CPU | Long and concurrent | Longest ms |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for row in rows:
        if "trace" in row:
            p = row["trace"]["polling"]
            def total(key):
                return sum(owner[key] for owner in p)
            print(f"| {row['case'][8:]} | {total('gaps'):,} | {total('low_cpu'):,} | "
                  f"{total('total_ns')/1e6:,.2f} | {total('cpu_ns')/1e6:,.2f} | "
                  f"{total('copy_ns')/1e6:,.2f} | {total('over_10ms'):,} | "
                  f"{total('long_low_cpu'):,} | {total('long_concurrent'):,} | "
                  f"{max(s['max_ns'] for s in p)/1e6:,.2f} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("source", type=Path)
    cli.add_argument("--save", type=Path)
    args = cli.parse_args()
    if args.source.is_dir():
        rows = [load(args.source / case) for case in ORDER]
    else:
        rows = [json.loads(line) for line in args.source.read_text().splitlines()]
    report(rows)
    if args.save:
        with args.save.open("x") as f:
            for row in rows:
                print(json.dumps(row, separators=(",", ":")), file=f)
