# SPDX-License-Identifier: BUSL-1.1
"""Check exclusive, per-owner time between socket polls on the local SPDK fixture."""
import argparse
import json
from pathlib import Path

from accept_report import validate
from durable_report import check
from route_report import load

FIELDS = ("other", "sockets", "inbox", "progress", "command", "drain", "maintenance",
          "source_probe", "shadow_probe", "shadow_append", "shadow_publish")
ORDER = [f"work-{n}-{mix}-{setting}" for n in (2, 4)
         for mix in ("uniform", "hot")
         for setting in ("plain-rotate-1", "trace-rotate-1", "trace-rotate-2", "plain-rotate-2")]


def vector(values):
    check(len(values) == len(FIELDS) and min(values) >= 0, "work counters")
    return dict(zip(FIELDS, values))


def breakdown(server, n):
    gaps, owners, header, end = {}, {}, [], []
    for line in server.splitlines():
        if line.startswith("OWNER_") and " GAP " in line:
            owner, _, start, finish, cpu = line.split()
            key = int(owner[6:]), int(start)
            check(0 <= key[0] < n and key not in gaps and int(cpu) >= 0 and
                  int(finish) - key[1] >= 250000, "bad profiled gap")
            gaps[key] = int(finish) - key[1]
        elif line.startswith("WORK_FIELDS "):
            header.append(tuple(line.split()[1:]))
        elif line.startswith("WORK_TOTAL "):
            owner, passes, active, *values = map(int, line.split()[1:])
            check(0 <= owner < n and owner not in owners, "work owner")
            owners[owner] = dict(passes=passes, active_ns=active,
                                 ns=vector(values[:len(FIELDS)]), calls=vector(values[len(FIELDS):]))
        elif line.startswith("WORK_END "):
            _, value = line.split()
            end.append(int(value))
    check(header == [FIELDS] and end == [len(gaps)] and len(owners) == n, "work coverage")
    for item in owners.values():
        for name in ("gap_ns", "long_ns", "largest", "dominant"):
            item[name] = dict.fromkeys(FIELDS, 0)
    for line in server.splitlines():
        if not line.startswith("WORK "):
            continue
        owner, start, *values = map(int, line.split()[1:])
        elapsed = gaps.pop((owner, start), None)
        check(elapsed == sum(values), "gap time mismatch")
        sample = vector(values)
        target = owners[owner]
        for k, v in sample.items():
            target["gap_ns"][k] += v
            if elapsed > 10**7:
                target["long_ns"][k] += v
        if elapsed > sum(target["largest"].values()):
            target["largest"] = sample
        target["dominant"][max(sample, key=sample.get)] += 1
    check(not gaps, "missing work records")
    return [owners[i] for i in range(n)]


def read(path):
    row = load(path)
    server = (path / "server").read_text()
    if "-trace-" in path.name:
        row["work"] = breakdown(server, row["info"]["shards"])
    else:
        check(not any(s.startswith(("WORK_", "WORK ")) for s in server.splitlines()), "unexpected recorder")
    return row


def verify(work, polling):
    check(len(work) == len(polling), "missing owners")
    for item, polls in zip(work, polling):
        for name in ("ns", "calls", "gap_ns", "long_ns", "largest", "dominant"):
            check(set(item[name]) == set(FIELDS) and min(item[name].values()) >= 0, "work fields")
        calls = item["calls"]
        check(item["passes"] == calls["inbox"] == calls["progress"] == calls["sockets"]
              and item["passes"] >= max(1, polls["gaps"]) and not calls["other"], "poll counts")
        check(sum(item["ns"].values()) == item["active_ns"] and
              sum(item["gap_ns"].values()) == polls["total_ns"] and
              sum(item["long_ns"].values()) == polls["long_wall_ns"] and
              sum(item["largest"].values()) == polls["max_ns"] and
              sum(item["dominant"].values()) == polls["gaps"], "work time totals")
        for k in FIELDS:
            check(max(item["long_ns"][k], item["largest"][k]) <= item["gap_ns"][k] <= item["ns"][k]
                  and (k == "other" or calls[k] or not item["ns"][k]), "work time bounds")


def totals(work, name):
    return {k: sum(item[name][k] for item in work) for k in FIELDS}


def validate_work(r):
    validate(r)
    check(("work" in r) == ("trace" in r), "unexpected work trace")
    if "work" in r:
        verify(r["work"], r["trace"]["polling"])
        calls = totals(r["work"], "calls")
        # INFO and final markers can contribute a little extra work.
        check(calls["source_probe"] >= r["SET"]["samples"] and
              calls["shadow_probe"] >= calls["shadow_append"] > 0 and
              calls["shadow_publish"] >= r["info"]["checkpoints"], "missing storage events")


def report(rows):
    check([r["case"] for r in rows] == ORDER, "work trial order")
    print("| Case | GET P99 | SET P99 | GET RTT P99 | In window | Ops/s | Server CPU µs/op | Switches |")
    print("|---|" + "---:|"*7)
    for r in rows:
        validate_work(r)
        g, s = r["GET"], r["SET"]
        cpu = r["ticks"] * 1e6 / r["hz"] / 196096
        rate = 192000 * 1e9 / (6e9 + r["LOAD"]["drain_ns"])
        print(f"| {r['case'][5:]} | {g['p99_ns']/1000:,.1f} | {s['p99_ns']/1000:,.1f} | "
              f"{g['rtt_p99_ns']/1000:,.1f} | {r['LOAD']['in_window']:,} | {rate:,.0f} | "
              f"{cpu:.2f} | {r['info']['checkpoints']} |")
    print()
    print("| Traced run | Gaps | Wall ms | CPU ms | Source probe ms | Shadow probe ms | Shadow append ms | Longest ms | Largest part |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---|")
    traces = [r for r in rows if "work" in r]
    combined = []
    for r in traces:
        work = r["work"]
        combined.extend(work)
        sums = totals(work, "gap_ns")
        peak = max((i["largest"] for i in work), key=lambda s: sum(s.values()))
        cpu = sum(p["cpu_ns"] for p in r["trace"]["polling"])
        print(f"| {r['case'][5:]} | {r['trace']['gaps']:,} | {sum(sums.values())/1e6:,.2f} | "
              f"{cpu/1e6:,.2f} | {sums['source_probe']/1e6:,.2f} | {sums['shadow_probe']/1e6:,.2f} | "
              f"{sums['shadow_append']/1e6:,.2f} | {sum(peak.values())/1e6:,.2f} | "
              f"{max(peak, key=peak.get)} |")
    print()
    print("| Work | Calls | All ms | Gaps ms | Share of gap time | Gaps led | Above 10 ms |")
    print("|---|" + "---:|"*6)
    calls, active, gaps, count, long = [totals(combined, k) for k in
                                        ("calls", "ns", "gap_ns", "dominant", "long_ns")]
    wall = sum(gaps.values())
    for k in sorted(FIELDS, key=gaps.get, reverse=True):
        print(f"| {k} | {calls[k]:,} | {active[k]/1e6:,.2f} | {gaps[k]/1e6:,.2f} | "
              f"{gaps[k]/wall if wall else 0:.1%} | {count[k]:,} | {long[k]/1e6:,.2f} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("input", type=Path)
    cli.add_argument("--save", type=Path)
    args = cli.parse_args()
    rows = ([read(args.input / name) for name in ORDER] if args.input.is_dir()
            else [json.loads(line) for line in args.input.read_text().splitlines()])
    report(rows)
    if args.save:
        with args.save.open("x") as f:
            for row in rows:
                print(json.dumps(row, separators=(",", ":")), file=f)
