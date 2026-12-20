# SPDX-License-Identifier: BUSL-1.1
"""Compare polling gaps with earlier server work in the two local restart controls."""
import argparse
from hashlib import sha256
import json
from pathlib import Path

from durable_report import check
import exchange_bounds as eb
from pcie_trace import REQUEST, STAGES, durations, later_wait
from request_gaps import ROW, inspect

# Up to result readiness. Preparation includes any overwrite probe. The
# return handoff and server send can overlap receipt by the client.
PARTS = STAGES[:10]
BACKING = ("Container file", "tmpfs 1", "tmpfs 2")


def split(a, b, admit, ready, sent, low, high):
    """Regions of a check gap guaranteed to fall in one server phase."""
    return ((a, min(b, admit+low)), (max(a, admit+high), min(b, ready+low)),
            (max(a, ready+high), min(b, sent+low)), (max(a, sent+high), b))


def server(samples, cohort, raw, gaps):
    starts, ends, admits, ready, _ = samples
    # The schedule origin was removed from the log. On this single Linux
    # kernel only, both steady clocks have the same rate and epoch.
    low = max(a-x for a,x in zip(starts, admits, strict=True))
    high = min(b-y for b,y in zip(ends, ready, strict=True))
    check(low <= high < 0, "no common client schedule origin")
    bounds = []
    for offset in (low, high):
        costs = {op:dict.fromkeys(PARTS,0) for op in ("GET","SET")}
        for x in REQUEST.iter_unpack(raw):
            lane = x[0]-1
            due = (x[1]*20+lane)*62500
            at = x[5]+offset
            stop = x[11]+offset
            # A later scheduled GET on this lane must be at least one period away.
            if due+1250000 >= stop:
                continue
            c = costs["GET" if x[2] == 1 else "SET"]
            for name, length in zip(PARTS, durations(x)):
                if length:
                    c[name] += later_wait(cohort.due[lane],cohort.sums[lane],due,at,at+length)
                    at += length
            check(at == stop, "incomplete admission to result interval")
        bounds.append(costs)
    overlap = dict.fromkeys(("before","work","reply","after"),0)
    for j,(gap,stop) in enumerate(ROW.iter_unpack(gaps)):
        due = j*62500
        if due+1250000 >= stop:
            continue
        lane = j%20
        intervals = split(stop-gap,stop,admits[j],ready[j],samples[4][j],low,high)
        for k,(a,b) in zip(overlap, intervals, strict=True):
            if a < b:
                overlap[k] += later_wait(cohort.due[lane],cohort.sums[lane],due,a,b)
    return dict(width=high-low, low=bounds[0], high=bounds[1], overlap=overlap)


def collect(path, backing):
    row = json.loads((path/"verified").read_text())
    check(row["fixture"] == "file-nvme-tcp" and row["info"]["scratch_pcie"] == 0
          and row["case"] == path.name and "kernels" not in row, "local fixture required")
    client = (path/"client").read_bytes()
    raw = (path/"requests.bin").read_bytes()
    gap = path/"gaps.bin"
    digests = dict(client_sha256=sha256(client).hexdigest(), trace_sha256=sha256(raw).hexdigest(),
                   gaps_sha256=sha256(gap.read_bytes()).hexdigest())
    counts = inspect(gap, client, include_tail=True)
    check(all(counts[k] == v for k,v in row.pop("gaps").items()), "changed polling results")
    samples, cohorts, _, _ = eb.load(path.parent, dict(row=row, trace=digests))
    stages = server(samples, cohorts["tail"], raw, gap.read_bytes()[72:])
    return dict(backing=backing, row=row, recordings=digests, gaps=counts, server=stages)


def verify(item, backing):
    r, counts, server = item["row"], item["gaps"], item["server"]
    plan = r["plan"]
    check(item["backing"] == backing and r["fixture"] == "file-nvme-tcp" and "kernels" not in r and
          r["info"]["scratch_pcie"] == r["status"] == r["CAPACITY"]["refused"] == 0 and
          r["tls"] and r["info"]["durability"] == "durable" and r["info"]["cache_mib"] == 0 and
          r["LOAD"]["completed"] == 960000 and r["GET"]["samples"] == counts["GET"] == 816000 and
          r["SET"]["samples"] == counts["SET"] == 144000 and
          (plan["seconds"],plan["rate"],plan["poll_workers"],plan["clients"]) == (60,16000,2,20)
          and sum(r["verified_by_owner"]) == r["checked"] == plan["keys"] == 58000 and
          r["reopened"] >= r["info"]["commit_generations"] > 4, "incomplete local replay")
    check(set(item["recordings"]) == {"client_sha256","trace_sha256","gaps_sha256"}
          and all(len(bytes.fromhex(d)) == 32 for d in item["recordings"].values()), "bad digest")
    windows = r["windows"]
    check(len(windows) == 60 and windows[-1]["backlog"] == 960000-r["LOAD"]["in_window"]
          and sum(w["slow_gap"] for w in windows) == counts["GET_gap"]
          and sum(w["head_gap"] for w in windows) == counts["after_long_gap_GET"]+counts["after_long_gap_SET"]
          and all(sum(w["head_"+op.lower()] for w in windows) == counts["queued_after_"+op]
                  for op in ("GET","SET")), "different window totals")
    t = counts["tail"]
    check(0 <= t["dominated"] <= t["count"] == 8160 and 0 < t["wait"] <= t["elapsed"]
          and sum(c["wait"] for c in t["prior"].values()) == t["wait"], "different tail totals")
    for op in ("GET","SET"):
        c = t["prior"][op]
        low, high = server["low"][op], server["high"][op]
        check(0 <= c["recorded"] <= c["upper"] <= c["wait"]-c["dispatch"] and
              set(low) == set(high) == set(PARTS) and all(0 <= low[k] <= high[k] for k in PARTS)
              and sum(high.values()) <= c["wait"]-c["dispatch"], "invalid server budget")
    overlap = server["overlap"]
    check(server["width"] >= 0 and set(overlap) == {"before","work","reply","after"}
          and min(overlap.values()) >= 0 and sum(overlap.values()) <= sum(c["recorded"] for c in t["prior"].values()),
          "invalid gap decomposition")


def report(rows):
    print("| Backing | In 60 s | Drain s | GET p99 ms | RTT p99 ms | Blocked % | Queue % | Data % | Flushes % | Gap cap % |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    details = []
    for item, name in zip(rows, BACKING, strict=True):
        verify(item, name)
        row, t, s = item["row"], item["gaps"]["tail"], item["server"]
        g, load, wait = row["GET"], row["LOAD"], t["wait"]
        cap = sum(c["upper"] for c in t["prior"].values())
        def portion(*parts):
            return 100*sum(c[k] for c in s["low"].values() for k in parts)/wait
        print(f'| {name} | {load["in_window"]:,} | {load["drain_ns"]/1e9:.3f} | {g["p99_ns"]/1e6:,.3f} | '
              f'{g["rtt_p99_ns"]/1e6:.3f} | {100*wait/t["elapsed"]:.3f} | {portion("queue"):.2f} | '
              f'{portion("data"):.2f} | {portion("flush","final_flush"):.2f} | {100*cap/wait:.2f} |')
        overlap = s["overlap"]
        recorded = sum(c["recorded"] for c in t["prior"].values())
        details.append(f'| {name} | {s["width"]:,} | {100*recorded/wait:.2f} | ' +
                       " | ".join(f"{100*overlap[k]/wait:.2f}" for k in ("before","work","reply","after"))+" |")
    print()
    print("| Backing | Offset range ns | Measured % | Before % | Work % | Reply % | After % |")
    print("|---|---:|---:|---:|---:|---:|---:|")
    print(*details, sep="\n")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path, nargs=3, metavar="CASE_DIRECTORY")
    source.add_argument("--results", type=Path)
    args = cli.parse_args()
    if args.collect:
        for folder, name in zip(args.collect, BACKING, strict=True):
            result = collect(folder, name)
            verify(result, name)
            print(json.dumps(result, separators=(",",":")), flush=True)
    else:
        report(list(map(json.loads, args.results.read_text().splitlines())))
