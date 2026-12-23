# SPDX-License-Identifier: BUSL-1.1
"""Reconcile the longest GET wait on one ordered socket with every preceding exchange."""
import argparse
from hashlib import sha256
import json
from pathlib import Path

from durable_report import check
from pcie_queue import read
from pcie_trace import REQUEST, durations
from slow_chain import FLOOR
import queue_origins

SPACING = 1_250_000  # 20 sockets, 16,000 arrivals/s


def threshold(client):
    """Separate waiting for the previous reply from the GET's remaining latency."""
    prev = [0]*20
    summary = dict(gets=0, wait=0, total=0, prior=0, remaining=0, both=0)
    for line in client.splitlines():
        if not line.startswith(b"CLIENT "):
            continue
        _, lane, seq, op, due, sent, end = line.split()
        k = int(lane)-1
        due, sent, end = int(due), int(sent), int(end)
        check(0 <= k < 20 and max(prev[k], due) <= sent < end, "invalid exchange")
        wait = max(0, prev[k]-due)
        prev[k] = end
        if op != b"GET":
            continue
        summary["gets"] += 1
        summary["wait"] += wait
        if end-due >= FLOOR:
            prior, remaining = wait >= FLOOR, end-due-wait >= FLOOR
            summary["total"] += 1
            summary["prior"] += prior
            summary["remaining"] += remaining
            summary["both"] += prior and remaining
    return summary


def chain(client, raw, peak):
    """Account for one busy interval ending at the previous reply, excluding the waiting GET."""
    count, _, first, largest, read = peak
    start, stop = first[0], read[0]
    check(count > 0 and stop-start == count*20, "not a single socket")
    matches = {}
    for x in REQUEST.iter_unpack(raw):
        slot = x[0]-1+20*x[1]
        if start <= slot < stop and slot % 20 == start % 20:
            check(slot not in matches, "duplicate server event")
            matches[slot] = x
    check(len(matches) == count, "missing server event")
    totals = {op: dict(count=0, ns=0, queue=0, data=0, probe=0, commit=0, server=0,
                       over=0, excess=0, slack=0, maximum=0, dispatch=0) for op in ("GET", "SET")}
    prior = first[2]
    slot = start
    for line in client.splitlines():
        if not line.startswith(b"CLIENT "):
            continue
        _, lane, seq, op, due, sent, end = line.split()
        if int(lane)-1+20*int(seq) != slot:
            continue
        due, sent, end = int(due), int(sent), int(end)
        x = matches[slot]
        kind = op.decode()
        check(due == slot*62500 and (due == prior if slot == start else due < prior)
              and prior <= sent < end and kind == ("GET" if x[2] == 1 else "SET"), "disconnected queue")
        spans = durations(x)
        t = totals[kind]
        service = end-prior
        t["count"] += 1
        t["ns"] += service
        t["dispatch"] += sent-prior
        t["queue"] += spans[2]
        t["data"] += spans[5]
        t["probe"] += spans[4]
        t["commit"] += sum(spans[6:9])
        t["server"] += sum(spans)
        t["maximum"] = max(service, t["maximum"])
        t["over"] += service > SPACING
        t["excess"] += max(service-SPACING, 0)
        t["slack"] += max(SPACING-service, 0)
        prior = end
        slot += 20
        if slot == stop:
            break
    check(slot == stop and prior == read[3] and
          max(v["maximum"] for v in totals.values()) == largest[5]-largest[3],
          "wrong end or longest exchange")
    return totals


def collect(folder, item, binary):
    result = queue_origins.collect(binary, folder, item)
    client, raw = (folder/"client").read_bytes(), (folder/"requests.bin").read_bytes()
    check(sha256(client).hexdigest() == result["client"] and sha256(raw).hexdigest() == result["server"],
          "recording changed")
    result["chain"] = chain(client, raw, result["peak"])
    result["threshold"] = threshold(client)
    validate(item, result)
    return result


def validate(item, result):
    queue_origins.verify(result, item)
    t = result["threshold"]
    check(all(type(v) is int and v >= 0 for v in t.values())
          and t["gets"] == result["gets"] and t["wait"] == result["wait"]
          and t["both"] <= min(t["prior"], t["remaining"])
          and t["prior"]+t["remaining"]-t["both"] <= t["total"] <= result["late"]
          and t["prior"]*FLOOR <= t["wait"] and t["remaining"] <= result["solo_late"],
          "inconsistent threshold counts")
    length, _, first, largest, read = result["peak"]
    check(bool(t["prior"]) == (read[3]-read[2] >= FLOOR), "inconsistent maximum wait")
    check(set(result["chain"]) == {"GET", "SET"}, "missing exchange class")
    parts = result["chain"].values()
    wait = read[3]-read[2]
    for p in parts:
        n, over = p["count"], p["over"]
        check(all(type(v) is int and v >= 0 for v in p.values()) and
              over <= n and over <= p["excess"] <= over*max(0, p["maximum"]-SPACING) and
              p["slack"] <= (n-over)*SPACING and p["ns"] == n*SPACING+p["excess"]-p["slack"] and
              p["maximum"] <= p["ns"] <= n*p["maximum"] and p["dispatch"] <= p["ns"] and
              p["queue"]+p["data"]+p["probe"]+p["commit"] <= p["server"], "invalid chain totals")
    check(sum(p["count"] for p in parts) == length and
          sum(p["ns"] for p in parts) == read[3]-first[2] == length*SPACING+wait and
          max(p["maximum"] for p in parts) == largest[5]-largest[3] and
          sum(p["excess"]-p["slack"] for p in parts) == wait, "unbalanced connection time")


def report(items, results):
    pending = [(i, item) for i, item in enumerate(items, 1) if "trace" in item]
    check(len(pending) == len(results) and pending, "missing paired recordings")
    print("| Run | GET p99 ms | Without prior waits ms | Longest GET wait ms | Earlier commands | "
          "Slowest service ms | GET excess ms | SET excess ms |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|")
    for (i, item), result in zip(pending, results, strict=True):
        validate(item, result)
        count, _, _, largest, target = result["peak"]
        get, put = (result["chain"][op] for op in ("GET", "SET"))
        print(f'| {i} | {result["p99_ns"]/1e6:.3f} | {result["solo_p99_ns"]/1e6:.3f} | '
              f'{(target[3]-target[2])/1e6:.3f} | {count:,} | {(largest[5]-largest[3])/1e6:.3f} | '
              f'{(get["excess"]-get["slack"])/1e6:+.3f} | {(put["excess"]-put["slack"])/1e6:+.3f} |')

    print()
    print("| Run | GETs ≥47.186 ms | Prior wait ≥47.186 ms | Remaining ≥47.186 ms | Both | "
          "Only the sum | GETs still late at 250 µs after removing prior waits |")
    print("|---:|---:|---:|---:|---:|---:|---:|")
    for (i, _), result in zip(pending, results, strict=True):
        t = result["threshold"]
        rest = t["total"]-t["prior"]-t["remaining"]+t["both"]
        print(f'| {i} | {t["total"]:,} | {t["prior"]:,} | {t["remaining"]:,} | '
              f'{t["both"]:,} | {rest:,} | {result["solo_late"]:,} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("results", type=Path)
    mode = cli.add_mutually_exclusive_group(required=True)
    mode.add_argument("--recordings", type=Path)
    mode.add_argument("--chains", type=Path)
    cli.add_argument("--binary", type=Path, default=Path("build/queue_replay"))
    args = cli.parse_args()
    items = read(args.results)
    if args.recordings:
        for item in items:
            if "trace" in item:
                result = collect(args.recordings/item["row"]["case"], item, args.binary)
                print(json.dumps(result, separators=(",", ":")), flush=True)
    else:
        report(items, read(args.chains))
