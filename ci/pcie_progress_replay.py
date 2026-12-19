# SPDX-License-Identifier: BUSL-1.1
"""Check sparse progress bounds against independently recorded client and server times."""
import argparse
from hashlib import sha256
import json
from pathlib import Path

import pcie_progress as progress
import pcie_staging as p
from cycle_ledger import expires, key_id, layout
from durable_report import check
from expiry_decisions import ROW, COUNT, KEYS, event

RESULTS = p.SOURCE.parent
SERIES = (("run", "decisions"), ("groups", "groups"), ("origins", "origins"))


def inputs():
    for folder, suffix in SERIES:
        source = RESULTS/f"docker-expiry-{suffix}.jsonl"
        rows = list(map(json.loads, source.read_text().splitlines()))
        check(len(rows) == 4, "incomplete expiry series")
        for r in rows:
            check(r["LOAD"]["completed"] == COUNT and r["plan"]["clients"] == 20
                  and r["plan"]["rate"] == p.RATE and r["plan"]["keys"] == KEYS
                  and r["plan"]["poll_workers"] == 2 and r["expiry_watch"] == 1,
                  "different replay workload")
            yield folder, r


def recording(path, r, name):
    data = (path/name).read_bytes()
    check(sha256(data).hexdigest() == r["sha256"][name], "different "+name)
    return data


def measurements(path, r):
    raw = recording(path, r, "expiry.bin")
    check(len(raw) == COUNT*ROW.size, "different server record count")
    timed = {}
    owners = layout(KEYS)
    start = r["schedule_ns"]
    for row in ROW.iter_unpack(raw):
        if row[23] != 1:
            continue
        slot = 20*row[1]+row[0]-1
        check(0 <= slot < COUNT and slot not in timed and p.is_set(slot) and expires(slot+1)
              and event(row, slot, True, owners[key_id(slot, KEYS)]) == "timed_set", "wrong SET")
        timed[slot] = (row[19]-start, row[20]-start, row[21])
    check(len(timed) == 9000, "missing SET markers")
    # Largest measured minimum delay, using the start of the clock bracket.
    target = max(sorted(timed), key=lambda i: timed[i][0]-i*p.NS)
    begin = max(0, min(58, (target+p.RATE//2)//p.RATE-1))*p.RATE
    end = begin+2*p.RATE
    client = recording(path, r, "client")
    exchanges = {}
    previous = [0]*20
    lines = (line for line in client.splitlines() if line.startswith(b"CLIENT "))
    for i, line in zip(range(COUNT), lines, strict=True):
        if not begin <= i < end:
            continue
        _, lane, seq, kind, due, sent, finish = line.split()
        sent, finish = int(sent), int(finish)
        check((int(lane), int(seq), kind, int(due)) ==
              (i%20+1, i//20, b"SET" if p.is_set(i) else b"GET", i*p.NS)
              and max(int(due), previous[i%20]) <= sent <= finish, "wrong client sequence")
        previous[i%20] = finish
        exchanges[i] = sent, finish
    selected = {i: t for i, t in timed.items() if begin <= i < end}
    check(len(selected) == 300 and all(exchanges[i][0] <= a <= b <= exchanges[i][1]
                                       for i, (a, b, _) in selected.items()), "bad brackets")
    return target, begin, end, selected, exchanges


def replay(r, target, begin, end, selected, client):
    slots = [i for i in range(begin, end) if p.is_set(i)]
    marks = {i: t for i, (_, _, t) in selected.items()}
    edges = p.precedence(slots, [])
    ceilings = progress.ceilings_for(r, begin, end)
    low, high = progress.stage_bounds(slots, marks, edges, 5, ceilings)
    events = progress.exchanges(begin, end, low, high, ceilings)
    replies, whole, lane, worker = progress.during(target, low, high, events, marks, edges)
    # No measured per-request clocks enter the estimates above apart from
    # the 300 stored wall markers and the original client maxima.
    check(all(low[i] <= a <= b <= high[i] for i, (a, b, _) in selected.items()),
          "recorded stage outside range")
    check(all(s <= client[i][0] and l <= client[i][1] <= u for i, (s, l, u) in events.items()),
          "recorded exchange outside range")
    start = target*p.NS
    check(target-20 in client, "need the preceding exchange")
    blocked = max(0, client[target-20][1]-start)
    left, right, _ = selected[target]
    verified = {i for i, (_, f) in client.items() if start < f < left}
    complete = {i for i in verified if client[i][0] > start}
    check(set(replies) <= verified and set(whole) <= complete, "unconfirmed reply")

    def measured_gap(mod):
        inside = sorted(f for i, (_, f) in client.items() if i%mod == target%mod and start < f < right)
        return max(b-a for a, b in zip([start]+inside, inside+[right]))

    check(measured_gap(20) <= lane and measured_gap(2) <= worker, "underestimated pause")
    return dict(case=r["case"], client=r["sha256"]["client"], server=r["sha256"]["expiry.bin"],
                slot=target, blocked=blocked, before_send=client[target][0]-start,
                stage=[left-start, right-start],
                lower=low[target]-start, upper=high[target]-start,
                replies=[len(replies), len(verified)], whole=[len(whole), len(complete)],
                lane=[measured_gap(20), lane], worker=[measured_gap(2), worker])


def verify(rows):
    for (folder, r), item in zip(inputs(), rows, strict=True):
        check((item["case"], item["client"], item["server"]) ==
              (r["case"], r["sha256"]["client"], r["sha256"]["expiry.bin"]), "changed recording")
        slot = item["slot"]
        a, b = item["stage"]
        check(0 <= slot < COUNT and p.is_set(slot) and expires(slot+1)
              and 0 <= item["blocked"] <= item["before_send"] <= a <= b <= r["SET"]["max_ns"]
              and 0 <= item["lower"] <= a <= b <= item["upper"] <= r["SET"]["max_ns"],
              "impossible time bounds")
        for name in ("replies", "whole", "lane", "worker"):
            left, right = item[name]
            check(0 <= left <= right <= (32000 if name in ("replies", "whole") else item["upper"]),
                  "inverted bounds")
        for i in range(2):
            check(item["whole"][i] <= item["replies"][i] and item["worker"][i] <= item["lane"][i],
                  "inconsistent subsets")
        check(item["lane"][0] <= b, "gap longer than wait")
    check(len({r["server"] for r in rows}) == len({r["client"] for r in rows}) == 12, "duplicate")


def report(rows):
    print("| Run | SET slot | Stage delay ms | Prior reply ms | Ready to send ms | Send to stage ms | Complete exchanges, bound / seen | "
          "Worker gap ms, seen / bound |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|")
    for n, r in enumerate(rows, 1):
        gap, limit = r["worker"]
        lower, actual = r["whole"]
        other = r["before_send"]-r["blocked"]
        service = r["stage"][0]-r["before_send"]
        print(f'| {n} | {r["slot"]:,} | {r["stage"][0]/1e6:,.3f} | {r["blocked"]/1e6:,.3f} | '
              f'{other/1e6:,.3f} | {service/1e6:,.3f} | '
              f'{lower:,} / {actual:,} | {gap/1e6:,.3f} / {limit/1e6:,.3f} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path)
    source.add_argument("--results", type=Path)
    args = cli.parse_args()
    if args.collect:
        rows = [replay(r, *measurements(args.collect/folder/r["case"], r)) for folder, r in inputs()]
    else:
        rows = list(map(json.loads, args.results.read_text().splitlines()))
    verify(rows)
    if args.collect:
        for row in rows:
            print(json.dumps(row, separators=(",", ":")))
    else:
        report(rows)
