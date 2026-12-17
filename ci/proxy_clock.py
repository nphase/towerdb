# SPDX-License-Identifier: BUSL-1.1
"""Join only synthetic encrypted requests. All published times are durations."""
import struct

from cycle_ledger import SIZES, expires, layout, stream, width
from durable_report import check
from route_report import routes
from stall_report import parse

VISIT = struct.Struct("=4Q")
BUDGET = 250000
STEPS = ("outside", "admission", "database", "return")
OPS = ("GET", "SET", "REFUSED")


def intervals(r, visit):
    forwarded, returned, _, _ = visit
    # The proxy may already have the reply when the server's send returns.
    # Count that overlap once. A proxy and database share CLOCK_MONOTONIC.
    # Only *durations* are compared with the client's clock.
    check(0 < forwarded <= r.admitted <= r.ready <= returned and r.ready <= r.output,
          "proxy and server event order")
    output = min(returned, r.output)
    outside = (r.finish - r.sent) - (returned - forwarded)
    check(outside >= 0, "proxy span exceeds round trip")
    return dict(outside=outside, admission=r.admitted-forwarded,
                database=output-r.admitted, **{"return": returned-output})


def bulk(size):
    return 5 + len(str(size)) + size


def frames(visit, op, key, ttl, expiring):
    _, _, sent, received = visit
    k, v = SIZES[width(key)]
    request = 13 + bulk(k)
    if op != "GET":
        request += bulk(v) + (bulk(2) + bulk(3) if ttl else 0)
        expected = 5 if op == "SET" else len(b"-OOM storage capacity reached\r\n")
        check(received == expected, "wrong SET length")
    else:
        check(received == bulk(v) or (expiring and received == 5), "wrong GET length")
    check(sent == request, "wrong request length")
    return int(op == "GET" and received == 5)


def combine(path, row):
    server = (path/"server").read_text()
    client = (path/"client").read_text()
    records, _, stats = parse(client, server, grouped=True, capacity=True)
    check(all(row[k] == v for k, v in stats.items()), "trace summaries differ")
    paths, *_ = routes(server, 4)
    data = (path/"clock").read_bytes()
    check(len(paths) == len(records) == 96000 and len(data) == VISIT.size * len(records),
          "incomplete proxy or owner trace")
    count = row["checked"]
    plan = stream(count, len(records))
    owners = layout(count)
    ttl = [False] * count
    prior, origins = [0] * 20, [None] * 20
    totals = {op: dict.fromkeys(STEPS, 0) for op in OPS}
    biggest, over = (dict.fromkeys(STEPS, 0) for _ in range(2))
    # Track each lane independently. Keep the 20 largest chains by
    # number of late GETs waiting for a predecessor, including across seconds.
    heads = [None] * 20
    chains = {}
    misses = overlap = slow = 0
    remote = [0] * 4
    for i, (r, visit) in enumerate(zip(records, VISIT.iter_unpack(data))):
        k, write = plan[i]
        path_info = paths.get((r.lane, r.seq))
        check(path_info is not None, "missing relay")
        origin, owner, posted, dequeued, released, received = path_info
        lane = r.lane - 1
        if not r.seq:
            origins[lane] = origin
        check(origins[lane] == origin and owner == owners[k] and (r.op != "GET") == write and
              (r.op == "REFUSED") == (f"s{i}" in row["REFUSED_SLOTS"]), "trace route")
        if origin == owner:
            check(not any(path_info[2:]), "unexpected relay")
        else:
            remote[owner] += 1
            check(r.admitted <= posted <= dequeued <= r.issued and
                  r.ready <= released <= received <= min(r.output, visit[1]), "relay order")
        check(prior[lane] <= visit[0], "overlapping proxy requests")
        prior[lane] = visit[1]
        misses += frames(visit, r.op, k, expires(i+1), ttl[k])
        if r.op == "SET":
            ttl[k] = expires(i+1)
        parts = intervals(r, visit)
        if not r.seq or records[i-20].finish <= r.scheduled:
            heads[lane] = i
        elif r.op == "GET" and r.finish - r.scheduled >= BUDGET:
            first = heads[lane]
            if first not in chains:
                root = records[first]
                command = VISIT.unpack_from(data, first * VISIT.size)
                chains[first] = dict(slot=first, op=root.op, behind=0, owner=owners[plan[first][0]],
                                     dispatch=root.sent-root.scheduled, ns=intervals(root, command))
            chains[first]["behind"] += 1
        overlap += r.output > visit[1]
        for stage, ns in parts.items():
            totals[r.op][stage] += ns
        if r.op == "GET" and r.finish - r.sent >= BUDGET:
            slow += 1
            biggest[max(parts, key=parts.get)] += 1
            for stage, ns in parts.items():
                over[stage] += ns >= BUDGET
    ranked = sorted(chains.values(), key=lambda c: (-c["behind"], c["slot"]))
    return dict(samples=len(records), overlap=overlap, misses=misses, forwarded=remote,
                heads=ranked[:20], chains=len(ranked), others=sum(c["behind"] for c in ranked[20:]),
                totals=totals, biggest=biggest, over=over, slow=slow)


def verify_clock(row):
    x = row["clock"]
    check(len(x["forwarded"]) == 4 and min(x["forwarded"]) >= 0 and
          sum(x["forwarded"]) <= x["samples"], "forwarding counts")
    # The preload travels over one connection with one fixed origin.
    preload = [o["forwarded"] - n for o, n in zip(row["info"]["owners"], x["forwarded"])]
    check(preload.count(0) == 1 and
          all(v in (0, m["initial"]) for v, m in zip(preload, row["model"])), "preload routing")
    check(x["samples"] == row["CAPACITY"]["offered"] == 96000 and
          x["misses"] == row["GET_MISS"]["samples"] and
          0 <= x["overlap"] <= x["samples"], "proxy trace counts")
    late = row["GET_LATE"]
    heads = x["heads"]
    check(0 <= x["others"] and 0 <= x["chains"] <= late["blocked"] and
          len(heads) == len({h["slot"] for h in heads}) == min(20, x["chains"]) and
          sum(h["behind"] for h in heads) + x["others"] == late["blocked"] and
          heads == sorted(heads, key=lambda h: (-h["behind"], h["slot"])), "backlog chain counts")
    tail = x["chains"] - len(heads)
    check(tail <= x["others"] <= tail * (heads[-1]["behind"] if heads else 0), "unlisted chains")
    schedule = stream(row["checked"], x["samples"])
    owners = layout(row["checked"])
    for h in heads:
        slot = h["slot"]
        check(0 <= slot < x["samples"]-20 and 0 < h["behind"] <= (x["samples"]-1-slot)//20,
              "backlog head position")
        k, write = schedule[slot]
        op = "REFUSED" if f"s{slot}" in row["REFUSED_SLOTS"] else "SET" if write else "GET"
        check(h["owner"] == owners[k] and h["op"] == op and set(h["ns"]) == set(STEPS)
              and min(h["ns"].values()) >= 0 and h["dispatch"] >= 0 and
              1250000 < h["dispatch"] + sum(h["ns"].values()) <= row[op]["max_ns"],
              "backlog head")
    check(x["slow"] == late["rtt_only"] + late["both"] == sum(x["biggest"].values()),
          "slow round trips")
    for counts in [x["biggest"], x["over"]]:
        check(set(counts) == set(STEPS) and all(0 <= n <= x["slow"] for n in counts.values()),
              "proxy buckets")
    for op in OPS:
        ns = x["totals"][op]
        check(set(ns) == set(STEPS) and min(ns.values()) >= 0 and
              sum(ns.values()) == row[op+"_SUM"]["rtt_ns"], "proxy time balance")
    check(all(x["over"][k]*BUDGET <= x["totals"]["GET"][k] for k in STEPS), "proxy slow times")


def print_clock(r):
    x = r["clock"]
    fields = [r["case"].split("-")[1] + " " + r["case"][-1],
              f'{r["GET"]["p99_ns"]/1000:,.1f}', f'{x["slow"]:,}']
    fields.extend(f'{x["biggest"][s]:,}' for s in STEPS)
    fields.extend(f'{x["totals"]["GET"][s] / r["GET"]["samples"] / 1000:.1f}' for s in STEPS)
    print("| " + " | ".join(fields) + " |")
