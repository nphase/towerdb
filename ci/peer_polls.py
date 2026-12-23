# SPDX-License-Identifier: BUSL-1.1
"""Count other sockets observed readable on the thread handling the longest GET."""
import argparse
from hashlib import sha256
import json
from pathlib import Path

from cycle_report import wire_order
from durable_report import check
from maintenance_report import verify as verify_trial
from pcie_queue import read
from pcie_trace import REQUEST
import queue_overlap
from request_delivery import LOAD, RATE_ERROR, SERVER, read_recording, report as delivery
from wire_hosts import same_pair


def window(target):
    # The bound is in client ns. If the client clock advances by as much
    # as 1.05 ns per server ns, only this suffix is guaranteed to follow
    # the client's write. Round inward even when the division is inexact.
    return target["write_to_poll_min_ns"] * 100 // (100 + RATE_ERROR)


def witnesses(target, origins, rows):
    pos = target["slot"]-1
    number, begin, end, readable = SERVER.unpack_from(rows, pos*SERVER.size)[:4]
    check(number == pos+1 and readable == target["readable"] and end-begin == target["poll_ns"]
          and origins[pos % 20] == target["origin"], "wrong target poll")
    # Exclude the target's own poll, even when several FDs became readable
    # in one call. Count only real POLLIN events, before TLS processing.
    start = end-window(target)
    other = []
    for i, row in enumerate(SERVER.iter_unpack(rows)):
        seq, a, b, ready = row[:4]
        check(seq == i+1 and 0 < a <= b and ready in (0, 1), "bad peer poll")
        if (ready and origins[i % 20] == target["origin"] and i % 20 != pos % 20 and
                start <= a and b < end):
            other.append([end-a, end-b, seq])
    return sorted(other, reverse=True)


def collect(folder, item, timing, overlap):
    path = folder/item["row"]["case"]
    client, trace, digest, sockets = read_recording(path)
    raw = (path/"requests.bin").read_bytes()
    check(client.hex() == timing["client_sha256"] and trace.hex() == timing["trace_sha256"]
          and digest.hex() == timing["server_sha256"] and sha256(raw).digest() == trace,
          "different client, request or socket recording")
    origins = [None]*20
    first = None
    for r in REQUEST.iter_unpack(raw):
        lane = r[0]-1
        check(0 <= lane < 20 and origins[lane] in (None, r[3]), "connection changed threads")
        origins[lane] = r[3]
        if not lane and r[1] == 0:
            first = r[5]
    target = timing["GET"]["longest"]
    target_end = SERVER.unpack_from(sockets, (target["slot"]-1)*SERVER.size)[2]
    check(first is not None and target_end-first == target["poll_return_ns"], "poll anchor")
    result = dict(case=path.name, timing=timing, overlap=overlap, origins=origins,
                  peers=witnesses(target, origins, sockets))
    verify(item, result)
    return result


def verify(item, result):
    timing = result["timing"]
    queue_overlap.verify(result["overlap"], item, timing)
    target = timing["GET"]["longest"]
    origins, peers = result["origins"], result["peers"]
    check(result["case"] == item["row"]["case"] and len(origins) == 20
          and all(type(i) is int and 0 <= i < 4 for i in origins), "wrong origin map")
    lane = (target["slot"]-1) % 20
    check(0 <= target["write_to_poll_min_ns"] <= target["rtt_ns"]-target["write_done_ns"] and
          0 < target["poll_ns"] and target["lane"] == lane+1 and target["origin"] == origins[lane] and target["readable"] == 1,
          "wrong longest request")
    prior = None
    seen = set()
    returns = [window(target)]
    lanes = set()
    for a, b, seq in peers:
        peer = (seq-1) % 20
        check(target["poll_ns"] <= b <= a <= window(target) and 1 <= seq <= LOAD and seq not in seen and
              lane != peer and origins[peer] == target["origin"], "invalid peer witness")
        if prior != (a, b):
            check(a <= returns[-1] and b < returns[-1], "overlapping or unordered polls")
            returns.append(b)
            prior = (a, b)
        lanes.add(peer)
        seen.add(seq)
    gap = max(a-b for a, b in zip(returns, returns[1:]+[0]))
    return len(lanes), len(returns)-1, gap


def report(items, results):
    check([r["row"]["case"] for r in items] == wire_order("pcie-duty"), "wrong trial schedule")
    same_pair([i["row"] for i in items], required=True)
    check(len(results) == 4, "missing paired traces")
    print("| Run | GET slot | RTT µs | Write to poll minimum µs | Server window µs | Other lanes | "
          "Distinct polls | Largest gap µs |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|")
    for item, result in zip((i for i in items if "trace" in i), results, strict=True):
        verify_trial(item)
        lanes, count, gap = verify(item, result)
        run = item["row"]["info"]["scratch_slot"]-89
        t = result["timing"]["GET"]["longest"]
        print(f'| {run} | {t["slot"]:,} | {t["rtt_ns"]/1000:,.3f} | {t["write_to_poll_min_ns"]/1000:,.3f} | '
              f'{window(t)/1000:,.3f} | {lanes} | {count} | {gap/1000:,.3f} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("schedule", type=Path)
    mode = cli.add_mutually_exclusive_group(required=True)
    mode.add_argument("--results", type=Path)
    mode.add_argument("--recordings", type=Path, nargs=2, metavar=("SERVER", "CLIENT_GAPS"))
    args = cli.parse_args()
    items = read(args.schedule)
    if args.results:
        report(items, read(args.results))
    else:
        folder, gaps = args.recordings
        for item in items:
            if "trace" in item:
                case = item["row"]["case"]
                timing = delivery(folder/case, gaps/(case+".tcp"), queue=True)
                overlap = queue_overlap.analyze(folder, item, timing)
                print(json.dumps(collect(folder, item, timing, overlap), sort_keys=True), flush=True)
