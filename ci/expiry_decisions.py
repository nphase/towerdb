# SPDX-License-Identifier: BUSL-1.1
"""Match SET staging and GET decisions to the scheduled encrypted workload."""
import argparse
from array import array
from collections import Counter
import hashlib
import json
import mmap
from pathlib import Path
import re
import struct

from clock_bounds import bounds
from cycle_ledger import expires, key_id, layout, requests
from cycle_report import group_probe_order, probe_queue_order, validate
from durable_report import check
from pcie_trace import durations
import queue_origins
from set_waits import SetWaits, verify_waits, wait_report

# The separate towerd_expiry binary appends monotonic brackets, wall ms,
# deadline ms, outcome and a final completion marker to the request row.
ROW = struct.Struct("<25Q")
COUNT, KEYS, MS = 960000, 7820, 1000000
KINDS = ("none", "timed_set", "planned_hit", "planned_expired", "inline_hit",
         "inline_miss", "collision_hit", "collision_miss")
MISSES = {"planned_expired", "inline_miss", "collision_miss"}
WATCH = (280324, 14094*20+4)
EARLIER = (865931, 43373*20+11)


def event(r, slot, write, owner):
    check(len(r) == 25 and r[24] == 1 and (r[0], r[1]) == (slot%20+1, slot//20)
          and r[2] == 1+write and r[3] < 4 and r[4] == owner, "incomplete or misrouted request")
    durations(r[:19])
    first, last, wall, deadline, code = r[19:24]
    if write and not expires(slot+1):
        # A plain SET can join a group or take a verified fast path.
        check(not code and not deadline, "plain SET marked as timed")
        return "none"
    check(r[6] <= first <= last <= (r[7] or r[11]) and wall > 0 and 0 < code < len(KINDS),
          "wall clock outside decision window")
    kind = KINDS[code]
    if write:
        check(kind == "timed_set" and first >= r[14] and deadline == wall+100,
              "wrong deadline at staging")
    else:
        check(code >= 2 and (code < 4 or not deadline) and (code not in (4, 5) or not r[7]),
              "unexpected GET deadline or read path")
        if code < 4:
            check((code == 3) == (0 < deadline <= wall), "stored deadline contradicts reply")
    return kind


def pair(put, get, samples):
    # This fixture assigns every key to one serial connection. For interrupted
    # captures do not silently substitute a different version or a later GET.
    key = key_id(put, KEYS)
    check(0 <= put < get < COUNT and put%20 == get%20 and expires(put+1)
          and key == key_id(get, KEYS), "unrelated SET and GET")
    def write(slot):
        return (slot%20+slot//20)%20 in (0, 7, 14)
    check(write(put) and not write(get) and not any(write(j) and key_id(j, KEYS) == key
          for j in range(put+20, get, 20)), "intervening or wrong command")
    owner = layout(KEYS)[key]
    a, b = samples
    event(a, put, True, owner)
    kind = event(b, get, False, owner)
    check(a[11] <= b[5] and (not kind.startswith("planned") or b[22] == a[22]),
          "version deadline mismatch")
    return dict(key=key, version=put+1, lane=get%20+1, seq=get//20, owner=owner, kind=kind,
                stage_to_issue_min_ns=b[19]-a[20], stage_to_issue_max_ns=b[20]-a[19],
                wall_ms=b[21]-a[21], past_deadline_ms=b[21]-a[22],
                checked_header=kind.startswith("planned"))


def lookup(data, put, get):
    check(len(data) == ROW.size*COUNT, "wrong expiry recording size")
    found = {}
    for r in ROW.iter_unpack(data):
        slot = 20*r[1]+r[0]-1
        if slot in (put, get) and r[24]:
            check(slot not in found, "duplicate samples")
            found[slot] = r
    check(put in found and get in found, "incomplete SET/GET evidence")
    return pair(put, get, (found[put], found[get]))


def largest_step(samples):
    # The latest possible earlier offset is wall - before. The earliest
    # later offset is wall - after. Keep the entire observation interval.
    return max((t-b-(prev-a0), a0, b)
               for (a0, prev, _), (_, t, b) in zip(samples, samples[1:]))


def inspect(row, raw, client, samples):
    check(len(raw) == ROW.size*COUNT and row["expiry_watch"] == 1, "wrong capture size or type")
    for key, data in (("expiry.bin", raw), ("client", client)):
        check(hashlib.sha256(data).hexdigest() == row["sha256"][key], "recording mismatch")
    offsets = array("i", [-1])*COUNT
    for i, r in enumerate(ROW.iter_unpack(raw)):
        slot = 20*r[1]+r[0]-1
        check(0 <= slot < COUNT and offsets[slot] == -1, "duplicate or invalid slot")
        offsets[slot] = i*ROW.size
    check(min(offsets) >= 0, "missing slot")
    owners = layout(KEYS)
    def sample(j):
        return ROW.unpack_from(raw, offsets[j])
    times = (line.split() for line in client.splitlines() if line.startswith(b"CLIENT "))
    start = row["schedule_ns"]
    waits = SetWaits(row)
    timed = {}
    hist = Counter()
    seen = set()
    closest = []
    peak = 0
    step, left, right = largest_step(samples)
    possible = crossed = 0
    youngest = None
    for slot, ((key, write), parts) in enumerate(zip(requests(KEYS, COUNT), times, strict=True)):
        r = sample(slot)
        kind = event(r, slot, write, owners[key])
        _, lane, seq, op, due, sent, finish = parts
        begin, end = int(sent)+start, int(finish)+start
        check((int(lane), int(seq), op, int(due)) == (r[0], r[1], b"SET" if write else b"GET", slot*62500)
              and int(due) <= int(sent) and begin <= r[5] <= r[11] <= end, "different client exchange")
        waits.add(slot, write, int(due), int(sent), int(finish))
        if write:
            seen.discard(key)
            if kind == "timed_set":
                timed[key] = (slot, begin, end, r[22])
                hist["writes"] += 1
            else:
                timed.pop(key, None)
            continue
        nil = kind in MISSES
        if key not in timed:
            check(not nil and not r[22], "untimed GET expired")
            continue
        put, send, ack, deadline = timed[key]
        check(ack <= begin and (not kind.startswith("planned") or r[22] == deadline),
              "GET version or header mismatch")
        check(nil == (r[21] >= deadline), "GET contradicts staged absolute deadline")
        check((not nil or end-send >= 99*MS) and (nil or (key not in seen and begin-ack < 101*MS)),
              "GET contradicts client bounds")
        if step > 0:
            staged = sample(put)
            if staged[19] <= right and r[20] >= left:
                possible += 1
                crossed += staged[20] < left and r[19] > right
                age = r[19]-staged[20]
                youngest = age if youngest is None else min(youngest, age)
        uncertain = key not in seen and begin-ack < 101*MS and end-send >= 99*MS
        if nil:
            seen.add(key)
        hist[kind] += 1
        hist["reads"] += 1
        hist["at_deadline"] += r[21] == deadline
        hist["last_live_ms"] += r[21]+1 == deadline
        hist["misses"] += nil
        hist["uncertain"] += uncertain
        hist["uncertain_nil"] += uncertain and nil
        peak = max(peak, r[20]-r[19])
        if uncertain:
            closest.append([put, slot, r[21]-deadline, kind, end-send, begin-ack])
    change = dict(forward_ns=max(step, 0), interval_ns=right-left, possible=possible,
                  crossed=crossed, min_age_ns=youngest)
    return waits.summary(), dict(counts=dict(hist), step=change, max_get_bracket_ns=peak, uncertain=closest,
                watched=pair(*WATCH, list(map(sample, WATCH))),
                earlier=pair(*EARLIER, list(map(sample, EARLIER))))


def queue_item(row):
    return dict(row=row, trace=dict(client_sha256=row["sha256"]["client"],
                                    trace_sha256=row["sha256"]["expiry.bin"]))


def collect(path, replay=Path("build/queue_replay")):
    row = json.loads((path/"expiry-verified.json").read_text())
    check(row["case"] == path.name, "wrong trial")
    clocks = (path/"clocks").read_bytes()
    samples = json.loads(clocks)
    check(hashlib.sha256(clocks).hexdigest() == row["sha256"]["clocks"]
          and bounds(samples) == row["clocks"], "wrong sampler")
    with (path/"expiry.bin").open("rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as raw:
        row["set_waits"], row["decisions"] = inspect(row, raw, (path/"client").read_bytes(), samples)
    live = path/"origins.jsonl"
    row["queues"] = queue_origins.collect(replay, path, queue_item(row), filename="expiry.bin",
                                          record_type=ROW, live=live if live.exists() else None)
    if live.exists():
        row["queues"]["live_sha256"] = hashlib.sha256(live.read_bytes()).hexdigest()
    return row


def check_watched(w, expected=(1504, 280325, 5, 14094, 3)):
    check((w["key"], w["version"], w["lane"], w["seq"], w["owner"]) == expected
          and w["kind"] in KINDS[2:] and w["checked_header"] == w["kind"].startswith("planned")
          and (w["kind"] in MISSES) == (w["wall_ms"] >= 100)
          and w["past_deadline_ms"] == w["wall_ms"]-100
          and 0 <= w["stage_to_issue_min_ns"] <= w["stage_to_issue_max_ns"], "wrong watched pair")


def verify(row):
    validate(row)
    verify_waits(row)
    q = row["queues"]
    queue_origins.verify(q, queue_item(row))
    if "live_sha256" in q:
        check(re.fullmatch(r"[a-f0-9]{64}", q["live_sha256"]), "invalid live queue digest")
    digests = row["sha256"]
    check(row["expiry_watch"] == 1 and set(digests) == {
        "towerd_expiry", "latency_scratch", "client", "expiry.bin", "clocks"}
        and all(re.fullmatch(r"[a-f0-9]{64}", s) for s in digests.values())
        and row["case"] in probe_queue_order(True)+group_probe_order() and row["LOAD"]["completed"] == COUNT
        and not row["CAPACITY"]["refused"] and row["checked"] == KEYS, "incomplete trial")
    summary, churn = row["decisions"], row["CHURN"]
    c = Counter(summary["counts"])
    check(all(type(n) is int and n >= 0 for n in c.values())
          and c["reads"] == churn["ttl_reads"] == sum(c[k] for k in KINDS[2:])
          and c["writes"] == churn["ttl_writes"] == 9000
          and c["misses"] == row["GET_MISS"]["samples"] == sum(c[k] for k in MISSES)
          and c["at_deadline"] <= c["misses"] and c["last_live_ms"] <= c["reads"]-c["misses"]
          and c["uncertain"] == churn["uncertain"] == len(summary["uncertain"])
          and summary["max_get_bracket_ns"] >= 0, "decision counts")
    step = summary["step"]
    check(0 <= step["forward_ns"] <= row["clocks"]["forward_ns"]
          and 0 <= step["interval_ns"] <= row["clocks"]["duration_ns"]
          and 0 <= step["crossed"] <= step["possible"] <= c["reads"]
          and (step["forward_ns"] or not step["possible"])
          and (step["min_age_ns"] >= 0 if step["possible"] else step["min_age_ns"] is None),
          "invalid observer interval")
    nil = last = 0
    for put, get, delta, kind, outer, inner in summary["uncertain"]:
        check(last < get < COUNT and 0 <= put < get and expires(put+1)
              and (put%20+put//20)%20 in (0, 7, 14) and (get%20+get//20)%20 not in (0, 7, 14)
              and key_id(put, KEYS) == key_id(get, KEYS)
              and kind in KINDS[2:] and (kind in MISSES) == (delta >= 0)
              and outer >= 99*MS and 0 <= inner < 101*MS and inner <= outer, "boundary read")
        nil += kind in MISSES
        last = get
    check(nil == c["uncertain_nil"], "wrong number of uncertain misses")
    check_watched(summary["watched"])
    check_watched(summary["earlier"], (3351, 865932, 12, 43373, 3))


def report(rows, grouped=False):
    expected = group_probe_order() if grouped else probe_queue_order(True)
    check([r["case"] for r in rows] == expected, "trial order")
    for field in ("client", "expiry.bin", "clocks", "towerd_expiry", "latency_scratch"):
        check(len({r["sha256"][field] for r in rows}) == (1 if field.startswith(("towerd", "latency")) else 4),
              "different binaries or reused recordings")
    print("| Run | Policy | GET p99 ms | Timed GETs | Live | Expired on page | Other misses | "
          "At deadline | Uncertain live | Uncertain nil | Key " +
          ("3,351" if grouped else "1,504") + " age ms |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for i, row in enumerate(rows, 1):
        verify(row)
        s = row["decisions"]
        c = Counter(s["counts"])
        if grouped:
            mode = "Parallel" if row["info"]["group_probes"] else "Serial"
        else:
            mode = "Probes" if row["info"]["queued_probe_gets"] else "Queued"
        watch = s["earlier" if grouped else "watched"]
        print(f'| {i} | {mode} | {row["GET"]["p99_ns"]/1e6:,.3f} | {c["reads"]:,} | '
              f'{c["reads"]-c["misses"]:,} | {c["planned_expired"]:,} | '
              f'{c["misses"]-c["planned_expired"]:,} | {c["at_deadline"]} | '
              f'{c["uncertain"]-c["uncertain_nil"]} | {c["uncertain_nil"]} | {watch["wall_ms"]} |')


def queue_report(rows):
    print("| Run | Wait in SET queues | Wait left after first removed | First removed p99 ms | "
          "No prior wait p99 ms | Peak wait ms | Earlier count | First service ms | Longest earlier service ms |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for i, row in enumerate(rows, 1):
        q = row["queues"]
        queue_origins.verify(q, queue_item(row))
        length, _, first, largest, read = q["peak"]

        def service(e):
            return f'{"GET" if e[1] == "G" else "SET"} {(e[5]-e[3])/1e6:,.3f}'

        print(f'| {i} | {q["set_wait"]/q["wait"]:.2%} | {q["replay_wait"]/q["wait"]:.2%} | '
              f'{q["replay_p99_ns"]/1e6:,.3f} | {q["solo_p99_ns"]/1e6:,.3f} | '
              f'{(read[3]-read[2])/1e6:,.3f} | {length:,} | {service(first)} | {service(largest)} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path)
    source.add_argument("--results", type=Path)
    source.add_argument("--lookup", type=Path, help="expiry.bin from an interrupted or completed run")
    cli.add_argument("--replay", type=Path, default=Path("build/queue_replay"))
    cli.add_argument("--grouped", action="store_true", help="use the original grouped-probe comparison")
    cli.add_argument("--version", type=int, default=280325)
    cli.add_argument("--lane", type=int, default=5)
    cli.add_argument("--seq", type=int, default=14094)
    args = cli.parse_args()
    if args.collect:
        for case in (group_probe_order() if args.grouped else probe_queue_order(True)):
            result = collect(args.collect/case, args.replay)
            verify(result)
            print(json.dumps(result, separators=(",", ":")), flush=True)
    elif args.lookup:
        check(1 <= args.lane <= 20, "bad lane")
        with args.lookup.open("rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as recording:
            print(json.dumps(lookup(recording, args.version-1, 20*args.seq+args.lane-1), indent=2))
    else:
        rows = list(map(json.loads, args.results.read_text().splitlines()))
        report(rows, args.grouped)
        print()
        wait_report(rows)
        print()
        queue_report(rows)
