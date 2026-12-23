# SPDX-License-Identifier: BUSL-1.1
"""Match per-request publication stages to client queues and same-kernel target gaps."""
from contextlib import contextmanager
import gzip
import json
import os
from pathlib import Path
import struct
import sys

from durable_report import check
import live_stalls
from owner_watch import NS, BUDGET, sealed_recording
import target_watch

REQUEST = struct.Struct("<19Q")
SOCKET = struct.Struct("<6q")


@contextmanager
def socket_recording(folder, count, enabled):
    """Save both recordings on a verified run or after sealed interruption recovery."""
    if not enabled:
        yield None, None
        return
    check(0 < count <= 262144, "too many socket requests")
    size = 8 + count * SOCKET.size
    with sealed_recording(REQUEST.size * count) as requests, sealed_recording(size) as client:
        def save():
            raw = os.pread(client, size, 0)
            check(len(raw) == size and struct.unpack_from("=q", raw)[0] > 0, "missing socket clock")
            if sys.byteorder == "big":
                from array import array
                words = array("q", raw)
                words.byteswap()
                raw = words.tobytes()
            with gzip.open(folder/"sockets.bin.gz", "xb", compresslevel=1) as output:
                output.write(raw)
            save_requests(folder, requests, dict(commands=count))

        try:
            yield requests, client
        except Exception as failure:
            if (folder/"interrupted.json").exists():
                try:
                    save()
                except (ValueError, OSError) as error:
                    failure.add_note(f"Could not save socket timings: {error}")
            raise
        else:
            save()


@contextmanager
def recording(commands, enabled, *, requests_only=False):
    if not enabled:
        yield None, None
        return
    check(0 < commands <= 262144, "too many requests")
    if requests_only:
        with sealed_recording(REQUEST.size * commands) as requests:
            yield requests, None
        return
    capacity = target_watch.HEADER.size + target_watch.MAX_EVENTS * target_watch.GAP.size
    with sealed_recording(REQUEST.size * commands) as requests, sealed_recording(capacity) as target:
        yield requests, target


def capture(folder, requests, poller, timing, result):
    origin, = struct.unpack("=q", os.pread(timing, 8, 0))
    duration = result["seconds"] * NS + result["deadlines"]["drain_ns"]
    header = os.pread(poller, target_watch.HEADER.size, 0)
    count = target_watch.HEADER.unpack(header)[5]
    check(count <= target_watch.MAX_EVENTS, "overflowed target recording")
    data = os.pread(poller, count * target_watch.GAP.size, len(header))
    target = target_watch.decode(header + data, origin, duration)
    save_requests(folder, requests, result)
    with gzip.open(folder/"target.json.gz", "xt", encoding="ascii") as output:
        json.dump(dict(origin=origin, digest=result["digest"], target=target), output)


def save_requests(folder, requests, result):
    raw = os.pread(requests, result["commands"] * REQUEST.size, 0)
    check(len(raw) == result["commands"] * REQUEST.size, "short server recording")
    if sys.byteorder == "big":
        from array import array
        words = array("Q", raw)
        words.byteswap()
        raw = words.tobytes()
    with gzip.open(folder/"requests.bin.gz", "xb", compresslevel=1) as output:
        output.write(raw)


class Waits:
    """Integrate later GETs waiting behind each stage of an earlier request."""
    def __init__(self, gets):
        self.gets = gets
        self.prefix = [0]
        self.first = 0
        for due in gets:
            self.prefix.append(self.prefix[-1] + due)

    def advance(self, due):
        # Exclude this operation and any earlier GETs on the same socket.
        while self.first < len(self.gets) and self.gets[self.first] <= due:
            self.first += 1

    def through(self, t):
        from bisect import bisect_right
        i = bisect_right(self.gets, t, lo=self.first)
        return (i-self.first)*t - (self.prefix[i]-self.prefix[self.first])


def ordered(raw, plan):
    from cycle_ledger import key_id, shard
    from live_schedule import Versions
    count, owners = plan["commands"], plan["owners"]
    check(len(raw) == count * REQUEST.size, "request file length")
    offsets = [-1]*count
    for i, (lane, seq, *_) in enumerate(REQUEST.iter_unpack(raw)):
        slot = seq*20 + lane-1
        check(1 <= lane <= 20 and slot < count and offsets[slot] < 0, "missing or repeated request")
        offsets[slot] = i * REQUEST.size
    schedule = Versions(plan["count"], count)
    stride = pow(schedule.inverse, -1, schedule.width)
    issued = [0]*20
    sockets = [None]*20
    for slot, pos in enumerate(offsets):
        block, lane = divmod(slot, 20)
        write = (lane + block) % 20 in (0, 7, 14)
        ordinal = issued[lane] if write else key_id(slot, plan["count"]) // 20
        position = (stride*ordinal + 31337*lane) % schedule.width
        key = plan["first"] + position*20 + lane
        issued[lane] += write
        row = REQUEST.unpack_from(raw, pos)
        origin, owner = row[3:5]
        if sockets[lane] is None:
            sockets[lane] = origin
        check(row[2] == 1+write and origin == sockets[lane] < owners
              and owner == shard(key.to_bytes(8, "little"), owners), "unexpected operation or owner")
        yield row
    check(issued == schedule.counts, "timed write rotation")


def spans(row, due, sent, finish, start, previous):
    from route_report import stages, STAGES
    from stall_report import Request
    lane, seq, op, origin, owner, *points = row
    r = Request(lane, seq, "GET" if op == 1 else "SET", due, sent, finish, *points[:8])
    begin, done = points[8:10]
    check(start+sent <= r.admitted <= r.issued <= r.ready <= r.output, "invalid request order")
    if op == 2:
        check(r.issued <= r.submitted <= r.data <= r.flush <= r.descriptor <= r.ready,
              "invalid durable publication")
        check((not begin and not done) or r.issued <= begin <= done <= r.submitted,
              "invalid overwrite probe")
    else:
        check(not (begin or done or r.flush or r.descriptor) and
              ((not r.submitted and not r.data) or r.issued <= r.submitted <= r.data <= r.ready),
              "invalid read pipeline")
    durations = stages(r, (origin, owner, *points[10:]), start, previous)
    cursor = due
    for name, length in zip(STAGES, durations):
        if name == "prepare" and begin:
            yield name, cursor, begin-start
            yield "probe", begin-start, done-start
            yield name, done-start, cursor+length
        elif length and name != "blocked":
            yield name, cursor, cursor+length
        cursor += length


def analyze(folder):
    from bisect import bisect_right
    from stream_check import fields, verify
    from route_report import STAGES
    result = verify(folder/"stream.txt", deadlines=True, timing=True)
    plan, count, seconds = result["live"], result["commands"], result["seconds"]
    rate = count // seconds
    check(count <= 262144, "unbounded stage trace")
    with gzip.open(folder/"requests.bin.gz", "rb") as f:
        requests = f.read(REQUEST.size*count + 1)
    with gzip.open(folder/"client.bin.gz", "rb") as f:
        raw = f.read(8+live_stalls.ROW.size*count + 1)
    with gzip.open(folder/"owners.json.gz", "rt") as f:
        owners = json.load(f)
    with gzip.open(folder/"target.json.gz", "rt") as f:
        poller = json.load(f)
    queues = live_stalls.summarize(folder/"stream.txt", raw, owners)
    start, = live_stalls.ORIGIN.unpack_from(raw)
    check(start == poller["origin"] and queues["digest"] == poller["digest"], "target clock or workload")
    duration = seconds*NS + result["deadlines"]["drain_ns"]
    target_watch.validate(poller["target"], duration)
    gaps = poller["target"]["gaps"]
    gap_ends = [e[1] for e in gaps]
    gap_ns = sum(min(b, duration)-max(a, 0) for a, b, _ in gaps)
    last = [0]*20
    output = [0]*20
    by_lane = [Waits([slot*NS//rate for slot in range(lane, count, 20)
                      if (lane + slot//20) % 20 not in (0, 7, 14)]) for lane in range(20)]
    # Every active interval can delay zero, one or several subsequent GETs.
    # Derive the number from the schedule rather than counting a queue twice.
    stages = ("probe", *STAGES[1:])
    summaries = {op: {name: dict(ns=0, wait=0, target=0, wait_target=0, late=0)
                      for name in stages} for op in ("GET", "SET")}
    seen, maximum = dict(GET=0, SET=0), dict(GET=0, SET=0)
    client = live_stalls.ROW.iter_unpack(memoryview(raw)[8:])
    for slot, (row, (sent, end, _, _)) in enumerate(zip(ordered(requests, plan), client, strict=True)):
        lane, due = slot % 20, slot * NS // rate
        op = "GET" if row[2] == 1 else "SET"
        seen[op] += 1
        maximum[op] = max(maximum[op], end - due)
        check(row[5] >= output[lane], "out of order socket admission")
        output[lane] = row[12]
        pending = by_lane[lane]
        pending.advance(due)
        cursor = max(last[lane], due)
        for stage, a, b in spans(row, due, sent, end, start, last[lane]):
            check(cursor == a <= b <= end, "stage discontinuity")
            cursor = b
            stats = summaries[op][stage]
            stats["ns"] += b-a
            stats["late"] += b-a >= BUDGET
            stats["wait"] += pending.through(b) - pending.through(a)
            i = bisect_right(gap_ends, a)
            while i < len(gaps) and gaps[i][0] < b:
                left, right = max(a, gaps[i][0]), min(b, gaps[i][1])
                stats["target"] += right-left
                stats["wait_target"] += pending.through(right) - pending.through(left)
                i += 1
        check(cursor == end, "missing final stage")
        last[lane] = end
    with (folder/"stream.txt").open(encoding="ascii") as lines:
        for line in lines:
            label, *args = line.split()
            if label in ("GET_SUM", "SET_SUM"):
                group = summaries[label[:-4]]
                check(sum(v["ns"] for name, v in group.items() if name != "pacing") == fields(args)["rtt_ns"],
                      "unaccounted round trip")
            if label in seen:
                check(seen[label] == fields(args)["samples"] and maximum[label] == fields(args)["max_ns"],
                      "wrong command totals")
    check(summaries["GET"]["pacing"]["ns"] == result["timing"]["other_ns"] and
          sum(v["wait"] for group in summaries.values() for v in group.values()) ==
          result["timing"]["blocked_ns"], "unaccounted blocked time")
    return dict(digest=result["digest"], commands=seen, target_gaps=len(gaps),
                duration_ns=duration, target_gap_ns=gap_ns,
                blocked_ns=result["timing"]["blocked_ns"], groups=queues["groups"], stages=summaries)


if __name__ == "__main__":
    for directory in sys.argv[1:]:
        print(json.dumps(analyze(Path(directory)), sort_keys=True))
