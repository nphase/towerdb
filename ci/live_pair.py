# SPDX-License-Identifier: BUSL-1.1
"""Join selected live requests by identity and keep the two clock domains separate."""
import argparse
from collections import namedtuple
import gzip
import hashlib
import json
import os
from pathlib import Path
import sys

import live_stages
from cycle_ledger import key_id, shard
from durable_report import check
from live_capture import NS, ROW, Row, is_get, percentile, read_data, size
from live_schedule import Versions, writes
from stream_check import TARGET_NS, verify

REQUEST = live_stages.REQUEST
Server = namedtuple("Server", "lane seq op origin owner admitted issued submitted data flush descriptor "
                              "ready sent probe_start probe_end posted dequeued released received")


def key_for(slot, schedule, plan, begin, end):
    lane = slot % 20
    mixed = slot if slot < end else slot - (end - begin)
    if is_get(slot, begin, end):
        # During the pause the read-only permutation starts after both
        # mixed halves. On resumption the original write rotation resumes.
        source = slot + begin if begin <= slot < end else mixed
        ordinal = key_id(source, plan["count"]) // 20
    else:
        ordinal = writes(lane, mixed // 20)
    position = (schedule.stride * ordinal + 31337 * lane) % schedule.width
    key = plan["first"] + position*20 + lane
    return key.to_bytes(8, "little")


def owner_for(slot, schedule, plan, begin, end):
    return shard(key_for(slot, schedule, plan, begin, end), plan["owners"])


def stages(s):
    """Partition admission through the return from send using only server ticks."""
    check(0 < s.admitted <= s.issued <= s.ready <= s.sent, "incomplete server timing")
    if s.origin == s.owner:
        check(not (s.posted or s.dequeued or s.released or s.received), "local handoff")
        post = dequeue = s.admitted
        release = receive = s.ready
    else:
        post, dequeue, release, receive = s.posted, s.dequeued, s.released, s.received
        check(s.admitted <= post <= dequeue <= s.issued and s.ready <= release <= receive <= s.sent,
              "invalid owner transfer")
    if s.op == 1:
        check(not (s.probe_start or s.probe_end or s.flush or s.descriptor) and
              ((not s.submitted and not s.data) or s.issued <= s.submitted <= s.data <= s.ready),
              "invalid live GET stages")
    else:
        check(s.op == 2 and s.issued <= s.submitted <= s.data <= s.flush <= s.descriptor <= s.ready
              and ((not s.probe_start and not s.probe_end) or
                   s.issued <= s.probe_start <= s.probe_end <= s.submitted), "invalid durable SET stages")
    probe = s.probe_end - s.probe_start
    result = dict(inbox=dequeue-post, queue=s.issued-dequeue, probe=probe,
                  prepare=(s.submitted or s.ready)-s.issued-probe, data=s.data-s.submitted,
                  flush=s.flush-s.data if s.flush else 0, descriptor=s.descriptor-s.flush,
                  final_flush=s.ready-s.descriptor if s.descriptor else 0,
                  decode=s.ready-s.data if s.data and not s.flush else 0,
                  transfer=post-s.admitted+receive-s.ready, send=s.sent-receive)
    check(min(result.values()) >= 0 and sum(result.values()) == s.sent-s.admitted,
          "unbalanced server time")
    return result


def ordered(raw, trace, plan, duration):
    n, rate, pause = trace["rows"], plan["rate"], plan["read_seconds"]
    offset = (trace["first"]-1)*rate
    begin = (duration-pause)//2 * rate
    end = begin + pause*rate
    check(len(raw) == n * REQUEST.size, "wrong owner capture size")
    positions = [-1]*n
    for index, (lane, seq, *_) in enumerate(REQUEST.iter_unpack(raw)):
        j = seq*20 + lane-1-offset
        check(1 <= lane <= 20 and 0 <= j < n and positions[j] == -1, "missing or duplicate owner slot")
        positions[j] = index * REQUEST.size
    schedule = Versions(plan["count"], plan["commands"])
    routes = {}
    previous = [0]*20
    for i, position in enumerate(positions):
        s = Server(*REQUEST.unpack_from(raw, position))
        slot = offset+i
        route = routes.setdefault(s.lane, s.origin)
        check(s.origin == route < plan["owners"] and s.owner == owner_for(slot, schedule, plan, begin, end)
              and s.op == (1 if is_get(slot, begin, end) else 2), "wrong live route or command")
        check(previous[slot % 20] <= s.admitted, "overlap on one client connection")
        previous[slot % 20] = s.sent
        yield s


def join(client, server, stream, observe=None):
    """Client elapsed and server intervals may be compared but never subtracted."""
    trace, plan = stream["capture"], stream["live"]
    check(stream.get("capture_stages") and len(client) == size(trace["rows"], "worker_cpu" in trace)
          and hashlib.sha256(client).hexdigest() == trace["sha256"], "wrong client recording")
    samples = ordered(server, trace, plan, stream["seconds"])
    rate = plan["rate"]
    result = []
    for w in trace["windows"]:
        core, device, returns = [], [], []
        first = worst = None
        counts = dict(sets=0, late=0, prior=0, owner=0, data=0, send=0, rtt=0)
        for j in range(rate):
            slot = (w["second"]-1)*rate+j
            pos = (slot-(trace["first"]-1)*rate)*ROW.size
            r = Row(*ROW.unpack_from(client, pos))
            s = next(samples)
            check(r.slot == slot == (s.lane-1)+20*s.seq and r.get == (s.op == 1), "different live slots")
            parts = stages(s)
            if observe is not None:
                observe(r, s, parts)
            if not r.get:
                counts["sets"] += 1
                continue
            core.append(s.ready-s.admitted)
            device.append(parts["data"])
            returns.append(s.sent-s.ready)
            due = slot*NS//rate
            elapsed = r.finish-due
            if elapsed < TARGET_NS:
                continue
            counts["late"] += 1
            wait = max(0, r.previous-due)
            counts["prior"] += wait > 0
            counts["owner"] += core[-1] >= TARGET_NS
            counts["data"] += device[-1] >= TARGET_NS
            counts["send"] += returns[-1] >= TARGET_NS
            counts["rtt"] += r.finish-r.sent >= TARGET_NS
            if first is None or elapsed > worst["elapsed_ns"]:
                item = dict(slot=slot, lane=s.lane, origin=s.origin, owner=s.owner, elapsed_ns=elapsed,
                            wait_ns=wait, dispatch_ns=r.sent-due-wait, rtt_ns=r.finish-r.sent,
                            core_ns=core[-1], return_ns=returns[-1], stages_ns=parts)
                if first is None:
                    first = item
                worst = item
        check((counts["late"], counts["prior"], counts["rtt"]) ==
              (w["late"], w["after_get"]+w["after_set"], w["long_rtt"]) and
              all((v["slot"] if v else None) == (w[k]["slot"] if w[k] else None)
                  for k, v in (("first_late", first), ("worst", worst))), "inconsistent GET selection")
        result.append(dict(counts, second=w["second"], core_p99_ns=percentile(core),
                           data_p99_ns=percentile(device), return_p99_ns=percentile(returns),
                           first_late=first, worst=worst))
    return dict(client_sha256=trace["sha256"], owner_sha256=hashlib.sha256(server).hexdigest(),
                digest=stream["digest"], rows=trace["rows"], windows=result)


def target_trace(folder, raw):
    """Only the target and server share a clock. Cover the entire captured server interval."""
    import target_watch as watch
    check(sys.byteorder == "little", "need a little-endian Linux target")
    limit = watch.HEADER.size + watch.MAX_EVENTS*watch.GAP.size
    with gzip.open(folder/"poller.bin.gz", "rb") as f:
        data = f.read(limit+1)
    check(len(data) <= limit, "oversized target capture")
    first = min(row[5] for row in REQUEST.iter_unpack(raw))
    last = max(row[12] for row in REQUEST.iter_unpack(raw))
    trace = watch.decode(data, first, last-first)
    return first, trace, dict(sha256=hashlib.sha256(data).hexdigest(), gaps=len(trace["gaps"]),
                              visits=trace["visits"], duration_ns=last-first)


def inspect(folder, stream, observe=None, *, target=None):
    n = stream["capture"]["rows"]
    client = read_data(folder/"stream.txt", n, "worker_cpu" in stream["capture"])
    with gzip.open(folder/"requests.bin.gz", "rb") as f:
        raw = f.read(n * REQUEST.size + 1)
    result = join(client, raw, stream, observe)
    if (folder/"poller.bin.gz").exists():
        first, trace, result["poller"] = target_trace(folder, raw)
        if target:
            target(first, trace)
    return result


def save(folder, fd, stream, poller=None):
    live_stages.save_requests(folder, fd, dict(commands=stream["capture"]["rows"]))
    if poller is not None:
        import target_watch as watch
        header = os.pread(poller, watch.HEADER.size, 0)
        count = watch.HEADER.unpack(header)[5]
        check(count <= watch.MAX_EVENTS, "overflowed target recording")
        with gzip.open(folder/"poller.bin.gz", "xb", compresslevel=1) as f:
            f.write(header)
            f.write(os.pread(poller, count*watch.GAP.size, len(header)))
    return inspect(folder, stream)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    path = cli.parse_args().folder
    stream = verify(path/"stream.txt")
    result = inspect(path, stream)
    check(json.loads((path/"verified.json").read_text())["paired"] == result, "different paired capture")
    print(json.dumps(result, sort_keys=True))
