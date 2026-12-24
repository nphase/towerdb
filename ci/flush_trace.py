# SPDX-License-Identifier: BUSL-1.1
"""Replay monotonic client and bdev records after both processes exit."""
from array import array
from bisect import bisect_right
import gzip
import hashlib
import json
from pathlib import Path
import struct
import sys

from durable_report import check
from nvme_activity import queue_activity
from owner_watch import NS, BUDGET
sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"tools"))

HEAD = struct.Struct("<4Q")
EVENT = struct.Struct("<5Q")
SIZE = HEAD.size + EVENT.size * (1 << 21)
ORDER = "IAaiiaAI"
CLIENT = struct.Struct("<4q")
START = struct.Struct("<q")
RATE = 3000
OPERATIONS = frozenset(b"RWF")
FLOOR = 47_185_920  # Lower edge of the original virtual PCIe GET p99 bin.


class Calls:
    """Half-open intervals on a single target thread. Count wall time once per exchange."""
    def __init__(self, start, end, kinds):
        self.start, self.end, self.kinds = start, end, kinds
        self.prefix = array("q", [0])
        for a, b, code in zip(start, end, kinds):
            self.prefix.append(self.prefix[-1] + (b-a if code == ord("F") else 0))

    def __call__(self, t):
        i = bisect_right(self.start, t)-1
        return chr(self.kinds[i]) if i >= 0 and t < self.end[i] else "outside"

    def flush_until(self, t):
        n = bisect_right(self.start, t)
        excess = max(0, self.end[n-1]-t) if n and self.kinds[n-1] == ord("F") else 0
        return self.prefix[n] - excess


def target(raw, row, origin, duration):
    """Separate time inside the issuing call from time awaiting the completion."""
    v, aio, n, errors = HEAD.unpack_from(raw)
    check(v == 1 and aio == int(row["target_mode"] == "aio") and errors == 0
          and 0 < n <= 1 << 21 and len(raw) == HEAD.size + EVENT.size*n, "invalid bdev header")
    reads = [0]*4
    writes = [0]*4
    write_end, pending = [0]*4, [0]*4
    # A cleaner retiring only obsolete data has no new data extents.
    # Both barriers still run with exactly one descriptor between them.
    # A terminated writer can leave a prefix after the last publication.
    flushes, hist, empty = [0]*4, [], [0]*4
    fua = row.get("descriptor_fua", False)
    forced, descriptor_at, descriptor_ns = [0]*4, [0]*4, []
    # Compare the initiator sample to target service, excluding startup
    # reads but retaining the target's tail after the final INFO sample.
    service = {op: dict(commands=0, slow=0, long=0, maximum=0)
               for op in ("read", "data", "descriptor", "flush")} if "nvme" in row else None
    issue = array("q")
    returned = array("q")
    kinds = bytearray()
    hold = dict.fromkeys("RWF", 0)
    largest = dict.fromkeys("RWF", 0)
    outstanding, ends = [], array("q")
    previous = at_sync = full_sync = 0
    active = [0]*4
    during = [0]*row["recovered"]["seconds"]
    for owner, code, start, ret, done in EVENT.iter_unpack(memoryview(raw)[HEAD.size:]):
        check(owner < 4 and (code in OPERATIONS or (fua and code == ord("P"))) and
              previous <= start <= ret <= done and start > 0,
              "overlapping submissions or incomplete I/O")
        op = chr(code)
        previous = ret
        a, b, end = start-origin, ret-origin, done-origin
        if service and (op != "R" or reads[owner] >= row["initial"]["num_read_ops"][owner]):
            if op in ("W", "P"):
                kind = "descriptor" if (flushes[owner]+forced[owner]) % 2 else "data"
            else:
                kind = "read" if op == "R" else "flush"
            counts = service[kind]
            elapsed = done-start
            counts["commands"] += 1
            counts["slow"] += elapsed >= 5_000_000
            counts["long"] += elapsed >= FLOOR
            counts["maximum"] = max(counts["maximum"], elapsed)
        if op == "R":
            reads[owner] += 1
            if 0 <= end <= duration:
                ends.append(end)
        else:
            check(start >= write_end[owner], "overlapping write or barrier on an owner")
            write_end[owner] = done
            final = (flushes[owner]+forced[owner]) % 2
            if final and not pending[owner]:
                descriptor_at[owner] = start
            # A flagged descriptor is one real write and one durability
            # completion. Never count it as a standalone flush command.
            persistent = op == "P"
            if persistent:
                check(final and not pending[owner], "FUA outside the descriptor")
                writes[owner] += 1
                pending[owner] += 1
                forced[owner] += 1
                op, code = "F", ord("F")
            if op == "W":
                check(not (final and fua), "ordinary descriptor on FUA path")
                writes[owner] += 1
                pending[owner] += 1
            else:
                if final:
                    check(pending[owner] == 1, "missing or misplaced descriptor")
                    descriptor_ns.append(done-descriptor_at[owner])
                else:
                    check(pending[owner] <= 8, "too many data writes")
                    empty[owner] += pending[owner] == 0
                pending[owner] = 0
                if not persistent:
                    flushes[owner] += 1
                check((ret < done) if aio else (ret == done), "wrong completion path")
                if 0 <= a < duration:
                    hist.append(end-a)
                    if max(active) > start:
                        at_sync += 1
                    active[owner] = done
                    full_sync = max(full_sync, sum(t > start for t in active))
                    if end > b:
                        if outstanding and b <= outstanding[-1][1]:
                            outstanding[-1][1] = max(outstanding[-1][1], end)
                        else:
                            outstanding.append([b, end])
        # The only target thread cannot issue another operation while
        # inside fsync or io_submit. Count each wall interval once.
        lo, hi = max(0, a), min(duration, b)
        if lo < hi:
            issue.append(lo)
            returned.append(hi)
            kinds.append(code)
            hold[op] += hi-lo
            largest[op] = max(largest[op], hi-lo)
            if op == "F":
                while lo < hi and lo < len(during)*NS:
                    second = lo//NS
                    cut = min(hi, (second+1)*NS)
                    during[second] += cut-lo
                    lo = cut

    # Callback order differs from issue order. Query the merged union of
    # all pending sync intervals. A read overlapping two is counted once.
    starts = [a for a, b in outstanding]
    progress = 0
    for end in ends:
        i = bisect_right(starts, end)-1
        if i >= 0 and end < outstanding[i][1]:
            progress += 1
    check(hist and reads == row["final"]["num_read_ops"] and writes == row["final"]["num_write_ops"]
          and sum(flushes) == queue_activity(1, row["initial"], row["final"])[2], "bdev totals")
    hist.sort()
    extra = {}
    if service:
        extra["service"] = service
    if "descriptor_fua" in row:
        descriptor_ns.sort()
        check(descriptor_ns, "missing descriptor completions")
        extra.update(forced=forced, descriptors=len(descriptor_ns),
                     descriptor_ns=sum(descriptor_ns), descriptor_max=max(descriptor_ns),
                     descriptor_p99=descriptor_ns[(99*len(descriptor_ns)-1)//100])
    return dict(records=n, reads=reads, writes=writes, flushes=flushes, tail_writes=pending, empty=empty,
                during_client=len(hist), latency_p99=hist[(99*len(hist)-1)//100], latency_max=hist[-1],
                reads_during=progress, observed_reads=len(ends), overlapping=at_sync, peak=full_sync,
                hold=hold, largest=largest, flush_by_second=during, **extra), Calls(issue, returned, kinds)


def client(raw, row, path, in_submit):
    from stream_check import fields
    result = row["recovered"]
    seconds, commands = result["seconds"], result["commands"]
    duration = seconds*NS + result["deadlines"]["drain_ns"]
    check(commands == RATE*seconds and len(raw) == START.size + commands*CLIENT.size, "client trace size")
    last, chain = [0]*20, [None]*20
    completed = [0]*seconds
    held = dict.fromkeys(("R", "W", "F", "outside", "blocked", "dispatch"), 0)
    sums = {k: dict(dispatch_ns=0, rtt_ns=0, elapsed_ns=0) for k in ("GET_SUM", "SET_SUM")}
    windows = [dict(blocked_ns=0, other_ns=0, late=0, max_ns=0) for _ in range(seconds)]
    heads = {op: dict(count=0, reads=0, wait=0, direct=0) for op in ("GET", "SET")}
    exchange = {op: dict(sync_ns=0, rtt_ns=0, slow=0, majority=0) for op in ("GET", "SET")}
    tail = dict(scheduled=0, prior=0, dispatch=0, sent=0)
    for slot, (sent, end, gap_end, gap) in enumerate(CLIENT.iter_unpack(memoryview(raw)[START.size:])):
        r, lane = divmod(slot, 20)
        due = slot*NS//RATE
        wait = max(0, last[lane]-due)
        check(due+wait <= sent <= gap_end-gap < gap_end <= end <= duration, "socket order")
        write = (lane+r) % 20 in (0, 7, 14)
        op = "SET" if write else "GET"
        totals = sums[op+"_SUM"]
        totals["dispatch_ns"] += sent-due
        totals["rtt_ns"] += end-sent
        totals["elapsed_ns"] += end-due
        sync = in_submit.flush_until(end)-in_submit.flush_until(sent)
        check(0 <= sync <= end-sent, "overlapping sync calls")
        ex = exchange[op]
        ex["sync_ns"] += sync
        ex["rtt_ns"] += end-sent
        if end-sent >= FLOOR:
            ex["slow"] += 1
            ex["majority"] += 2*sync > end-sent
        if end <= seconds*NS:
            completed[(end-1)//NS] += 1
        if not wait:
            chain[lane] = None
            if slot+20 < commands and end > (slot+20)*NS//RATE:
                chain[lane] = (op, end)
                heads[op]["count"] += 1
        if not write:
            if end-due >= FLOOR:
                tail["scheduled"] += 1
                key = "prior" if wait >= FLOOR else "dispatch" if sent-due >= FLOOR else "sent"
                tail[key] += 1
            window = windows[slot//RATE]
            window["blocked_ns"] += wait
            window["other_ns"] += sent-due-wait
            window["max_ns"] = max(window["max_ns"], end-due)
            if wait:
                cause, reply = chain[lane]
                heads[cause]["reads"] += 1
                heads[cause]["wait"] += wait
                heads[cause]["direct"] += max(0, reply-due)
            deadline = due + BUDGET
            if end >= deadline:
                window["late"] += 1
                reason = "blocked" if last[lane] > deadline else (
                    "dispatch" if sent > deadline else in_submit(deadline))
                held[reason] += 1
        last[lane] = end
    backlog, seen = 0, 0
    for line in path.read_text().splitlines():
        label, *parts = line.split()
        if label in sums:
            check(fields(parts) == sums[label], "client totals")
        if label == "WINDOW":
            w = fields(parts)
            backlog += RATE-completed[seen]
            check(w["second"] == seen+1 and w["backlog"] == backlog
                  and all(w[k] == n for k, n in windows[seen].items()), "arrival window mismatch")
            seen += 1
    check(seen == seconds and max(max(last), seconds*NS) == duration, "incomplete timing")
    return dict(deadline=held, chains=heads, exchange=exchange, tail=tail)


def analyze(folder):
    from stream_check import verify
    row = json.loads((folder/"verified.json").read_text())
    path = folder/"stream.txt"
    replay = verify(path, deadlines=True)
    check(row["timed"] and all(row["recovered"][k] == v for k, v in replay.items() if k != "checked"),
          "different stream or no timing")
    with gzip.open(folder/"client.bin.gz", "rb") as f:
        clocks = f.read()
    origin, = START.unpack_from(clocks)
    duration = replay["seconds"] * NS + replay["deadlines"]["drain_ns"]
    with gzip.open(folder/"bdev.bin.gz", "rb") as f:
        events = f.read()
    stats, index = target(events, row, origin, duration)
    return dict(**stats, **client(clocks, row, path, index),
                client_sha256=hashlib.sha256(clocks).hexdigest(), bdev_sha256=hashlib.sha256(events).hexdigest())


if __name__ == "__main__":
    for name in sys.argv[1:]:
        folder = Path(name)
        result = analyze(folder)
        (folder/"timing.json").write_text(json.dumps(result, sort_keys=True)+"\n")
        print(folder.name, result["hold"], result["deadline"])
