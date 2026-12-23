# SPDX-License-Identifier: BUSL-1.1
"""Match Linux client TCP_INFO counter changes and TLS writes to scheduled requests."""
import argparse
from hashlib import sha256
from io import BytesIO
import json
import os
from pathlib import Path
import struct

from durable_report import check
from owner_watch import sealed_recording
from request_gaps import BUDGET, LIMIT, RATE, fields

ROW = struct.Struct("<5qII")
MAGIC = b"TWTCP001"


def record():
    return sealed_recording(LIMIT*ROW.size)


def verify(client, raw, slot=None):
    stream = BytesIO(client)
    plan = fields(stream.readline())
    n = plan["seconds"]*RATE
    check((plan["clients"], plan["rate"], plan["poll_workers"], plan["poll_gaps"]) == (20,RATE,2,1)
          and 0 < n <= LIMIT and len(raw) == n*ROW.size, "wrong TCP recording size or schedule")
    check(slot is None or 1 <= slot <= n, "slot outside recording")
    previous = [None]*20
    summary = dict(requests=n, during=0, between=0, affected=0, late_write=0, late_first_probe=0,
                   late_last_probe=0, longest={}, first_change=None)
    j = 0
    for line in stream:
        if not line.startswith(b"CLIENT "):
            continue
        _, lane, seq, kind, due, sent, end = line.split()
        i = j%20
        write = (i+j//20)%20 in (0,7,14)
        check(j < n and (int(lane), int(seq), int(due)) == (i+1, j//20, j*62500)
              and (kind in (b"SET", b"REFUSED") if write else kind == b"GET"), "unexpected TCP event")
        dispatch, sampled, written, finish, checked, before, after = ROW.unpack_from(raw, j*ROW.size)
        check((dispatch, finish) == (int(sent), int(end)) and
              int(due) <= dispatch <= sampled <= written < finish <= checked and written > 0,
              "TCP stamps outside exchange")
        # A lane cannot reconnect. Ignore the pre-schedule baseline and keep
        # changes between consecutive probes separate from request brackets.
        last = previous[i]
        check(after >= before and (last is None or (last[0] <= dispatch and last[1] <= before)),
              "overlapping TCP samples or counter reset")
        between = before-last[1] if last else 0
        previous[i] = checked, after
        delta = after-before
        summary["during"] += delta
        summary["between"] += between
        summary["affected"] += delta > 0
        summary["late_write"] += written-dispatch >= BUDGET
        summary["late_first_probe"] += sampled-dispatch >= BUDGET
        summary["late_last_probe"] += checked-finish >= BUDGET
        op = kind.decode()
        longest = summary["longest"].get(op)
        new_max = not longest or finish-dispatch > longest["rtt_ns"]
        first = delta and summary["first_change"] is None
        if new_max or first or slot == j+1:
            row = dict(slot=j+1, lane=i+1, op=op, rtt_ns=finish-dispatch,
                       first_probe_ns=sampled-dispatch, write_done_ns=written-dispatch,
                       last_probe_ns=checked-finish, during=delta, between=between)
            if new_max:
                summary["longest"][op] = row
            if first:
                summary["first_change"] = row
            if slot == j+1:
                summary["selected"] = row
        j += 1
    check(j == n, "missing TCP event")
    return summary


def save(path, fd, client):
    size = RATE*fields(BytesIO(client).readline())["seconds"]*ROW.size
    check(0 < size <= LIMIT*ROW.size, "invalid TCP sample count")
    raw = os.pread(fd, size, 0)
    summary = verify(client, raw)
    with path.open("xb") as f:
        f.write(MAGIC+sha256(client).digest()+sha256(raw).digest())
        f.write(raw)
    return summary


def read_recording(path, client):
    with path.open("rb") as f:
        check(f.read(40) == MAGIC+sha256(client).digest(), "different client recording")
        digest = f.read(32)
        raw = f.read(LIMIT*ROW.size+1)
    check(sha256(raw).digest() == digest, "damaged TCP recording")
    return raw


def inspect(path, client, slot=None):
    return verify(client, read_recording(path, client), slot)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("tcp", type=Path)
    cli.add_argument("client", type=Path)
    cli.add_argument("--slot", type=int, help="one-based request slot")
    args = cli.parse_args()
    print(json.dumps(inspect(args.tcp, args.client.read_bytes(), args.slot), sort_keys=True))
