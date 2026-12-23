# SPDX-License-Identifier: BUSL-1.1
"""Bound client write to server poll return without aligning host clocks."""
import argparse
from contextlib import contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path

from durable_report import check
from endpoint_report import LOAD, SERVER, transfer
from owner_watch import sealed_recording
from pcie_trace import REQUEST, STAGES, durations

MAGIC = b"TWREADY1"
SIZE = LOAD*SERVER.size


@contextmanager
def capture(path, scratch):
    check(scratch and scratch["trace"] and "socket_fd" not in scratch, "expected traced server")
    with sealed_recording(SIZE) as fd:
        yield dict(scratch, socket_fd=fd)
        # Copy only after the killed process and the cold recovery check.
        raw = os.pread(fd, SIZE, 0)
        check(len(raw) == SIZE, "short server socket recording")
        with (path/"requests.sockets").open("xb") as f:
            f.write(MAGIC)
            for name in ("client", "requests.bin"):
                f.write(sha256((path/name).read_bytes()).digest())
            f.write(sha256(raw).digest())
            f.write(raw)


def intervals(j, server, tcp, admit, ready, sent, earliest):
    seq, poll, observed, readable = server[:4]
    rx, tx = server[4:11], server[11:]
    transfer(rx)
    transfer(tx)
    check(seq == j+1 and readable in (0, 1) and 0 < poll <= observed <= rx[0] and
          rx[1] <= admit <= ready <= tx[0] and tx[1] <= sent, "wrong server socket or clock order")
    start, sampled, written, finish, checked, before, after = tcp
    # TLS may receive bytes before the sender returns. Count only the
    # portion that must remain after the final successful write.
    delay = max(0, earliest(observed)-written)
    prefix = earliest(admit)-start
    check(0 <= delay <= prefix <= finish-start, "inconsistent client and server clocks")
    return dict(slot=j+1, lane=j%20+1, rtt_ns=finish-start, during=after-before,
                write_done_ns=written-start, first_probe_ns=sampled-start, last_probe_ns=checked-finish,
                before_admission_min_ns=prefix, write_to_poll_min_ns=delay, readable=readable,
                poll_ns=observed-poll, to_read_ns=rx[0]-observed, read_ns=rx[1]-rx[0],
                to_admission_ns=admit-rx[1], admitted_to_ready_ns=ready-admit)


def read_recording(path):
    with (path/"requests.sockets").open("rb") as f:
        check(f.read(8) == MAGIC, "unknown server recording")
        client_hash, trace_hash, digest = f.read(32), f.read(32), f.read(32)
        server = f.read(SIZE+1)
    check(len(server) == SIZE and sha256(server).digest() == digest, "damaged server recording")
    return client_hash, trace_hash, digest, server


def report(path, tcp_path, slot=None):
    from exchange_bounds import load
    from reply_gaps import Clocks
    import request_tcp
    client_hash, trace_hash, digest, server = read_recording(path)
    client = (path/"client").read_bytes()
    check(sha256(client).digest() == client_hash, "different server and client trial")
    tcp = request_tcp.read_recording(tcp_path, client)
    summary = request_tcp.verify(client, tcp, slot)
    trace = dict(client_sha256=client_hash.hex(), trace_sha256=trace_hash.hex())
    samples, _, _, _ = load(path.parent, dict(row=dict(case=path.name), trace=trace))
    clock = Clocks(samples, 5)
    _, _, admits, ready, sends = samples
    results = dict(tcp=summary, server_sha256=digest.hex(), **trace, clock_rate_percent=5)
    for j, (s, c) in enumerate(zip(SERVER.iter_unpack(server), request_tcp.ROW.iter_unpack(tcp), strict=True)):
        row = intervals(j, s, c, admits[j], ready[j], sends[j], clock.earliest)
        if slot == j+1:
            results["selected"] = row
        op = "SET" if (j%20+j//20)%20 in (0,7,14) else "GET"
        if op not in results:
            results[op] = dict(total=0, readable=0, delayed=0, delayed_with_change=0, longest=row, largest_bound=row)
        counts = results[op]
        counts["total"] += 1
        counts["readable"] += row["readable"]
        if row["readable"] and row["write_to_poll_min_ns"] >= request_tcp.BUDGET:
            counts["delayed"] += 1
            counts["delayed_with_change"] += row["during"] > 0
        if row["rtt_ns"] > counts["longest"]["rtt_ns"]:
            counts["longest"] = row
        if row["write_to_poll_min_ns"] > counts["largest_bound"]["write_to_poll_min_ns"]:
            counts["largest_bound"] = row
    # The slowest round trip may have spent very little time at the
    # receiving socket. Keep its server breakdown alongside that bound.
    selected = [results[op][what] for op in ("GET", "SET") for what in ("longest", "largest_bound")]
    if slot is not None:
        selected.append(results["selected"])
    wanted = {r["slot"] for r in selected}
    with (path/"requests.bin").open("rb") as f:
        digest = sha256()
        while chunk := f.read(4096*REQUEST.size):
            digest.update(chunk)
            for x in REQUEST.iter_unpack(chunk):
                number = x[0]+x[1]*20
                if number in wanted:
                    for r in selected:
                        if r["slot"] == number:
                            r["server_ns"] = dict(zip(STAGES, durations(x), strict=True))
        check(digest.digest() == trace_hash, "server recording changed during report")
    return results


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("case", type=Path, help="server recording directory")
    cli.add_argument("tcp", type=Path, help="matching client .tcp file")
    cli.add_argument("--slot", type=int, help="one-based request slot")
    args = cli.parse_args()
    print(json.dumps(report(args.case, args.tcp, args.slot), sort_keys=True))
