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
RATE_ERROR = 5
STEPS = ("write_to_poll", "poll_to_admission", "service", "reply", "unresolved")


def dominant(row, finish, latest_ready):
    """Require a strict majority even at the least favorable clock offset and rate."""
    after_poll = row["to_read_ns"] + row["read_ns"] + row["to_admission_ns"]
    spans = (row["write_to_poll_min_ns"] if row["readable"] else 0,
             after_poll*(100-RATE_ERROR)//100,
             row["admitted_to_ready_ns"]*(100-RATE_ERROR)//100,
             max(0, finish-latest_ready))
    check(min(spans) >= 0 and sum(spans) <= row["rtt_ns"], "inconsistent round trip bounds")
    for stage, ns in zip(STEPS[:-1], spans, strict=True):
        if 2*ns > row["rtt_ns"]:
            return stage
    return "unresolved"


@contextmanager
def capture(path, scratch, *, count=LOAD):
    check(0 < count <= LOAD, "invalid socket sample count")
    check(scratch and scratch["trace"] and "socket_fd" not in scratch, "expected traced server")
    with sealed_recording(SIZE) as fd:
        yield dict(scratch, socket_fd=fd)
        # Copy only after the killed process and the cold recovery check.
        raw = os.pread(fd, count*SERVER.size, 0)
        check(len(raw) == count*SERVER.size, "short server socket recording")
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


def read_recording(path, count=LOAD):
    check(0 < count <= LOAD, "invalid socket sample count")
    with (path/"requests.sockets").open("rb") as f:
        check(f.read(8) == MAGIC, "unknown server recording")
        client_hash, trace_hash, digest = f.read(32), f.read(32), f.read(32)
        server = f.read(count*SERVER.size+1)
    check(len(server) == count*SERVER.size and sha256(server).digest() == digest, "damaged server recording")
    return client_hash, trace_hash, digest, server


def report(path, tcp_path, slot=None, *, queue=False):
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
    clock = Clocks(samples, RATE_ERROR)
    starts, ends, admits, ready, sends = samples
    results = dict(tcp=summary, server_sha256=digest.hex(), **trace, clock_rate_percent=RATE_ERROR)
    for j, (s, c) in enumerate(zip(SERVER.iter_unpack(server), request_tcp.ROW.iter_unpack(tcp), strict=True)):
        row = intervals(j, s, c, admits[j], ready[j], sends[j], clock.earliest)
        if slot == j+1:
            results["selected"] = row
        op = "SET" if (j%20+j//20)%20 in (0,7,14) else "GET"
        if op not in results:
            results[op] = dict(total=0, readable=0, delayed=0, delayed_with_change=0, longest=row, largest_bound=row,
                               long_rtt=dict.fromkeys(STEPS, 0), long_with_change=0)
        counts = results[op]
        counts["total"] += 1
        if row["rtt_ns"] >= 1_000_000:
            stage = dominant(row, c[3], clock.latest(ready[j]))
            counts["long_rtt"][stage] += 1
            counts["long_with_change"] += row["during"] > 0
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
    if queue:
        # Rewind on this connection until the preceding reply is no
        # longer outstanding when the next request becomes due.
        target = max((j for j in range(LOAD) if (j%20+j//20)%20 not in (0,7,14)),
                     key=lambda j: ends[j]-62500*j)
        head = target
        while head >= 20 and ends[head-20] > head*62500:
            head -= 20
        chain = [dict(slot=j+1, rtt_ns=ends[j]-starts[j]) for j in range(head, target+1, 20)]
        results["peak"] = dict(previous_ns=ends[head-20] if head >= 20 else 0, chain=chain)
        selected.extend(chain)
    wanted = {}
    for r in selected:
        wanted.setdefault(r["slot"], []).append(r)
    with (path/"requests.bin").open("rb") as f:
        digest = sha256()
        while chunk := f.read(4096*REQUEST.size):
            digest.update(chunk)
            for x in REQUEST.iter_unpack(chunk):
                number = x[0]+x[1]*20
                for r in wanted.get(number, ()):
                    r["server_ns"] = dict(zip(STAGES, durations(x), strict=True))
                    if queue:
                        j = number-1
                        poll = SERVER.unpack_from(server, j*SERVER.size)[2]
                        c = request_tcp.ROW.unpack_from(tcp, j*request_tcp.ROW.size)
                        r.update(origin=x[3], owner=x[4], start_ns=starts[j], during=c[6]-c[5],
                                 poll_return_ns=poll-admits[0])
        check(digest.digest() == trace_hash, "server recording changed during report")
    return results


def replay_queue(peak, percent):
    """Return time from scheduled arrival to verification for the final GET."""
    check(type(percent) is int and 0 <= percent <= 100, "invalid queue reduction")
    observed = revised = peak["previous_ns"]
    for link in peak["chain"]:
        due = (link["slot"]-1)*62500
        extra = link["start_ns"]-max(due, observed)
        reduction = link["server_ns"]["queue"]*percent//100
        check(extra >= 0 and 0 <= reduction <= link["rtt_ns"], "invalid queue replay")
        observed = link["start_ns"]+link["rtt_ns"]
        revised = max(due, revised)+extra+link["rtt_ns"]-reduction
    return revised-due


def verify_pair(item, result):
    """Cross-check an offline delivery summary against the ordinary SSD trace."""
    trace, row = item["trace"], item["row"]
    check(result["clock_rate_percent"] == RATE_ERROR and
          all(trace[k] == result[k] for k in ("client_sha256", "trace_sha256")),
          "different request schedule or clock allowance")
    tcp = result["tcp"]
    check(tcp["requests"] == row["LOAD"]["completed"] == LOAD and
          0 <= tcp["affected"] <= min(LOAD, tcp["during"]) and tcp["between"] >= 0,
          "wrong TCP totals")
    if "peak" in result:
        chain = result["peak"]["chain"]
        check(bool(chain), "missing preceding replies")
        prev = result["peak"]["previous_ns"]
        first = chain[0]["slot"]
        for i, link in enumerate(chain):
            number = first+20*i
            due = (number-1)*62500
            check(link["slot"] == number and 1 <= number <= LOAD and (prev > due) == bool(i)
                  and link["start_ns"] >= max(prev, due) and link["rtt_ns"] > 0
                  and 0 <= link["origin"] == chain[0]["origin"] < 4 and 0 <= link["owner"] < 4
                  and set(link["server_ns"]) == set(STAGES) and min(link["server_ns"].values()) >= 0,
                  "broken preceding reply chain")
            prev = link["start_ns"] + link["rtt_ns"]
        j = chain[-1]["slot"]-1
        check((j%20+j//20)%20 not in (0,7,14) and prev-j*62500 == row["GET"]["max_ns"],
              "wrong maximum scheduled GET")
    for op in ("GET", "SET"):
        counts = result[op]
        long = counts["long_rtt"]
        check(counts["total"] == row[op]["samples"] and
              0 <= counts["delayed_with_change"] <= min(tcp["affected"], counts["delayed"]) and
              counts["delayed"] <= counts["readable"] <= counts["total"] and
              set(long) == set(STEPS) and min(long.values()) >= 0 and
              sum(long.values()) == trace["large"][op]["samples"] and
              0 <= counts["long_with_change"] <= min(tcp["affected"], sum(long.values())),
              "different request or long round trip counts")
        check(all(counts["longest"][k] == tcp["longest"][op][k]
                  for k in ("slot", "rtt_ns", "write_done_ns", "during")), "wrong longest exchange")
        for sample in (counts["longest"], counts["largest_bound"]):
            j = sample["slot"]-1
            bound = sample["write_to_poll_min_ns"]
            stages = sample["server_ns"]
            check(0 <= j < LOAD and j%20+1 == sample["lane"] and
                  ((j%20+j//20)%20 in (0,7,14)) == (op == "SET") and
                  0 <= bound <= sample["before_admission_min_ns"] <= sample["rtt_ns"] and
                  bound+sample["write_done_ns"] <= sample["rtt_ns"] and
                  sample["rtt_ns"] <= counts["longest"]["rtt_ns"] and
                  bound <= counts["largest_bound"]["write_to_poll_min_ns"] and
                  set(stages) == set(STAGES) and min(stages.values()) >= 0 and
                  sum(stages[k] for k in STAGES[:10]) == sample["admitted_to_ready_ns"],
                  "invalid exchange example")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("case", type=Path, help="server recording directory")
    cli.add_argument("tcp", type=Path, help="matching client .tcp file")
    cli.add_argument("--slot", type=int, help="one-based request slot")
    cli.add_argument("--queue", action="store_true", help="retain earlier replies before the slowest scheduled GET")
    args = cli.parse_args()
    print(json.dumps(report(args.case, args.tcp, args.slot, queue=args.queue), sort_keys=True))
