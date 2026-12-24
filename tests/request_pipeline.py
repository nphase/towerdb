# SPDX-License-Identifier: BUSL-1.1
"""Make a client fill each credit window before the peer releases any replies."""
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from pathlib import Path
import socket
import subprocess
import sys
import time

from network import reply

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"ci"))
import isolated_arrivals
from cycle_ledger import expires, key, requests, value

BINARY = sys.argv[1]
TOTAL = 400
PLAN = list(requests(20,TOTAL))
REFUSED = {7, 71, 140, 293}


def run(setting,trace=True,paired=False,control=False):
    depth = setting or 1
    versions = [0]*20
    refused = set()

    def lane(i, sock):
        sock.settimeout(6)
        with sock, sock.makefile("rb") as stream:
            if paired:
                assert reply(stream) == [b"TOWER.TRACE",str(i+1).encode()]
                sock.sendall(b"+OK\r\n")
            for start in range(0,20,depth):
                responses = []
                for n in range(start,min(20,start+depth)):
                    packet = reply(stream)
                    slot = 20*n+i
                    k,put = PLAN[slot]
                    assert k == i
                    if put:
                        extra = [b"PX",b"1"] if expires(slot+1) else []
                        assert packet == [b"SET",key(i),value(i,slot+1),*extra]
                        if slot in REFUSED and not control:
                            refused.add(slot)
                            responses.append(b"-OOM storage capacity reached\r\n")
                        else:
                            versions[i] = slot+1
                            responses.append(b"+OK\r\n")
                    else:
                        assert packet == [b"GET",key(i)]
                        if expires(versions[i]):
                            responses.append(b"$-1\r\n")
                        else:
                            data = value(i,versions[i])
                            responses.append(b"$%d\r\n" % len(data)+data+b"\r\n")
                # Split a null prefix, then coalesce the remaining replies.
                buf = b"".join(responses)
                pos = buf.find(b"$-1\r\n")
                if pos >= 0:
                    sock.sendall(buf[:pos+1])
                    time.sleep(.002)
                    buf = buf[pos+1:]
                sock.sendall(buf)

    with socket.create_server(("127.0.0.1",0),backlog=32) as server:
        server.settimeout(10)
        options = ["--pipeline-depth",str(setting)] if setting else []
        capture = ["--trace-requests"] if paired else ["--trace-arrivals"] if trace else []
        cmd = [BINARY,*capture,"--churn-ms","1","--windows","--arrival-depth",
               *options,"--poll-workers","2",str(server.getsockname()[1]),"20",str(TOTAL),"1","20"]
        with subprocess.Popen(cmd,stdout=subprocess.PIPE,text=True) as proc:
            with server.accept()[0] as load, load.makefile("rb") as stream:
                load.settimeout(6)
                for i in range(20):
                    assert reply(stream) == [b"SET",key(i),value(i,0)]
                    load.sendall(b"+OK\r\n")
            with ThreadPoolExecutor(max_workers=20) as pool:
                jobs = [pool.submit(lane,i,server.accept()[0]) for i in range(20)]
                for job in jobs:
                    job.result(timeout=9)
            log,_ = proc.communicate(timeout=6)
            assert proc.returncode == (0 if control else 3)
            assert refused == (set() if control else REFUSED)
    rows, records = {}, []
    for line in log.splitlines()[1:]:
        label,*fields = line.split()
        if label == "CLIENT":
            records.append(fields)
        else:
            rows[label] = {k:int(v) for k,v in (part.split("=") for part in fields)}
    assert len(records) == (TOTAL if trace else 0)
    assert "arrival_depth=1" in log.splitlines()[0].split()
    assert rows["VERSIONS"] == {f"k{i}":v for i,v in enumerate(versions)}
    assert rows["REFUSED_SLOTS"] == {f"s{i}":1 for i in refused}
    assert rows["GET_MISS"]["samples"] and rows["GET"]["samples"] == 340
    assert rows["CAPACITY"]["refused"] == len(refused)
    assert ("PIPELINE" in rows) == bool(setting)
    if setting:
        assert rows["PIPELINE"]["peak"] == depth
    if depth > 1:
        assert rows["PIPELINE"]["refreshed"] > 0
    if not trace:
        counts = rows["GET_AHEAD"]
        assert counts["samples"] == 340 and 0 < counts["free"] < 340
        assert 0 <= counts["p99"] <= counts["p999"] == counts["p9999"] == counts["max"] <= 19
        return
    blocked = overlap = 0
    counts = []
    late = {"free_dispatch_only":0,"free_rtt_only":0,"free_both":0,"free_combined":0}
    for j,(lane_id,seq,op,due,sent,end) in enumerate(records):
        assert (int(lane_id),int(seq)) == (j%20+1,j//20)
        assert op == ("REFUSED" if j in refused else "SET" if PLAN[j][1] else "GET")
        due,sent,end = map(int,(due,sent,end))
        assert due == j*2500000 and due <= sent <= end
        prior = int(records[j-20*depth][-1]) if j >= 20*depth else 0
        assert sent >= prior
        if j >= 20:
            assert end >= int(records[j-20][-1]) and sent >= int(records[j-20][-2])
            overlap += sent < int(records[j-20][-1])
        if op == "GET":
            blocked += max(0,prior-due)
            counts.append(sum(int(r[-1]) > due for r in records[j%20:j:20]))
            if not counts[-1] and end-due >= 250000:
                category = (sent-due >= 250000)+2*(end-sent >= 250000)
                late[("free_combined","free_dispatch_only","free_rtt_only","free_both")[category]] += 1
    counts.sort()
    assert rows["GET_AHEAD"] == dict(samples=len(counts),p99=counts[-4],p999=counts[-1],
                                     p9999=counts[-1],max=counts[-1],free=counts.count(0),**late)
    assert overlap == (rows["PIPELINE"]["overlapped"] if setting else 0)
    assert blocked == rows["DISPATCH"]["blocked_ns"] == rows["WINDOW"]["blocked_ns"]
    if control:
        client = log.encode()
        row = dict(plan=dict(clients=20,rate=TOTAL,seconds=1,mixed_records=1),
                   LOAD=rows["LOAD"],log=sha256(client).hexdigest(),windows=[rows["WINDOW"]])
        windows = isolated_arrivals.analyze(row,client)
        isolated_arrivals.verify(row,windows)


for depth in ("-1","0","17","2x"):
    assert subprocess.run([BINARY,"--churn-ms","1","--windows","--pipeline-depth",depth,
                           "--poll-workers","2","1","20","400","1","20"],timeout=5).returncode == 2
for mode in ("--windows-local","--windows-stream","--windows-gaps"):
    assert subprocess.run([BINARY,"--churn-ms","1",mode,"--pipeline-depth","2",
                           "--poll-workers","2","1","20","400","1","20"],timeout=5).returncode == 2
    assert subprocess.run([BINARY,"--churn-ms","1",mode,"--arrival-depth",
                           "--poll-workers","2","1","20","400","1","20"],timeout=5).returncode == 2
for depth in (0,1,4,16):
    run(depth)
run(4,trace=False)
run(4,paired=True)
run(0,control=True)
