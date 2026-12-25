# SPDX-License-Identifier: BUSL-1.1
"""Independent multi-interval replay, interrupted replies and stale-value controls."""
from contextlib import closing
import gzip
from io import BytesIO
import json
import os
from pathlib import Path
import signal
import struct
import subprocess
import sys
import tempfile
import time

from network import Reopened, serve

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"tools"))
from sparse_epochs import (Epoch, LIMIT, Plan, STRIDE, audit, fields, payload, receipt, state,
                           verify_population, version_width, write)
from stream_check import verify

tower,latency = sys.argv[1:]
password = "epoch-test"
env = dict(os.environ,TOWER_PASSWORD=password)


def reject(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted bad sparse epoch")


def silent(_):
    pass


# A slot in the final legal epoch reads a value from an earlier epoch
# using an ID above 32 bits. Lookups must remain lane-local.
plan = Plan(100_000_000_000,LIMIT,1,513)
reject(Plan,plan.keys,LIMIT+1,1)
reject(Plan,plan.keys,2,1,STRIDE+1)
reject(Plan,plan.keys+16,1,1)
with state() as db:
    e = Epoch(plan,LIMIT-1,db)
    slot,k,_ = next(x for x in plan.lane(e.index,15) if x[2] and x[1]>2**32)
    prior = (LIMIT-2)*STRIDE+16
    db.execute("INSERT INTO versions VALUES (?,?)",(k,prior))
    buf = BytesIO()
    e.prepare(buf)
    data = buf.getvalue()
    assert len(data)==72+8*plan.operations and struct.unpack_from("<Q",data,72+8*slot)==(prior,)
    args = [latency,*plan.args(e.index,["--auth","1"])]
    for corrupt in (data[:-1],data+b"x",bytes(72)+data[72:],data[:72]+struct.pack("<Q",prior)+data[80:],
                    data[:72]+struct.pack("<Q",e.index*STRIDE+1)+data[80:]):
        proc = subprocess.run(args,input=corrupt,env=env,capture_output=True,timeout=4)
        assert proc.returncode==1 and b"sparse" in proc.stderr and not proc.stdout


def run_series(root,interrupt):
    # The second boundary splits a socket round. The hot range makes
    # repeated updates and reads from an earlier interval unavoidable.
    plan = Plan(512,3,2 if interrupt else 1,521,16,2,1,64,90)
    journal = root/"history"
    options = dict(reactor=True,password=password,executable=tower,ring=True,word=True)
    dbfile = str(root/"db")
    output = []
    with serve(dbfile,**options) as (port,server),closing(Reopened(port)) as c:
        assert c("AUTH",password)==b"+OK"
        def run(index,prior,log):
            args = [latency,*plan.args(index,["--auth",str(port)])]
            with subprocess.Popen(args,stdin=prior,stdout=log,env=env) as child:
                try:
                    if interrupt and index==2:
                        deadline = time.monotonic()+20
                        while b"WINDOW second=1 " not in Path(log.name).read_bytes():
                            assert child.poll() is None and time.monotonic()<deadline
                            time.sleep(.005)
                        server.send_signal(signal.SIGSTOP)
                        time.sleep(.1)
                        server.kill()
                        assert server.wait(5)<0
                    return child.wait(20)
                finally:
                    if child.poll() is None:
                        child.kill()
        assert write(journal,plan,c,run,report=output.append)==(4 if interrupt else 0)
        if not interrupt:
            server.kill()
            assert server.wait(5)<0
    assert output[0]["inherited_gets"]==0 and all(r["inherited_gets"]>0 for r in output[1:])
    assert ("p99_ns" in output[2]) != interrupt
    replay = []
    expected = audit(journal,report=replay.append)
    assert replay==output and expected["interrupted"]==interrupt
    assert (expected["replies"] < 3*plan.operations if interrupt else expected["replies"]==3*plan.operations)
    assert expected["acknowledged_sets"]==sum(r["sets"] for r in output)
    raw = gzip.decompress((journal/"2.txt.gz").read_bytes()).decode("ascii")
    assert password not in raw
    temp = root/"raw"
    temp.write_text(raw)
    reject(verify,temp)
    if interrupt:
        assert 1<=output[-1]["unresolved"]<=plan.clients
        assert 0<=expected["pending_sets"]<=output[-1]["unresolved"]
        assert raw.count("SPARSE_CUT ")==plan.clients
    with serve(dbfile,**options) as (port,_),closing(Reopened(port)) as c:
        assert c("AUTH",password)==b"+OK"
        result = audit(journal,c,report=silent)
        assert result["checked"]==plan.keys and result["pending_previous"]+result["pending_attempted"]==result["pending_sets"]
        # Independently compute confirmed keys and every version read.
        history = {}
        before = {}
        pending = {}
        for i in range(3):
            limits = None
            if i==2 and interrupt:
                limits = [fields(line.split()[1:]) for line in raw.splitlines() if line.startswith("SPARSE_CUT ")]
            n = changed = inherited = 0
            older = history.copy()
            for lane in range(plan.clients):
                for j,(slot,key,read) in enumerate(plan.lane(i,lane)):
                    if limits and j==limits[lane]["replies"]:
                        if limits[lane]["pending"] and not read:
                            pending[key] = i*STRIDE+slot+1
                        break
                    if read:
                        changed += key in history
                        inherited += key in history and history[key]<=i*STRIDE
                    else:
                        history[key] = i*STRIDE+slot+1
                        n += 1
            assert (n,changed,inherited)==tuple(output[i][k] for k in ("sets","updated_gets","inherited_gets"))
            before = older
        assert result["changed"]==len(history)
        k = next(k for k,v in before.items() if history[k]!=v and k not in pending)
        key = k.to_bytes(8,"little")+bytes(range(248))
        value = payload(k,history[k])[:version_width(k)]
        assert c("GET",key)==value
        assert c("SET",key,payload(k,before[k])[:version_width(k)])==b"+OK"
        reject(audit,journal,c)
        assert c("SET",key,value,"PX",60000)==b"+OK"
        reject(audit,journal,c)
        assert c("SET",key,value)==b"+OK"
        assert c("SET","unexpected","x")==b"+OK"
        reject(audit,journal,c)
        assert c("DEL","unexpected")==b":1"
        assert audit(journal,c,report=silent)==result
        # An unresolved SET permits exactly two versions, even when
        # the older one was itself inherited from another epoch.
        with state() as db:
            db.executemany("INSERT INTO versions VALUES (?,?)",history.items())
            options = dict(pending)
            options[k] = 3*STRIDE+1
            assert verify_population(c,db,plan.keys,options)["pending_previous"]>=1
            assert c("SET",key,payload(k,options[k])[:version_width(k)])==b"+OK"
            assert verify_population(c,db,plan.keys,options)["pending_attempted"]>=1
            assert c("SET",key,payload(k,before[k])[:version_width(k)])==b"+OK"
            reject(verify_population,c,db,plan.keys,options)
    ledger = journal/"ledger.jsonl"
    rows = ledger.read_text().splitlines(keepends=True)
    for lines in (rows[:-1],rows+[rows[1]],rows[:1]+rows[2:]+rows[1:2]):
        ledger.write_text("".join(lines))
        reject(audit,journal)
    # Repair the file digest deliberately. Replay must still reject a
    # mismatched epoch, a shortened map or an invented reply prefix.
    archive = journal/"2.txt.gz"
    changes = raw.split("CHANGES 0 ")[1].split()
    bad = [raw.replace("sparse_epoch=2","sparse_epoch=1"),raw.split("CHANGES 0 ")[0],
           raw.replace(f"CHANGES 0 {changes[0]} {changes[1]} ",f"CHANGES 0 {changes[0]} 1 ")]
    if interrupt:
        bad += [raw.replace("SPARSE_CUT lane=0","SPARSE_CUT lane=1"),
                raw.replace(" pending="," pending=7",1),raw.replace(" attempted="," attempted=9",1)]
    for text in bad:
        archive.write_bytes(gzip.compress(text.encode()))
        last = receipt(archive,2,4 if interrupt else 0)
        ledger.write_text("".join(rows[:-1])+json.dumps(last)+"\n")
        reject(audit,journal)


for interruption in (False,True):
    with tempfile.TemporaryDirectory() as path:
        run_series(Path(path),interruption)
