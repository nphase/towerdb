# SPDX-License-Identifier: BUSL-1.1
"""Carry a deliberately delayed reply across an interval and audit a server loss."""
from contextlib import closing
import gzip
from io import StringIO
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
from continuous import Replay, arguments, audit, prepare, validate, write
from sparse_epochs import Plan, STRIDE, fields, payload, receipt, state, verify_population, version_width

tower,latency = sys.argv[1:]
password = "continuous-test"
env = dict(os.environ,TOWER_PASSWORD=password)


def silent(_):
    pass


def reject(fn,*args,**kwargs):
    try:
        fn(*args,**kwargs)
    except ValueError:
        return
    raise AssertionError("accepted incorrect continuous history")


for depth in (-1,True,17):
    reject(validate,Plan(512,2,1,512),depth)
reject(validate,Plan(512,2,1,513))
reject(validate,Plan(512,8,86400,16))
for depth,continuous in ((1,False),(0,True),(17,True)):
    args = Plan(512,2,1,512).args(0,["--auth","1"],continuous=continuous)
    pos = args.index("--poll-workers")
    args[pos:pos] = ["--pipeline-depth",str(depth)]
    bad = subprocess.run([latency,*args],env=env,capture_output=True,timeout=5)
    assert bad.returncode==2 and not bad.stdout
# Check every prepared word in file order. Include a partial block,
# a high ID and reuse of a previous interval's version.
p = Plan(100_000_000_000,3,2,1030,4,2,1,32,80)
with tempfile.TemporaryFile() as data,tempfile.TemporaryFile("w+") as ledger:
    prepare(p,data,ledger)
    raw = data.read()
    assert len(raw)==80+p.operations*p.epochs*8
    versions = {}
    prior = high = 0
    pos = 80
    for index in range(p.epochs):
        for lane in range(p.clients):
            for slot,k,read in p.lane(index,lane):
                if not read:
                    versions[k] = index*STRIDE+slot+1
                v = versions.get(k,0)
                assert struct.unpack_from("<Q",raw,pos)==(v,)
                prior += read and 0<v<=index*STRIDE
                high += k>2**32
                pos += 8
    assert prior and high and pos==len(raw)
    for corrupt in (raw[:-1],raw+b"x",bytes(80)+raw[80:]):
        with tempfile.TemporaryFile() as bad:
            bad.write(corrupt)
            bad.seek(0)
            proc = subprocess.run([latency,*arguments(p,["--auth","1"])],stdin=bad,
                                  env=env,capture_output=True,timeout=5)
            assert proc.returncode==1 and b"continuous" in proc.stderr and not proc.stdout


def tiny_epochs():
    # Every pending command crosses into a new epoch. Only one key per
    # lane, including multiple overwrites, with a partially sent tail.
    plan = Plan(4,20,1,4,4,1,1)
    raw = "PRELOAD groups=1 elapsed_ns=1\n"
    writes = [[] for _ in range(plan.clients)]
    for lane,(pending,sending,prepared) in enumerate(((16,0,16),(15,1,15),(8,0,9),(0,0,1))):
        digest = 0
        for epoch in range(pending):
            slot,k,read = next(plan.lane(epoch,lane))
            v = 0 if read else epoch*STRIDE+slot+1
            if not read:
                writes[lane].append((k,v))
            for word in (2*k+read,v):
                digest = (digest^word)*1099511628211 & ((1<<64)-1)
        raw += (f"PREFIX lane={lane} replies=0 sets=0 updated=0 pending={pending} sending={sending} "
                f"pending_checksum={digest} checksum=0 blocks={prepared} read_ns=0 max_ns=0\n")
    with state(None) as db:
        replay = Replay(plan,db,depth=16)
        replay.interrupted(StringIO(raw))
        assert replay.attempts==writes and max(map(len,writes))>1 and not replay.changed
        reject(Replay(plan,db,depth=16).interrupted,StringIO(raw.replace("sending=1","sending=0")))


def ordered_writes(root):
    # One socket attempts A1, B2, A3. Each individual key could have
    # retained its previous version, but only four combinations can occur.
    pending = {0:[11,13],1:[12]}
    attempts = [[(0,11),(1,12),(0,13)]]
    with serve(str(root/"order"),reactor=True,password=password,executable=tower,
               ring=True,word=True) as (port,_),closing(Reopened(port)) as c,state(None) as db:
        assert c("AUTH",password)==b"+OK"
        db.execute("INSERT INTO versions VALUES (0,7)")
        for a,b,count in ((7,0,0),(11,0,1),(11,12,2),(13,12,3),(7,12,None),(13,0,None),
                          (14,12,None),(0,0,None)):
            for k,v in enumerate((a,b)):
                key = k.to_bytes(8,"little")+bytes(range(248))
                assert c("SET",key,payload(k,v)[:version_width(k)])==b"+OK"
            if count is None:
                reject(verify_population,c,db,2,pending,attempts=attempts)
            else:
                result = verify_population(c,db,2,pending,attempts=attempts)
                assert result["pending_published"]==count and result["pending_attempted"]==min(2,count)
                assert result["pending_observed"]==[[0,0 if a==7 else a],[1,b]]


def exercise(root,cut,depth=0):
    # Each interval spans 515 rounds. Each second splits a round.
    plan = Plan(512,3,2,1030,4,2,1,32,80)
    journal = root/"history"
    options = dict(reactor=True,password=password,executable=tower,ring=True,word=True)
    dbfile = str(root/"db")
    results = []
    with serve(dbfile,**options) as (port,server),closing(Reopened(port)) as c:
        assert c("AUTH",password)==b"+OK"
        def run(index,prior,log):
            assert not index
            cmd = [latency,*arguments(plan,["--auth",str(port)],depth=depth)]
            with subprocess.Popen(cmd,stdin=prior,stdout=log,env=env) as child:
                try:
                    deadline = time.monotonic()+20
                    marker = b"WINDOW second=3 " if cut else b"WINDOW second=1 "
                    while marker not in Path(log.name).read_bytes():
                        assert child.poll() is None and time.monotonic()<deadline
                        time.sleep(.005)
                    server.send_signal(signal.SIGSTOP)
                    if cut:
                        time.sleep(.08)
                        server.kill()
                        assert server.wait(5)<0
                    else:
                        # Cross t=2s. Waiting for a reconnect or resetting
                        # the clock would hide the backlog or the late GETs.
                        time.sleep(1.15)
                        server.send_signal(signal.SIGCONT)
                    return child.wait(20)
                finally:
                    if child.poll() is None:
                        child.kill()
        assert write(journal,plan,c,run,report=results.append,depth=depth)==(4 if cut else 0)
        if not cut:
            server.kill()
            assert server.wait(5)<0
    summary = audit(journal,report=silent)
    assert results==[summary] and summary["interrupted"]==cut
    assert summary["inherited_gets"] and ("p99_ns" in summary)!=cut
    archive = journal/"stream.txt.gz"
    raw = gzip.decompress(archive.read_bytes()).decode("ascii")
    assert raw.count("PRELOAD ")==1 and password not in raw
    rows = [fields(line.split()[1:]) for line in raw.splitlines() if line.startswith("PREFIX ")]
    assert len(rows)==plan.clients
    assert summary.get("pipeline_depth",0)==depth
    if depth:
        if cut:
            assert summary["unresolved"]>plan.clients and "pipeline" not in summary
        else:
            assert summary["pipeline"]["peak"]==depth and summary["pipeline"]["overlapped"]>0
    if cut:
        assert 1<=summary["unresolved"]<=plan.clients*(depth or 1) and 3*plan.rate<=summary["replies"]<3*plan.operations
    else:
        windows = [fields(line.split()[1:]) for line in raw.splitlines() if line.startswith("WINDOW ")]
        assert summary["boundaries"]==[w["backlog"] for w in windows[1::2]]
        assert summary["peak_backlog"]==max(w["backlog"] for w in windows)
        assert summary["boundaries"][0]>0 and windows[2]["late"]>0
        assert summary["replies"]==plan.operations*3 and summary["io"]["blocks"]==24
    # Independently merge only verified replies per socket. Future
    # projections (including SETs) must never affect the cold scan.
    history,pending = {},{}
    for lane,row in enumerate(rows):
        j = 0
        for i in range(plan.epochs):
            for slot,k,read in plan.lane(i,lane):
                if not read:
                    if j<row["replies"]:
                        history[k] = i*STRIDE+slot+1
                    elif j<row["replies"]+row["pending"]:
                        pending.setdefault(k,[]).append(i*STRIDE+slot+1)
                j += 1
    assert len(history)==summary["changed"] and sum(map(len,pending.values()))==summary["pending_sets"]
    if depth:
        assert len(pending)==summary["pending_keys"]
    with serve(dbfile,**options) as (port,_),closing(Reopened(port)) as c:
        assert c("AUTH",password)==b"+OK"
        result = audit(journal,c,report=silent)
        assert result["checked"]==plan.keys and result["pending_previous"]+result["pending_attempted"]==len(pending)
        k = next(k for k,v in history.items() if v>STRIDE and k not in pending)
        key = k.to_bytes(8,"little")+bytes(range(248))
        assert c("GET",key)==payload(k,history[k])[:version_width(k)]
        assert c("SET",key,payload(k,0)[:version_width(k)])==b"+OK"
        reject(audit,journal,c,report=silent)
    ledger = journal/"ledger.jsonl"
    lines = ledger.read_text().splitlines(keepends=True)
    ledger.write_text("".join(lines[:-1]))
    reject(audit,journal,report=silent)
    # Recompute the receipt so that replay must find the discrepancy.
    mutations = [raw.replace(" attempted="," attempted=5",1)]
    if depth:
        mutations = [raw.replace(" sending="," sending=2",1),
                     raw.replace(" pending_checksum="," pending_checksum=5",1),
                     raw.replace(f"pipeline_depth={depth}","pipeline_depth=1")]
        if not cut:
            mutations.extend([raw.replace("PIPELINE peak=","PIPELINE peak=5",1),
                              raw.replace(" refreshed=0"," refreshed=1",1)])
    for bad in (*mutations,raw.replace("epoch_seconds=2","epoch_seconds=1"), raw.replace("PREFIX lane=1","PREFIX lane=2"),
                raw.replace(" checksum="," checksum=9",1),raw.replace(" replies="," replies=5",1),
                raw.replace(" pending="," pending=2",1),
                raw.replace(" blocks="," blocks=4",1),raw.replace(" refused=0"," refused=1",1),
                raw+"EXTRA\n"):
        archive.write_bytes(gzip.compress(bad.encode("ascii")))
        ledger.write_text("".join(lines[:-1])+json.dumps(receipt(archive,0,4 if cut else 0))+"\n")
        reject(audit,journal,report=silent)


def bad_predictions(root,depth=0):
    # An impossible write version must stop before it is sent. A stale
    # but otherwise valid GET prediction must fail reply verification.
    plan = Plan(128,2,1,512,4,2,1,8,95)
    for is_read in (False,True):
        with tempfile.TemporaryFile() as data,tempfile.TemporaryFile("w+") as ledger:
            prepare(plan,data,ledger)
            raw = data.read()
            for j,(_,_,read) in enumerate(plan.lane(0,0)):
                offset = 80+8*j
                if read==is_read and struct.unpack_from("<Q",raw,offset)[0]:
                    break
            else:
                raise AssertionError("no nonzero prediction")
            data.seek(offset)
            data.write(bytes(8))
            data.seek(0)
            with serve(str(root/f"bad-{is_read}"),reactor=True,password=password,executable=tower,
                       ring=True,word=True) as (port,_):
                proc = subprocess.run([latency,*arguments(plan,["--auth",str(port)],depth=depth)],env=env,
                                      stdin=data,capture_output=True,timeout=15)
                reason = b"unexpected reply bytes" if is_read else b"invalid continuous version"
                assert proc.returncode==1 and reason in proc.stderr and b"PREFIX " not in proc.stdout


tiny_epochs()
with tempfile.TemporaryDirectory() as tmp:
    ordered_writes(Path(tmp))

for depth in (0,16):
    with tempfile.TemporaryDirectory() as tmp:
        bad_predictions(Path(tmp),depth)
    for cut in (False,True):
        with tempfile.TemporaryDirectory() as tmp:
            exercise(Path(tmp),cut,depth)
