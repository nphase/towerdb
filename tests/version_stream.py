# SPDX-License-Identifier: BUSL-1.1
"""Stream skewed and uniform values across non-divisible arrival windows."""
from contextlib import closing
from hashlib import sha256
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from network import Reopened, serve

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT/"tools"),str(ROOT/"ci")]
from stream_check import verify, version_width
from cache_schedule import history, payload

tower, latency = sys.argv[1:]
prefix = [latency, "--versioned-capacity", "--windows-stream"]
poll = ["--poll-workers","2"]
password = "versions-stream-test"
env = dict(os.environ,TOWER_PASSWORD=password)


def rejects(path, client=None, **kwargs):
    try:
        verify(path,client,**kwargs)
    except ValueError:
        return
    raise AssertionError("accepted corrupted stream or database")


# A watched version stream needs complete rounds and a phase-only clock.
for bad in ([], ["--trace-dispatch",*poll], [*poll,"--watch-cpu","0"],
            [*poll,"--watch-cpu","0","--watch-origin"]):
    assert subprocess.run(prefix+bad+["1","16","300","1","320","8192"],
                          timeout=5,capture_output=True).returncode == 2
for opt in (["--watch-origin"],["--report-cpu","1"]):
    assert subprocess.run(prefix+poll+["--watch-cpu","0",*opt,"1","16","320","1","320","8192"],
                          timeout=5,capture_output=True).returncode == 2


mix = [latency,"--versioned-mix","--preload-msetnx","1","--windows-stream"]
for args,limit in ((mix,8388608),(prefix,4194304)):
    assert subprocess.run([*args,*poll,"1","16","320","1",str(limit+16),"8192"],
                          timeout=5,capture_output=True).returncode==2
assert subprocess.run([*mix[:3],"4",mix[-1],"--owner-sockets","mixed",*poll,"--auth",
                       "1","20","320","1","320","8192"],env=env,timeout=5,capture_output=True).returncode==2
for bad in ([latency,"--versioned-mix","--windows-stream"], [*mix[:-1],"--windows"],
            [*mix[:2],"--prepare-msetnx",*mix[3:]], [*mix[:2],"--verify-mget",*mix[3:]]):
    assert subprocess.run(bad+poll+["1","16","320","1","320","8192"],
                          timeout=5,capture_output=True).returncode == 2


def run(root, clients, keys, hot, variable=False):
    path,output = str(root/"db"),root/"client"
    rate,seconds = 419,2
    # 40 clients used to select key routing specific to mixed-width
    # streams. Fixed-width schedules always use one residue per socket.
    with serve(path,reactor=True,password=password,executable=tower) as (port,proc):
        args = [*(mix if variable else prefix),*poll,"--auth",str(port),str(clients),str(rate),str(seconds),str(keys),"8192"]
        if hot:
            args.extend([str(hot),"90"])
        original = subprocess.check_output(args,text=True,env=env,timeout=12)
        assert password not in original
        proc.kill()
        assert proc.wait(10)<0
    output.write_text(original)
    versions,reads,writes,_,updates = history(keys,clients,rate*seconds,hot,90 if hot else 0)
    data = verify(output,deadlines=True,wait_bounds=True,timing=True)
    assert data["commands"] == rate*seconds and data["deadlines"]["gets"] == sum(reads.values())
    assert data["digest"] == sha256(b"".join(v.to_bytes(8,"little") for v in versions)).hexdigest()
    assert data["history"] == dict(changed_keys=len(writes),updated_gets=updates)
    assert data["no_prior_wait"]["late_lower"] == data["no_prior_wait"]["late_upper"] <= data["late_gets"]
    late = data["no_prior_wait"]["late_gets"]
    assert sum(late[k] for k in ("dispatch_only","rtt_only","both","combined")) == data["no_prior_wait"]["late_lower"]
    assert data["timing"]["dispatch_ns"] == data["timing"]["blocked_ns"]+data["timing"]["other_ns"]
    corrupted = root/"corrupt"
    if variable:
        assert data["version_mix"] == 1
        assert [sum(version_width(k)==n for k in range(keys)) for n in (128,512,8192)] == [448,60,4]
        for n,hits in data["widths"].items():
            for op,totals in (("gets",reads),("sets",writes)):
                assert hits[op] == sum(v for k,v in totals.items() if version_width(k)==n)
            assert hits["p99_ns"] <= hits["p999_ns"] <= hits["max_ns"]
        assert sum(h["late"] for h in data["widths"].values())==data["late_gets"]
        for old,new in (("version_mix=1","version_mix=2"), ("max_value_bytes=","value_bytes="),
                        ("preload_owners=1","preload_owners=0"), ("PRELOAD groups=","PRELOAD groups=9999"),
                        ("WIDTH_LATE bytes_128=","WIDTH_LATE bytes_128=9999"),
                        ("GET_512 samples=","GET_512 samples=9999"),
                        ("GET_8192_SUM dispatch_ns=","GET_8192_SUM dispatch_ns=9999")):
            assert old in original
            corrupted.write_text(original.replace(old,new,1))
            rejects(corrupted)
    for old,new in (("ACKS 0 ","ACKS 0 5 "),("ACKS 256 ","ACKS 257 "),("own_late=","own_late=99999"),
                    ("WINDOW second=2","WINDOW second=1"),("UNBLOCKED samples=","UNBLOCKED samples=0 bad="),
                    ("stream_slots=16384","stream_slots=1"),("HISTORY ","REFUSED_SLOT slot=4\nHISTORY "),
                    ("HISTORY updated_gets=","HISTORY updated_gets=9999"),
                    (" sum_ns="," sum_ns=7777"),(" after_set="," after_set=99999"),
                    (" dispatch_only="," dispatch_only=9999"),(" combined="," missing="),
                    ("DISPATCH after_get=","DISPATCH after_get=99999")):
        assert old in original
        corrupted.write_text(original.replace(old,new,1))
        rejects(corrupted)
    damaged = original.splitlines()
    pos = next(i for i,line in enumerate(damaged) if line.startswith("ACKS 0 "))
    fields = damaged[pos].split()
    fields[2] = str(int(fields[2])+clients)
    damaged[pos] = " ".join(fields)
    corrupted.write_text("\n".join(damaged)+"\n")
    rejects(corrupted)
    corrupted.write_text(original.split("ACKS 256 ")[0])
    rejects(corrupted)
    with serve(path,reactor=True,password=password,executable=tower) as (port,_), closing(Reopened(port)) as client:
        assert client("AUTH",password) == b"+OK"
        got = verify(output,client,population_wait_ms=0)
        assert got["checked"] == got["persistent"] == keys and got["expired"]==0
        k = next(iter(writes))
        key = k.to_bytes(8,"little")+bytes(range(248))
        size = version_width(k) if variable else 8192
        assert client("SET",key,payload(k,0)[:size]) == b"+OK"
        rejects(output,client)
        if variable:
            assert client("SET",key,payload(k,versions[k])[:size-1]) == b"+OK"
            rejects(output,client)
        assert client("SET",key,payload(k,versions[k])[:size],"PX",60000) == b"+OK"
        rejects(output,client)
        assert client("SET",key,payload(k,versions[k])[:size]) == b"+OK"
        assert client("SET","outside","x") == b"+OK"
        rejects(output,client,population_wait_ms=0)


for sockets,population,hot in ((16,320,32),(40,320,0)):
    with tempfile.TemporaryDirectory() as d:
        run(Path(d),sockets,population,hot)

with tempfile.TemporaryDirectory() as d:
    run(Path(d),16,512,0,True)
