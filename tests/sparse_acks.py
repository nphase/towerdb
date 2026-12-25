# SPDX-License-Identifier: BUSL-1.1
"""Cross-check large schedules offline, then recover real uniform and skewed data."""
from contextlib import closing
from hashlib import sha256
from io import StringIO
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from network import Reopened, serve

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT/"tools"),str(ROOT/"ci")]
from cache_schedule import generator, history, payload
from stream_check import verify, verify_changes, version_draw, version_width
from version_watch import read_schedule

simulator,tower,latency = sys.argv[1:]


def reject(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted invalid sparse acknowledgment history")


def simulated(stream,keys,lanes,commands,hot):
    versions = {}
    is_get = read_schedule(lanes,keys)
    reads = updated = total = 0
    for lane in range(lanes):
        rng,cohort = generator(42+lane),generator(1042+lane)
        for slot in range(lane,commands,lanes):
            popular = hot and cohort(32)%100 < 90
            base,count = (0,hot) if popular else (hot,keys-hot)
            k = base+version_draw(rng,keys)%(count//lanes)*lanes+lane
            read = rng(32)%100 < 85
            assert read==is_get(slot)
            if read:
                reads += 1
                updated += k in versions
                total += versions.get(k,0)
            else:
                versions[k] = slot+1
    assert list(map(int,stream.readline().split()))==[reads,updated,total,len(versions)]
    digest = verify_changes(stream,versions,keys).hexdigest()
    if keys==100_000_000_000:
        assert max(versions)>99_900_000_000
    print(keys,lanes,commands,reads,updated,len(versions),digest)


with tempfile.TemporaryFile(mode="w+") as output:
    subprocess.run([simulator],check=True,stdout=output,timeout=20)
    output.seek(0)
    simulated(output,2**32-1,5,2039,0)
    simulated(output,2**32,16,2021,128)
    simulated(output,100_000_000_000,16,960000,0)
    simulated(output,100_000_000_000,64,960000,4096)
    assert not output.read()

assert verify_changes(StringIO(""),{},1).digest()!=verify_changes(StringIO(""),{},2).digest()
for line in ("CHANGES 0 0 3 1 2","CHANGES 0 0 3 1 2 2 7\n","CHANGES 0 1 2 0 3\n",
             "CHANGES 0 0 3 0 2\n","CHANGES 0 0 3 1 5\n","CHANGES 1 0 3 1 2\n"):
    reject(verify_changes,StringIO(line),{0:3,1:2},2)

prefix = [latency,"--versioned-mix","--sparse-acks","--preload-msetnx","1",
          "--windows-stream","--poll-workers","2","--auth"]
password = "sparse-test"
env = dict(os.environ,TOWER_PASSWORD=password)
for rate,seconds,keys in ((16000,263,100_000_000_000),(4194305,1,1024),(320,1,100_000_000_016)):
    bad = [*prefix,"1","16",str(rate),str(seconds),str(keys),"8192"]
    assert subprocess.run(bad,env=env,timeout=5,capture_output=True).returncode==2


def restart(root,hot):
    path,output = str(root/"db"),root/"client"
    keys,clients,rate,seconds = 1024,16,1513,2
    config = dict(reactor=True,password=password,executable=tower,ring=True,word=True)
    with serve(path,**config) as (port,proc):
        args = [*prefix,str(port),str(clients),str(rate),str(seconds),str(keys),"8192"]
        if hot:
            args.extend([str(hot),"90"])
        original = subprocess.check_output(args,text=True,env=env,timeout=12)
        assert password not in original and "\nACKS " not in original
        proc.kill()
        assert proc.wait(10)<0
    output.write_text(original)
    versions,_,writes,_,reads = history(keys,clients,rate*seconds,hot,90 if hot else 0)
    expected = sha256(b"towerdb-sparse-acks-v1\0"+keys.to_bytes(8,"little"))
    for k in sorted(writes):
        expected.update(k.to_bytes(8,"little")+versions[k].to_bytes(8,"little"))
    summary = verify(output,deadlines=True,wait_bounds=True,timing=True)
    assert summary["sparse_acks"]==1 and summary["digest"]==expected.hexdigest()
    assert summary["history"]==dict(changed_keys=len(writes),updated_gets=reads)
    assert sum(writes.values())>len(writes)>128 and 0<reads<rate*seconds
    for before,after in (("CHANGES 0 ","CHANGES 0 0 5 "),("CHANGES 128 ","CHANGES 127 "),
                         ("sparse_acks=1","sparse_acks=2"),("sparse_acks=1",""),
                         ("HISTORY updated_gets=","HISTORY updated_gets=9999")):
        assert before in original
        output.write_text(original.replace(before,after,1))
        reject(verify,output)
    output.write_text(original.split("CHANGES 128 ")[0])
    reject(verify,output)
    output.write_text(original)
    with serve(path,**config) as (port,_), closing(Reopened(port)) as client:
        assert client("AUTH",password)==b"+OK"
        result = verify(output,client,population_wait_ms=0)
        assert result["checked"]==result["persistent"]==keys and not result["expired"]
        for k in (next(iter(writes)),versions.index(0)):
            key = k.to_bytes(8,"little")+bytes(range(248))
            width = version_width(k)
            assert client("SET",key,payload(k,versions[k]+1)[:width])==b"+OK"
            reject(verify,output,client)
            assert client("SET",key,payload(k,versions[k])[:width])==b"+OK"
        assert verify(output,client,population_wait_ms=0)["checked"]==keys
    print("restart",keys,hot,len(writes),reads)


for popular in (0,128):
    with tempfile.TemporaryDirectory() as folder:
        restart(Path(folder),popular)
