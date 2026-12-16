# SPDX-License-Identifier: BUSL-1.1
"""Create three private containers, cut replication traffic and test both sides."""
import json
import secrets
import subprocess
import time
from pathlib import Path

prefix = "tower-isolate-"+secrets.token_hex(4)
members = [prefix+"-"+str(i) for i in range(1,4)]
root = Path(__file__).resolve().parents[1]
created = []
net = prefix + "-net"


def docker(*args, timeout=60):
    return subprocess.check_output(["docker",*args],timeout=timeout,text=True).strip()


def ip(name):
    config=json.loads(docker("inspect",name))[0]
    return config["NetworkSettings"]["Networks"][net]["IPAddress"]


def call(member, *args):
    port=19011+members.index(member)
    return docker("exec",member,"timeout","5","redis-cli","-p",str(port),"--raw",*args,timeout=10)


def elect(group):
    for _ in range(40):
        elected = [m for m in group if call(m,"ROLE")=="leader"]
        if len(elected)==1:
            return elected[0]
        time.sleep(.15)
    raise RuntimeError("no leader")


docker("network","create","--internal","--subnet","172.30.237.0/24",net)
try:
    for m in members:
        docker("run","-d","--name",m,"--network",net,"-v",f"{root}:/src:ro",
               "towerdb-linux","sleep","300")
        created.append(m)
    addresses = [ip(m) for m in members]
    docker("exec",members[0],"bash","-ec",
           "cmake -S /src -B . -G Ninja -DTOWER_RAFT=ON -DCMAKE_BUILD_TYPE=Release && cmake --build . -j4 --target tower_cluster")
    # Transfer only the test executable, with no Docker socket in any node.
    for m in members[1:]:
        data=subprocess.check_output(["docker","exec",members[0],"cat","/tmp/build/tower_cluster"])
        subprocess.run(["docker","exec","-i",m,"sh","-ec",
                        "cat > /tmp/build/tower_cluster && chmod +x /tmp/build/tower_cluster"],
                       input=data,check=True)
    for i,m in enumerate(members):
        docker("exec","-d",m,"/tmp/build/tower_cluster",str(i+1),"19000","/tmp/log",*addresses)
    time.sleep(2)
    old=elect(members)
    assert call(old,"SET","k","baseline")=="OK"
    docker("network","disconnect",net,old)
    majority=[m for m in members if m!=old]
    # The disconnected former leader is alive. Its clients use loopback.
    try:
        minority=call(old,"SET","k","minority")
        assert minority.startswith("TRYAGAIN"),minority
    except subprocess.CalledProcessError as e:
        if e.returncode!=124:
            raise
    current=elect(majority)
    assert call(current,"GET","k")=="baseline"
    assert call(current,"SET","k","majority")=="OK"
    assert call(old,"GET","k").startswith("TRYAGAIN")
    print("live minority refused writes and reads, majority made progress")
    docker("network","connect","--ip",addresses[members.index(old)],net,old)
    time.sleep(3)
    current=elect(members)
    assert call(current,"GET","k")=="majority"
    # Force the old node into the surviving majority.
    remove=next(m for m in majority if m==current) if current!=old else majority[0]
    docker("network","disconnect",net,remove)
    current=elect([m for m in members if m!=remove])
    assert call(current,"GET","k")=="majority"
    print("healed partition and surviving quorum preserved the majority write")
finally:
    for m in created:
        subprocess.run(["docker","rm","-f",m],check=False)
    docker("network","rm",net)
