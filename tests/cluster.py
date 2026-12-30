# SPDX-License-Identifier: BUSL-1.1
import os
import random
import signal
import socket
import subprocess
import sys
import tempfile
import time
from network import Client
from reactor_group import shard


def command(i, *args, timeout=5):
    c = Client(base+10+i)
    try:
        c.socket.settimeout(timeout)
        return c(*args)
    finally:
        c.close()


def start(i):
    nodes[i] = subprocess.Popen([sys.argv[1],str(i),str(base),f"{root}/{i}"])


def kill(i):
    p = nodes.pop(i)
    p.kill()
    p.wait()


def leader(candidates):
    end = time.monotonic()+15
    while time.monotonic()<end:
        elected=[]
        for i in candidates:
            assert nodes[i].poll() is None, (i,nodes[i].returncode)
            try:
                if command(i,"ROLE",timeout=.4)==b"+leader":
                    elected.append(i)
            except OSError:
                pass
        if len(elected)==1:
            return elected[0]
        time.sleep(.1)
    raise RuntimeError("no leader")


def cluster_port():
    # A stopped voter leaves two ports unbound while the surviving nodes
    # exchange traffic and the test opens 145 short-lived client connections.
    # Avoid allocating those listener ports as outgoing ephemeral ports.
    with open("/proc/sys/net/ipv4/ip_local_port_range") as f:
        low, high = map(int, f.read().split())
    bases = [b for b in range(1024, 65521, 16) if b + 13 < low or b + 1 > high]
    random.shuffle(bases)
    for base in bases:
        held=[]
        try:
            for delta in [1,2,3,11,12,13]:
                sock=socket.socket()
                held.append(sock)
                sock.bind(("127.0.0.1",base+delta))
            return base
        except OSError:
            pass
        finally:
            for sock in held:
                sock.close()
    raise RuntimeError("no loopback port set available")


base = cluster_port()
nodes = {}
with tempfile.TemporaryDirectory() as root:
    try:
        for i in range(1,4):
            start(i)
        old = leader(nodes)
        followers = [i for i in nodes if i!=old]
        other = next(bytes([i]) for i in range(256) if shard(bytes([i])) != shard(b"k"))
        assert command(old,"MSETNX","k","v",other,"x").startswith(b"-CROSSSLOT")
        assert command(old,"MSETNX","k","v")==b":1"
        assert command(old,"MSETNX","k","conflict")==b":0"
        assert command(old,"GET",other) is None
        assert command(followers[0],"GET","k").startswith(b"-TRYAGAIN")
        before = command(old,"TOWER.OWNER","k")
        target = 1-int(before[1:])
        assert command(old,"TOWER.MOVE","k",target)==b":1"
        assert command(old,"GET","k")==b"v"
        print("quorum commit and partition migration passed",flush=True)
        os.kill(nodes[old].pid,signal.SIGSTOP)
        current=leader(followers)
        assert command(current,"GET","k")==b"v"
        assert command(current,"SET","k","new")==b"+OK"
        os.kill(nodes[old].pid,signal.SIGCONT)
        time.sleep(2)
        current=leader(nodes)
        assert command(current,"GET","k")==b"new"
        print("leader replacement passed",flush=True)
        lagging = next(i for i in nodes if i!=current)
        kill(lagging)
        mismatch=subprocess.run([sys.argv[1],str(lagging),str(base+1),f"{root}/{lagging}"],
                                timeout=5,capture_output=True)
        assert mismatch.returncode!=0 and b"identity" in mismatch.stderr
        for i in range(145):
            assert command(current,"INCR","counter")==b":%d"%(i+1)
        start(lagging)
        time.sleep(3)
        kill(current)
        promoted=leader(nodes)
        assert command(promoted,"GET","counter")==b"145"
        assert command(promoted,"TOWER.OWNER","k")==b":%d"%target
        print("snapshot catch-up and second failover passed",flush=True)
        other=next(i for i in nodes if i!=promoted)
        kill(other)
        try:
            result=command(promoted,"SET","isolated","forbidden",timeout=3)
            assert result.startswith(b"-TRYAGAIN"),result
        except socket.timeout:
            pass
        print("minority refused to acknowledge write",flush=True)
        kill(promoted)
        for i in range(1,4):
            start(i)
        final=leader(nodes)
        assert command(final,"GET","k")==b"new"
        assert command(final,"GET","counter")==b"145"
        slot = command(final,"TOWER.SLOT","k")
        assert slot.startswith(b":") and 0 <= int(slot[1:]) < 65536
        assert command(final,"SET","ephemeral","gone","PX","50")==b"+OK"
        time.sleep(.15)
        swept = command(final,"TOWER.SWEEP","128")
        assert swept.startswith(b":") and int(swept[1:]) >= 0
        assert command(final,"GET","ephemeral") is None
        print("full restart, slot inspection, and replicated expiry sweep passed",flush=True)
    finally:
        for i in list(nodes):
            kill(i)
