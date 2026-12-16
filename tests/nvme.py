"""Run after disk_bench seeded this disposable SPDK target with 10k keys."""
from network import Client, encode, free_port, reply
import os
import signal
import socket
import time
import subprocess
import sys


def server(*options):
    port=free_port()
    p=subprocess.Popen([sys.argv[1],"--nvme-tcp",sys.argv[2],"--keys","12000",
                        "--port",str(port),*options],stdout=subprocess.PIPE)
    assert b"ready" in p.stdout.readline()
    return p,Client(port)


# Cross the 32-page gather limit in the middle of a three-page record.
wide = {f"value-{i}": bytes([i]) * 8192 for i in range(17)}
order = [*reversed(wide), "value-0", "value-12", "missing"]


def page_count(client):
    return int(client("INFO").split(b"pages_read:")[1].splitlines()[0])


def verify_gather(client):
    before = page_count(client)
    assert client("MGET", *order) == [wide.get(k) for k in order]
    assert page_count(client) - before == 3 * len(wide)


def verify_profile(client, cached):
    assert b"get_samples:0\r\n" in client("INFO")
    before = page_count(client)
    assert client("GET", "value-0") == wide["value-0"]
    info = client("INFO")
    assert b"get_samples:1\r\n" in info
    transfer = int(info.split(b"get_storage_sum_ns:")[1].splitlines()[0])
    assert (transfer == 0) == cached
    assert page_count(client) - before == (0 if cached else 3)
    print("SPDK GET timing passed, cached =", cached)


keys=list(range(100))
p,c=server()
try:
    assert c("DBSIZE")==b":10000"
    assert c("MGET",*keys)==[b"x"*256]*100
    assert c("MSET","a",b"\x00","b","middle","c","last")==b"+OK"
    assert c("SET","wide",b"#"*8192)==b"+OK"
    for key, value in wide.items():
        assert c("SET", key, value) == b"+OK"
    verify_gather(c)
    assert c("GETDEL","b")==b"middle"
    assert c("MGET","wide","a","b","c")==[b"#"*8192,b"\x00",None,b"last"]
finally:
    c.close()
    p.kill()
    p.wait()
p,c=server("--profile-get", "--poll-us", "500")
try:
    assert c("MGET","wide","a","b","c")==[b"#"*8192,b"\x00",None,b"last"]
    verify_gather(c)
    verify_profile(c, False)
    print("SPDK network restart and multi-page recovery passed")
finally:
    c.close()
    p.terminate()
    assert p.wait(15)==0

p,c=server("--cache-mib", "1", "--profile-get")
try:
    verify_gather(c)
    before = page_count(c)
    assert c("MGET", *order) == [wide.get(k) for k in order]
    assert page_count(c) == before
    assert b"cache_page_hits:51\r\n" in c("INFO")
    verify_profile(c, True)
    print("SPDK warm gather passed")
finally:
    c.close()
    p.terminate()
    assert p.wait(15)==0

# Send requests on many connections before reading replies. A slow or lost
# peer must not make its DMA slot or reply available to the next connection.

p,c=server("--reactor", "--profile-get", "--read-depth", "8")
peers=[]
try:
    port = c.socket.getpeername()[1]
    peers = [Client(port) for _ in range(24)]
    for peer in peers:
        assert peer("PING") == b"+PONG"
    # Queue work together so that even a fast RAM target exercises depth > 1.
    os.kill(p.pid, signal.SIGSTOP)
    try:
        for index, peer in enumerate(peers):
            key = f"value-{index % len(wide)}"
            peer.socket.sendall((encode("GET", key) + encode("GET", "missing")) * 4)
    finally:
        os.kill(p.pid, signal.SIGCONT)
    for index, peer in enumerate(peers):
        for _ in range(4):
            assert reply(peer.stream) == wide[f"value-{index % len(wide)}"]
            assert reply(peer.stream) is None
    info = dict(line.split(b":", 1) for line in c("INFO").splitlines() if b":" in line)
    assert info[b"reactor"] == b"1" and info[b"read_depth"] == b"8"
    assert 1 < int(info[b"async_read_peak"]) <= 8
    assert int(info[b"async_gets"]) == 96 and int(info[b"get_samples"]) == 192
    assert int(info[b"get_storage_sum_ns"]) > 0
    for peer in peers:
        peer.socket.sendall(encode("GET", "value-0") * 3)
        peer.close()
    peers.clear()
    c.socket.sendall(encode("GET","wide") + encode("SET","wide",b"new") +
                     encode("GET","wide") + encode("GETDEL","wide") + encode("GET","wide"))
    assert [reply(c.stream) for _ in range(5)] == [b"#"*8192,b"+OK",b"new",b"new",None]
    assert c("SET","temp","expires","PX",10) == b"+OK"
    time.sleep(.025)
    assert c("GET","temp") is None
    c.socket.sendall(encode("GET","value-1"))
    c.socket.shutdown(socket.SHUT_WR)
    assert reply(c.stream) == wide["value-1"]
    print("SPDK concurrent reactor GETs passed, peak", int(info[b"async_read_peak"]))
finally:
    for peer in peers:
        peer.close()
    c.close()
    p.terminate()
    assert p.wait(15)==0

# Cold, pipelined reads must populate the same page cache used by MGET.
p, c = server("--reactor", "--profile-get", "--read-depth", "8", "--cache-mib", "1")
peers = []
try:
    port = c.socket.getpeername()[1]
    peers = [Client(port) for _ in wide]
    before = page_count(c)
    for peer, key in zip(peers, wide):
        peer.socket.sendall(encode("GET", key) * 2)
    for peer, value in zip(peers, wide.values()):
        assert reply(peer.stream) == reply(peer.stream) == value
    assert page_count(c) == before + 51
    info = c("INFO")
    assert b"async_gets:17\r\n" in info and b"cache_page_hits:51\r\n" in info
    assert b"cache_page_misses:51\r\n" in info
    assert c("MGET", *order) == [wide.get(k) for k in order]
    assert page_count(c) == before + 51
    timing = info.split(b"get_storage_sum_ns:")[1].splitlines()[0]
    assert c("GET", "value-0") == wide["value-0"]
    assert c("INFO").split(b"get_storage_sum_ns:")[1].splitlines()[0] == timing
    print("SPDK concurrent cold fills and warm GET/MGET passed")
finally:
    for peer in peers:
        peer.close()
    c.close()
    p.terminate()
    assert p.wait(15) == 0

# Acknowledged, versioned updates must be present after an abrupt teardown.
# The RAM target remains live across the server process crash.
for cache in (0, 1):
    p, c = server("--reactor", "--read-depth", "8", "--cache-mib", str(cache))
    peers = []
    try:
        port = c.socket.getpeername()[1]
        peers = [Client(port) for _ in range(12)]
        for peer in peers:
            assert peer("PING") == b"+PONG"
        # Race one hot 8 KiB key with all of its readers. A GET submitted
        # before the write may see either complete version. Any GET issued
        # after the acknowledgment must see exactly the new version.
        previous = bytes([cache * 20]) * 8192
        assert c("SET", "hot", previous) == b"+OK"
        for version in range(1 + cache * 20, 21 + cache * 20):
            current = bytes([version]) * 8192
            for peer in peers:
                peer.socket.sendall(encode("GET", "hot"))
            assert c("MSET", "v", version, "mirror", version, "hot", current) == b"+OK"
            for peer in peers:
                assert reply(peer.stream) in (previous, current)
                peer.socket.sendall(encode("GET", "hot"))
            for peer in peers:
                assert reply(peer.stream) == current
            previous = current
        info = c("INFO")
        assert (b"async_gets:0\r\n" in info) == bool(cache)
        for peer in peers:
            peer.socket.sendall(encode("GET", "value-0") * 256)
        assert reply(peers[0].stream) == wide["value-0"]
        p.kill()
        assert p.wait(15) == -signal.SIGKILL
    finally:
        for peer in peers:
            peer.close()
        c.close()
        if p.poll() is None:
            p.kill()
            p.wait(15)

    p, c = server()
    try:
        expected = str(version).encode()
        assert c("MGET", "v", "mirror", "wide", "hot") == [expected, expected, None, previous]
        verify_gather(c)
        print("SPDK reactor crash and worker recovery passed, cache MiB", cache)
    finally:
        c.close()
        p.terminate()
        assert p.wait(15) == 0


# The SPDK test target disconnects an unserviced controller after ten
# seconds. Force a physical read after a longer period without commands.
for mode in ([], ["--reactor", "--read-depth", "8"]):
    p, c = server("--cache-mib", "1", *mode)
    try:
        time.sleep(12)
        before = page_count(c)
        assert c("GET", "value-0") == wide["value-0"]
        assert page_count(c) == before + 3
        print("SPDK idle keep-alive passed", mode or "worker")
    finally:
        c.close()
        p.terminate()
        assert p.wait(15) == 0
