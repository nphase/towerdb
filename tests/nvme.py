"""Run after disk_bench seeded this disposable SPDK target with 10k keys."""
from network import Client, free_port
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
