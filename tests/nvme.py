"""Run after disk_bench seeded this disposable SPDK target with 10k keys."""
from network import Client, free_port
import subprocess
import sys


def server():
    port=free_port()
    p=subprocess.Popen([sys.argv[1],"--nvme-tcp",sys.argv[2],"--keys","12000",
                        "--port",str(port)],stdout=subprocess.PIPE)
    assert b"ready" in p.stdout.readline()
    return p,Client(port)


keys=list(range(100))
p,c=server()
try:
    assert c("DBSIZE")==b":10000"
    assert c("MGET",*keys)==[b"x"*256]*100
    assert c("MSET","a",b"\x00","b","middle","c","last")==b"+OK"
    assert c("SET","wide",b"#"*8192)==b"+OK"
    assert c("GETDEL","b")==b"middle"
    assert c("MGET","wide","a","b","c")==[b"#"*8192,b"\x00",None,b"last"]
finally:
    c.close()
    p.kill()
    p.wait()
p,c=server()
try:
    assert c("MGET","wide","a","b","c")==[b"#"*8192,b"\x00",None,b"last"]
    print("SPDK network restart and multi-page recovery passed")
finally:
    c.close()
    p.terminate()
    assert p.wait(15)==0
