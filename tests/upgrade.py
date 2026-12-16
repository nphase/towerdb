# SPDX-License-Identifier: BUSL-1.1
"""Check forward and backward compatibility using two independent binaries."""
from network import Client,serve
import sys
import tempfile
import time

old,new=sys.argv[1:3]
with tempfile.TemporaryDirectory() as d:
    path=d+"/upgrade"
    value=bytes(range(256))*32
    sys.argv[1]=old
    with serve(path) as (port,_):
        c=Client(port)
        assert c("SET","full",value)==b"+OK"
        assert c("SET","ttl","v","EX",300)==b"+OK"
        assert c("SET","removed","ignore")==b"+OK"
        assert c("DEL","removed")==b":1"
        c.close()
    sys.argv[1]=new
    with serve(path) as (port,_):
        c=Client(port)
        assert c("MGET","full","ttl","removed")==[value,b"v",None]
        assert c("TOWER.CHECKPOINT")==b"+QUEUED"
        assert c("SET","updated",b"\x00\n")==b"+OK"
        for _ in range(500):
            if b"checkpoints:1\r\n" in c("INFO"):
                break
            time.sleep(.01)
        else:
            raise RuntimeError("no checkpoint")
        c.close()
    sys.argv[1]=old
    with serve(path) as (port,_):
        c=Client(port)
        assert c("MGET","full","updated","removed")==[value,b"\x00\n",None]
        assert int(c("TTL","ttl")[1:])>0
        c.close()
print("format 1 upgrade, checkpoint and rollback passed")
