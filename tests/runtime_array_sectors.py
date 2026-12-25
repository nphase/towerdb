# SPDX-License-Identifier: BUSL-1.1
"""Verify packed array reads on a 512-byte target after each forced restart."""
import json
import os
from pathlib import Path
import secrets
import signal
import sys

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"ci"))
from runtime_trial import serve
from shared_get_trial import media


env = dict(os.environ,TOWER_PASSWORD=secrets.token_hex(24))
flags = ["--cache-mib","0","--ring","--work-budgets","--async-mget"]
values = {b"x":b"x"*555,b"y":b"y"*150,b"z":b"z"*160,
          b"first":b"a"*3800,b"last":bytes(range(256))*32}
marker = b"old"
with serve("native",env,True,flags) as (_,client):
    assert client.mset({k:values[k] for k in (b"x",b"y",b"z")})
    assert client.mset({k:values[k] for k in (b"first",b"last")})
    assert client.set(b"marker",marker)
    assert client.set(b"live",b"ttl",px=600000)

for step,trim in enumerate((False,True,True,False)):
    for engine in ("seastar","native"):
        options = flags+(["--sector-gets"] if trim else [])
        with serve(engine,env,False,options,killed=True) as (proc,client):
            before = client.info()
            assert before["sector_gets"]==trim and before["async_mget"] and before["keys"]==7
            assert not before["mgets"] and not before["mget_read_bytes"]
            if trim:
                assert before["get_sector_bytes"]==512
            assert client.get(b"marker")==marker
            start = media()
            for paired in (False,True):
                order = [b"y",b"x"] if paired else [b"x",b"y"]
                keys = [*order,b"z",b"last",b"last",b"y",b"missing"]
                if paired:
                    expected = [part for k in keys for part in (values.get(k),-1 if k in values else -2)]
                    assert client.execute_command("TOWER.MGETPTTL",*keys)==expected
                else:
                    assert client.mget(keys)==[values.get(k) for k in keys]
            end = media()
            info = client.info()
            assert info["mgets"]==2 and info["mget_paired"]==1 and info["mget_shared"]==8
            assert info["mget_reads"]==end["num_read_ops"]-start["num_read_ops"]==4
            assert info["mget_read_bytes"]==end["bytes_read"]-start["bytes_read"]==(20480 if trim else 32768)
            assert info["mget_trimmed_reads"]==4*trim and info["mget_bytes_saved"]==12288*trim
            assert end["bytes_written"]==start["bytes_written"]
            v,ttl,again,remaining = client.execute_command("TOWER.MGETPTTL",b"live",b"live")
            assert 0<ttl==remaining<=600000 and v==again==b"ttl"
            marker = f"{step}-{engine}".encode()
            assert client.set(b"marker",marker)
            proc.kill()
            assert proc.wait(12)==-signal.SIGKILL
            print("ARRAY_SECTORS",json.dumps(dict(runtime=engine,trim=trim,ttl=ttl,
                  **{k:info[k] for k in ("mgets","mget_paired","mget_reads","mget_shared","mget_read_bytes",
                                         "mget_trimmed_reads","mget_bytes_saved")})),flush=True)
with serve("seastar",env,False,flags) as (_,client):
    assert client.get(b"marker")==marker and client.mget(list(values))==list(values.values())
print("Verified all eight durable markers and the final cross-runtime reopen",flush=True)
