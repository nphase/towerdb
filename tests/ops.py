# SPDX-License-Identifier: BUSL-1.1
from network import Client, serve
from pathlib import Path
import tempfile
import sys
import subprocess


def run(op,*args,ok=True):
    p=subprocess.run([sys.argv[2],op,*args],capture_output=True)
    assert (p.returncode==0)==ok,(p.stdout,p.stderr)


with tempfile.TemporaryDirectory() as d:
    for flags in (["--reactor", "--pack-reclaim"], ["--ring"], ["--ring", "--reactor", "--durability", "periodic"],
                  ["--reactor", "--pack-appends"],
                  ["--reactor", "--pack-reclaim-records"],
                  ["--ring", "--reactor", "--reserve-checkpoint"],
                  ["--reactor", "--cache-mib", "1", "--ring-cache"],
                  ["--reactor", "--ring", "--ring-cache"],
                  ["--reactor", "--ring", "--ring-cache", "--cache-mib", "0"],
                  ["--ring", "--reactor", "--async-checkpoint"],
                  ["--reactor", "--async-reclaim"],
                  ["--reactor", "--coalesce-sets"],
                  ["--ring", "--reactor", "--coalesce-reclaim"],
                  ["--ring", "--reactor", "--join-reclaim-set"],
                  ["--ring", "--reactor", "--pack-reclaim-set"],
                  ["--reactor", "--trace-reclaim-cpu", "--trace-requests"],
                  ["--ring", "--reactor", "--async-reclaim"],
                  ["--ring", "--reactor", "--checkpoint-step-pct", "10"],
                  ["--ring-start-pct", "94", "--reactor"],
                  ["--ring", "--reactor", "--ring-start-pct", "74"],
                  ["--ring", "--reactor", "--ring-start-pct", "96"]):
        invalid = subprocess.run([sys.argv[1], "--file", d + "/invalid", *flags],
                                 capture_output=True, timeout=5)
        assert invalid.returncode != 0 and not (Path(d) / "invalid.1.0").exists()
    for bound in ("0", "2", "9"):
        invalid = subprocess.run([sys.argv[1], "--file", d + "/invalid", "--group-sets", bound],
                                 capture_output=True, timeout=5)
        assert invalid.returncode != 0 and not (Path(d) / "invalid.1.0").exists()
    for mode in ("buffered", "periodic"):
        invalid = subprocess.run([sys.argv[1], "--file", d + "/invalid",
                                  "--durability", mode, "--overlap-reads"],
                                 capture_output=True, timeout=5)
        assert invalid.returncode != 0 and b"--overlap-reads requires" in invalid.stderr
        assert not (Path(d) / "invalid.1.0").exists()
    for enabled in (True, False):
        with serve(d+"/ring", reactor=True, ring=True, ring_cache=enabled,
                   cache_mib=int(enabled)) as (port, _):
            client = Client(port)
            if enabled:
                assert client("SET", "x", b"a"*8192) == b"+OK"
            assert client("GET", "x") == b"a"*8192
            assert b"ring_cache:%d\r\n" % enabled in client("INFO")
            client.close()
    ring = Path(d)/"ring.1.0"
    original = ring.read_bytes()
    copied = Path(d)/"repacked.1.0"
    run("--compact-index", "verify", ring, "1024")
    run("--compact-index", "copy", ring, "1024", copied)
    run("--dense-index", "verify", ring, "1024")
    run("--word-index", "verify", ring, "1024")
    run("--word-index", "copy", ring, "1024", Path(d)/"word.1.0")
    run("--dense-index", "copy", ring, "1024", Path(d)/"dense.1.0")
    run("--compact-index", "verify", Path(d)/"dense.1.0", "1024")
    run("verify", copied, "1024")
    assert ring.read_bytes() == original
    with serve(d+"/repacked", reactor=True, ring=True) as (port, _):
        client = Client(port)
        assert client("GET", "x") == b"a"*8192
        client.close()
    src=Path(d)/"db.1.0"
    dst=Path(d)/"copy.1.0"
    with serve(d+"/db") as (port,_):
        client=Client(port)
        assert client("MSET","a","1","b",b"\x00\x01")==b"+OK"
        assert client("EXPIRE","b",120)==b":1"
        assert client("DEL","a")==b":1"
        client.close()
        run("verify",src,"1024",ok=False)
    initial=src.read_bytes()
    run("--compact-index", "verify", src, "1024", ok=False)
    run("--compact-index", "copy", src, "1024", dst, ok=False)
    run("--dense-index", "verify", src, "1024", ok=False)
    run("--word-index", "verify", src, "1024", ok=False)
    run("--dense-index", "copy", src, "1024", dst, ok=False)
    assert not dst.exists()
    run("verify",src,"1024")
    run("copy",src,"1024",dst)
    run("copy",src,"1024",dst,ok=False)
    assert src.read_bytes()==initial
    with serve(d+"/copy") as (port,_):
        client=Client(port)
        assert client("GET","a") is None
        assert client("GET","b")==b"\x00\x01"
        assert int(client("PTTL","b")[1:])>0
        client.close()
    with dst.open("r+b") as f:
        f.seek(8192+16)
        f.write(b"!")
    run("verify",dst,"1024",ok=False)
    # Existing zeroed commit pages indicate damage, never a request to initialize.
    with dst.open("r+b") as f:
        f.write(bytes(8192))
    def startup_fails(prefix,shards):
        p=subprocess.run([sys.argv[1],"--file",prefix,"--pages","4096","--keys","1024",
                          "--port","16514","--shards",str(shards)],capture_output=True,timeout=5)
        assert p.returncode!=0
        return p.stderr
    assert b"no valid commit page" in startup_fails(d+"/copy",1)
    (Path(d)/"partial.2.0").touch()
    assert b"incomplete shard set" in startup_fails(d+"/partial",2)
    assert not (Path(d)/"partial.2.1").exists()
