# SPDX-License-Identifier: BUSL-1.1
"""Remove one disposable NVMe/TCP subsystem with an owner mid-commit."""
from contextlib import closing
import json
from pathlib import Path
import signal
import subprocess
import sys
import time

from network import encode
from spdk_group import TRANSPORT, command, connect, env, info, pending, serve, shard, wait_port

folder = Path(sys.argv[1])
config = folder / "set"
second = TRANSPORT + ".delayed"
nqn = second.split("subnqn:")[1]
config.write_text(f"tcp 0123456789abcdef0123456789abcdef 4 2\nTOWER0001\t{TRANSPORT}\n"
                  f"TOWER0002\t{second}\n")
opts = ["--ring", "--async-reclaim"]
controller_id = "17230c2e-8e5e-405a-9c2a-0cf04683a471"


def rpc(*args):
    return subprocess.check_output(["rpc.py", *args], timeout=20)


def attach(uuid):
    rpc("nvmf_create_subsystem", nqn, "-a", "-s", "TOWER0002")
    rpc("nvmf_subsystem_add_ns", nqn, "delayed", "--uuid", uuid)
    rpc("nvmf_subsystem_add_listener", nqn, "-t", "tcp", "-a", "127.0.0.1", "-s", "4420")


def writes():
    return sum(r["bytes_written"] + r["bytes_unmapped"]
               for r in json.loads(rpc("bdev_get_iostat"))["bdevs"])


attach(controller_id)
keys = [next(bytes([i]) * 256 for i in range(256) if shard(bytes([i]) * 256, 4) == owner)
        for owner in range(4)]
values = [bytes([j]) * 8192 for j in range(4)]
new = b"Z" * 8192
# The second controller has 300 ms delay on writes. Give the disconnect
# command a full data + descriptor interval to catch the unacknowledged SET.
cmd = command(4, *opts, nvme_set=config)
with (folder / "server").open("xb") as log:
    p = subprocess.Popen([*cmd, "--initialize"], env=env, stdout=log, stderr=log)
    try:
        wait_port("127.0.0.1", 6380, 30, p)
        with closing(connect()) as writer, closing(connect()) as observer:
            for k, v in zip(keys, values):
                assert writer("SET", k, v) == b"+OK"
            # Force an actual forwarded write regardless of which reactor
            # accepted this connection. Both owners 2 and 3 use drive two.
            owner = 2 if info(writer)[b"reactor_owner"] == 3 else 3
            writer.socket.sendall(encode("SET", keys[owner], new))
            pending(observer, owner)
            rpc("nvmf_delete_subsystem", nqn)
            assert p.wait(20) == 2, p.returncode
            try:
                response = writer.stream.readline(6)
            except ConnectionResetError:
                response = b""
            assert b"+OK\r\n".startswith(response), response
            ack = response == b"+OK\r\n"
    finally:
        if p.poll() is None:
            p.kill()
            p.wait()
reason = (folder / "server").read_text()
assert "fenced:" in reason and ("NVMe" in reason or "SPDK" in reason), reason
before = writes()
attach("95677795-c863-49de-a1f9-15e6071fba50")
attempt = subprocess.run(cmd, env=env, capture_output=True, timeout=20)
assert attempt.returncode and b"identity mismatch" in attempt.stderr, attempt.stderr
assert writes() == before
rpc("nvmf_delete_subsystem", nqn)
attach(controller_id)

with serve(4, *opts, nvme_set=config) as (p, client):
    time.sleep(13)  # idle past the target's default keep-alive threshold
    got = [client.get(k) for k in keys]
    for i, original in enumerate(values):
        if i == owner:
            assert got[i] in ([new] if ack else [new, original])
        else:
            assert got[i] == original
    for k in keys:
        assert client.set(k, new)
    p.kill()
    assert p.wait(10) == -signal.SIGKILL

with serve(4, *opts, nvme_set=config) as (_, client):
    assert [client.get(k) for k in keys] == [new] * 4
result = dict(owners=4, acknowledged=4, pending_owner=owner, in_flight_ack=ack,
              recovered_new=got[owner] == new,
              idle_seconds=13, subsequent_acks=4, checked_after_restart=4)
print("disconnect verified", result)
(folder / "result").write_text(json.dumps(result) + "\n")
