# SPDX-License-Identifier: BUSL-1.1
"""Use only with disposable SPDK fixtures. PCIe requires the separate scratch binary."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import secrets
import select
import signal
import socket
import subprocess
import sys
import tempfile
import time

import redis
from redis.backoff import NoBackoff
from redis.retry import Retry
from network import Client, encode, reply
from reactor_group import shard, info
from redis_compat import compare

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))
from runtime_trial import TRANSPORT, ticks, wait_port

env = dict(os.environ, TOWER_PASSWORD=secrets.token_hex(24))
cpus = (2, 4, 6, 8)
value = bytes(range(256)) * 32


def four_controllers(folder):
    target = folder / "set"
    rows = ["tcp 0123456789abcdef0123456789abcdef 4 4\n", f"TOWER0001\t{TRANSPORT}\n"]
    for i in range(2, 5):
        rows.append(f"TOWER000{i}\t{TRANSPORT}.{i}\n")
    target.write_text("".join(rows))
    return target


def controller_bytes():
    stats = json.loads(subprocess.check_output(["rpc.py", "bdev_get_iostat"]))["bdevs"]
    media = {s["name"]: s["bytes_written"] for s in stats}
    return [media[name] for name in ("scratch", "disk2", "disk3", "disk4")]


def command(n, *extra, mode="durable", allowed=cpus, seastar=False, limit=None, transport=TRANSPORT,
            meter=False, nvme_set=None, scratch=None):
    publication = ["--overlap-reads", "--async-writes"] if mode == "durable" else []
    assert not (meter and seastar)
    binary = "./towerd_meter" if meter else "./towerd_seastar" if seastar else "./towerd"
    target = ["--nvme-set", nvme_set] if nvme_set else ["--nvme-tcp", transport]
    if scratch is not None:
        assert n == 4 and not (meter or seastar or nvme_set)
        binary = "./towerd_polls" if scratch.get("read_polls") else "./towerd_scratch"
        if scratch["pci"]:
            target = ["--nvme-pcie", "trtype:PCIe traddr:" + scratch["pci"]]
    return ["taskset", "-c", ",".join(map(str, allowed)), binary, "--reactor",
            *target, "--shards", str(n), "--keys", str(8192 // n if limit is None else limit),
            "--read-depth", "8", "--durability", mode, *publication, *extra]


def refused(n, reason, *extra, allowed=cpus):
    result = subprocess.run(command(n, *extra, allowed=allowed), env=env, capture_output=True, timeout=15)
    assert result.returncode and reason in result.stderr, result.stderr


@contextmanager
def serve(n, *extra, mode="durable", stdout=subprocess.DEVNULL, seastar=False, limit=None, startup=15,
          transport=TRANSPORT, meter=False, mimalloc=False, nvme_set=None, mtls=None, watch_fd=None, request_fd=None,
          allowed=cpus, scratch=None, expiry_watch=False, pulse=None, pulse_classes=None, step_watch=False,
          poll_fd=None, turn_watch=False, arrival_fd=None, cut=None, trigger_trial=False, rx_clock=False,
          write_fd=None, packed_clock=False, send_fd=None, gap_fd=None, gap_cpu_fd=None):
    cmd = command(n, *extra, mode=mode, allowed=allowed, seastar=seastar, limit=limit, transport=transport, meter=meter,
                  nvme_set=nvme_set, scratch=scratch)
    if trigger_trial:
        assert n == 4 and nvme_set and mtls[0] == "127.0.0.1" and cmd[3] == "./towerd"
        cmd[3] = "./towerd_trigger"
    if expiry_watch:
        assert n == 4 and request_fd is not None and not scratch and cmd[3] == "./towerd"
        cmd[3] = "./towerd_expiry"
    if step_watch:
        assert expiry_watch and watch_fd is not None and mtls and transport == TRANSPORT and not nvme_set
        cmd[3] = "./towerd_steps"
    server_env = dict(env, LD_PRELOAD="libmimalloc.so.2") if mimalloc else env
    if gap_fd is not None:
        assert n == 4 and nvme_set and mtls[0] == "127.0.0.1" and cmd[3] == "./towerd"
        assert "--initialize" in extra and not scratch and request_fd is None
        assert (watch_fd is None)==(gap_cpu_fd is None)
        cmd[3] = "./towerd_gaps"
        server_env = dict(server_env,TOWER_GAP_FD=str(gap_fd))
    if gap_cpu_fd is not None:
        assert gap_fd is not None and len({gap_fd,watch_fd,gap_cpu_fd})==3
        server_env = dict(server_env,TOWER_GAP_CPU_FD=str(gap_cpu_fd))
    if write_fd is not None:
        assert n == 4 and nvme_set and mtls[0] == "127.0.0.1" and cmd[3] == "./towerd"
        assert request_fd is not None and write_fd != request_fd and not scratch
        cmd[3] = "./towerd_commits"
        server_env = dict(server_env,TOWER_WRITE_FD=str(write_fd))
    if turn_watch:
        assert step_watch and cmd[3] == "./towerd_steps" and mtls[0] == "127.0.0.1"
        cmd[3] = "./towerd_turns"
    if rx_clock:
        assert arrival_fd is not None and turn_watch and mtls[0] == "127.0.0.1"
    if arrival_fd is not None:
        assert turn_watch and cmd[3] == "./towerd_turns" and mtls[0] == "127.0.0.1"
        cmd[3] = "./towerd_rx" if rx_clock else "./towerd_arrivals"
        server_env = dict(server_env, TOWER_TEST_SOCKET_FD=str(arrival_fd))
    if packed_clock:
        assert poll_fd is not None and nvme_set and write_fd is None and not turn_watch
    if send_fd is not None:
        assert packed_clock and "--initialize" in extra and send_fd != poll_fd
        server_env = dict(server_env, TOWER_PDU_FD=str(send_fd))
    if poll_fd is not None:
        assert mtls[0] == "127.0.0.1" and transport == TRANSPORT
        if nvme_set:
            assert n == 4 and not any((step_watch, expiry_watch, turn_watch, arrival_fd, scratch, pulse))
            assert cmd[3] == "./towerd" and watch_fd is not None and request_fd is not None
        else:
            assert step_watch and cmd[3] == "./towerd_steps"
        cmd[3] = "./towerd_packed" if packed_clock else "./towerd_endpoints"
        server_env = dict(server_env, TOWER_TEST_POLL_FD=str(poll_fd))
    pulse_fd = None
    if pulse is not None:
        assert n == 4 and transport == TRANSPORT and not nvme_set and cmd[3] == "./towerd"
        pulse_fd, plan = pulse
        server_env = dict(server_env, TOWER_PULSE_FD=str(pulse_fd), TOWER_PULSE_PLAN=plan)
        cmd[3] = "./towerd_pulse"
    if pulse_classes is not None:
        assert pulse is not None
        server_env["TOWER_PULSE_CLASSES_FD"] = str(pulse_classes)
    if scratch is not None:
        server_env = dict(server_env, TOWER_SCRATCH_SERIAL=scratch["serial"],
                          TOWER_SCRATCH_SLOT=str(scratch.get("region", scratch["slot"])))
    errors = None
    if cut is not None:
        slot, point, errors = cut
        assert scratch and not scratch["pci"] and transport == TRANSPORT and request_fd is not None
        assert cmd[3] == "./towerd_scratch" and mtls[0] == "127.0.0.1" and "--initialize" in extra
        cmd[3] = "./towerd_cuts"
        server_env = dict(server_env, TOWER_TEST_CUT_SLOT=str(slot), TOWER_TEST_CUT_POINT=str(point))
    host, port, tls = "127.0.0.1", 6380, {}
    if mtls:
        host, certs = mtls
        port = 6502
        cmd.extend(["--mtls-bind", socket.gethostbyname(host), "--port", str(port)])
        server_env = dict(server_env, TOWER_SERVER_PEM=str(certs / "server.pem"),
                          TOWER_CLIENT_CA=str(certs / "client-ca.crt"))
        tls = dict(ssl=True, ssl_check_hostname=True, ssl_ca_certs=str(certs / "server-ca.crt"),
                   ssl_certfile=str(certs / "client.crt"), ssl_keyfile=str(certs / "client.key"))
    if watch_fd is not None:
        cmd.extend(["--owner-watch-fd", str(watch_fd)])
    if request_fd is not None:
        cmd.extend(["--trace-owners", "--request-watch-fd", str(request_fd)])
    socket_fd = scratch.get("socket_fd") if scratch and request_fd is not None else None
    if socket_fd is not None:
        server_env = dict(server_env, TOWER_SCRATCH_SOCKET_FD=str(socket_fd))
    reply_tcp_fd = scratch.get("reply_tcp_fd") if scratch and request_fd is not None else None
    if reply_tcp_fd is not None:
        assert socket_fd is not None and socket_fd != reply_tcp_fd
        server_env = dict(server_env, TOWER_SCRATCH_REPLY_TCP_FD=str(reply_tcp_fd))
    publication_fd = scratch.get("publication_fd") if scratch and request_fd is not None else None
    if publication_fd is not None:
        server_env = dict(server_env, TOWER_SCRATCH_PUBLICATION_FD=str(publication_fd))
    descriptors = (watch_fd, request_fd, socket_fd, reply_tcp_fd, publication_fd, pulse_fd,
                   pulse_classes, poll_fd, arrival_fd, write_fd, send_fd, gap_fd, gap_cpu_fd)
    p = subprocess.Popen(cmd, env=server_env, stdout=stdout, stderr=errors,
                         pass_fds=tuple(fd for fd in descriptors if fd is not None))
    try:
        wait_port(host, port, startup, p)
        with redis.Redis(host=host, port=port, password=env["TOWER_PASSWORD"],
                         socket_timeout=12, retry=Retry(NoBackoff(), 0), **tls) as client:
            meta = client.info()
            assert meta.get("native_mtls", 0) == int(bool(mtls))
            assert meta["shards"] == n and meta["durability"] == mode
            assert meta.get("seastar", 0) == int(seastar)
            if seastar:
                from runtime_trial import check_signal_masks
                check_signal_masks(p.pid)
            if scratch is not None:
                assert meta["scratch_slot"] == scratch["slot"]
                assert meta["scratch_pcie"] == int(bool(scratch["pci"]))
                assert meta["nvme_namespace_pages"] == scratch.get("pages", 131072)
            if n > 1:
                pages = meta["nvme_namespace_pages"]
                if nvme_set:
                    pages *= meta["nvme_set_members"]
                    assert pages == meta["nvme_set_pages"]
                    if Path(nvme_set).read_bytes().startswith((b"tcp-rotate512 ", b"pcie-rotate512 ")):
                        assert meta["nvme_rotated_pages_per_owner"] == 512
                        pages -= 512 * n
                    else:
                        assert "nvme_rotated_pages_per_owner" not in meta
                assert pages // n == meta["nvme_shard_pages"]
                assert [meta[f"reactor_{i}_cpu"] for i in range(n)] == list(cpus[:n])
            else:
                assert os.sched_getaffinity(p.pid) == {cpus[0]}
            yield p, client
    finally:
        if p.poll() is None:
            p.terminate()
            assert p.wait(12) == 0
        elif cut is not None:
            assert p.returncode == 80+point
        else:
            assert p.returncode in (0, -signal.SIGKILL)


def connect():
    peer = Client(6380)
    assert peer("AUTH", env["TOWER_PASSWORD"]) == b"+OK"
    return peer


def pending(observer, owner):
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        meta = info(observer)
        if meta[f"reactor_{owner}_publishing".encode()]:
            assert meta[f"reactor_{owner}_inflight".encode()] > 0
            return
    raise AssertionError("no remote publication observed")


def delayed():
    with serve(2, "--initialize") as (p, _):
        # Three sockets ensure a pair has the same origin. The peer owner
        # deliberately stalls each data and descriptor completion by 300 ms.
        peers = [connect() for _ in range(3)]
        owners = [info(c)[b"reactor_owner"] for c in peers]
        origin = next(i for i in owners if owners.count(i) > 1)
        writer, observer = [c for c, i in zip(peers, owners) if i == origin][:2]
        remote = 1 - origin
        a, b = [bytes([i]) * 256 for i in range(256) if shard(bytes([i]) * 256) == remote][:2]
        local = next(bytes([i]) for i in range(256) if shard(bytes([i])) == origin)
        assert writer("SET", local, value) == b"+OK"
        writer.socket.sendall(encode("MSET", a, "1", b, "1") + encode("GET", b))
        pending(observer, remote)
        assert observer("DBSIZE") == b":1"
        assert observer("GET", local) == value
        assert not select.select([writer.socket], [], [], 0)[0]
        observer.socket.sendall(encode("GET", a))
        assert not select.select([observer.socket], [], [], .01)[0]
        assert reply(writer.stream) == b"+OK" and reply(writer.stream) == b"1"
        assert reply(observer.stream) == b"1" and observer("DBSIZE") == b":3"
        writer.socket.sendall(encode("MSET", a, "2", b, "2"))
        pending(observer, remote)
        writer.close()
        for c in peers:
            c.close()
        p.terminate()
        assert p.wait(10) == 0
    with serve(2) as (_, client):
        assert client.mget([a, b]) == [b"2", b"2"] and client.get(local) == value
    print("Remote publication visibility, dependency, disconnect and shutdown passed", flush=True)


def relaxed():
    n = 4
    keys = [next(bytes([j]) * 256 for j in range(256) if shard(bytes([j]) * 256, n) == i)
            for i in range(n)]
    refused(n, b"one allowed CPU required", "--initialize", allowed=cpus[:3])
    with serve(n, "--initialize", "--flush-ms", "5", mode="periodic") as (p, client):
        for key in keys:
            assert client.set(key, value)
        # One initial descriptor and one periodic publication per owner.
        deadline = time.monotonic() + 3
        while client.info()["commit_generations"] < 2 * n:
            assert time.monotonic() < deadline
            time.sleep(.005)
        p.kill()
        assert p.wait(8) == -signal.SIGKILL
    with serve(n, mode="buffered") as (_, client):
        # The target drops controllers missing keep-alives after 10 s.
        time.sleep(13)
        for key in keys:
            assert client.get(key) == value
            assert client.set(key, value[::-1])
        assert client.info()["commit_generations"] == 2 * n
    with serve(n) as (_, client):
        assert client.info()["commit_generations"] == 3 * n
        for key in keys:
            assert client.get(key) == value[::-1]
    print("Four-owner periodic recovery, idle keep-alive and buffered shutdown passed", flush=True)


def timed_sets():
    keys = [next(k for i in range(1000) if shard(k := f"ttl:{i}".encode(), 4) == owner)
            for owner in range(4)]
    for enabled in (False, True):
        options = ["--async-ttl-sets"] if enabled else ["--initialize"]
        with serve(4, "--async-probes", "--cache-mib", "0", *options) as (p, client):
            settings = client.info()
            assert settings["async_ttl_sets"] == settings["ttl_probes"] == int(enabled)
            assert settings["ttl_reclaim"] == 0
            for key in keys:
                if enabled:
                    assert client.get(key) == value and client.pttl(key) > 0
                else:
                    assert client.set(key, b"start")
                assert client.set(key, value, px=60000)
                assert client.get(key) == value and 0 < client.pttl(key) <= 60000
                assert not client.set(key, b"bad", ex=60, nx=True)
            meta = client.info()
            assert [meta[f"reactor_{i}_ttl_probe_reads"] for i in range(4)] == [int(enabled)] * 4
            p.kill()
            assert p.wait(12) == -signal.SIGKILL
    with serve(4) as (_, client):
        for key in keys:
            assert client.get(key) == value and client.pttl(key) > 0
            assert client.set(key, b"permanent") and client.pttl(key) == -1
    print("Four-owner timed SET opt-in, conditional writes and two recoveries passed", flush=True)


def mixed(n, mix="uniform", repeat=0, skip=False, probes=False, appends=False):
    count = 4096
    keys = [[f"bench:{i}" for i in range(count) if shard(f"bench:{i}".encode(), n) == owner]
            for owner in range(n)]
    if not repeat:
        refused(n, b"no valid commit page")
    options = ["--skip-empty"] if skip else []
    if appends:
        options.append("--async-appends")
    if probes:
        options.append("--async-probes")
    with serve(n, "--initialize", "--async-checkpoint", "--defer-mirrors",
               "--work-budgets", "--group-sets", "8", *options) as (p, client):
        c = connect()
        if n > 1:
            assert c("MSET", keys[0][0], "x", keys[1][0], "y").startswith(b"-CROSSSLOT")
        assert c("DBSIZE") == b":0"
        assert c("HELLO", 3)[b"proto"] == b":3"
        assert c("GET", "missing") == b"_"
        c.close()
        base = client.info()
        skew = ["128", "90"] if mix == "hot" else []
        begin, cpu = time.monotonic_ns(), ticks(p)
        data = subprocess.check_output(["taskset", "-c", "10-11", "./latency", "--auth",
                                        "6380", "16", "32000", "6", str(count), "8192", *skew],
                                       env=env, text=True, timeout=75)
        cpu, elapsed = ticks(p) - cpu, time.monotonic_ns() - begin
        print(data, flush=True)
        meta = client.info()
        assert meta["keys"] == count and not meta["rejected_commands"]
        assert meta["checkpoints"] >= n and meta["skip_empty"] == int(skip)
        assert meta["async_appends"] == int(appends)
        if appends:
            for i in range(n):
                assert meta[f"reactor_{i}_append_extents"] > 0
            print("APPENDS", n, "extents", sum(meta[f"reactor_{i}_append_extents"] for i in range(n)),
                  "gets", sum(meta[f"reactor_{i}_gets_during_append"] for i in range(n)), flush=True)
        assert meta["async_probes"] == int(probes)
        if probes:
            for i in range(n):
                assert meta[f"reactor_{i}_probe_reads"] and meta[f"reactor_{i}_gets_during_probe"]
        if n > 1:
            assert meta["reactor_forwarded"] > 0 and not meta["reactor_inbox_depth"]
            for i in range(n):
                assert meta[f"reactor_{i}_keys"] == len(keys[i])
                assert meta[f"reactor_{i}_async_commits"] > 0 and meta[f"reactor_{i}_async_gets"] > 0
                assert meta[f"reactor_{i}_inflight"] == 0
        fields = {k: meta[k] for k in ("durability", "read_depth", "cache_mib", "async_writes",
                  "async_checkpoint", "defer_mirrors", "group_sets", "work_budgets",
                  "shards", "keys", "rejected_commands", "checkpoints")}
        for k in ("pages_read", "pages_written", "commit_generations"):
            fields[k] = meta[k] - base[k]
        fields["forwarded"] = meta.get("reactor_forwarded", 0) - base.get("reactor_forwarded", 0)
        fields["owners"] = [{k: meta[(f"reactor_{i}_" if n > 1 else "") + k]
                             for k in ("keys", "async_commits", "async_gets")} for i in range(n)]
        print("OWNERS", n, "forwarded", fields["forwarded"], "switches", meta["checkpoints"],
              "rejected", meta["rejected_commands"], flush=True)
        # Unique acknowledged values distinguish the last commit from older
        # generations containing the latency client's deterministic payloads.
        for i, group in enumerate(keys):
            assert client.set(group[0], bytes([i]) * 8192)
        p.kill()
        assert p.wait(10) == -signal.SIGKILL
    if not repeat:
        refused(1, b"NVMe slice mismatch")
        refused(3, b"NVMe slice mismatch")
        refused(n, b"requires blank commit pages", "--initialize")
    with serve(n) as (_, client):
        assert client.dbsize() == count
        for i, group in enumerate(keys):
            for start in range(0, len(group), 32):
                part = group[start:start + 32]
                expected = [bytes([i]) * 8192 if k == group[0] else
                            int(k[6:]).to_bytes(8, "little") + b"x" * 8184 for k in part]
                assert client.mget(part) == expected
        print("REOPEN", n, count, "values matched after SIGKILL", flush=True)
        if not repeat:
            with tempfile.TemporaryDirectory() as d:
                compare(d, 6380, n, env["TOWER_PASSWORD"])
            cli = subprocess.check_output(["redis-cli", "-p", "6380", "--raw", "GET", keys[0][0]],
                                          env=dict(env, REDISCLI_AUTH=env["TOWER_PASSWORD"]))
            assert cli == bytes(8192) + b"\n"
    if repeat:
        row = dict(mix=mix, repeat=repeat, info=fields, checked=count, ticks=cpu,
                   hz=os.sysconf("SC_CLK_TCK"), elapsed_ns=elapsed)
        for line in data.splitlines():
            label, *items = line.split()
            if "=" in label:
                items.insert(0, label)
                label = "plan"
            assert label not in row
            row[label] = {k: int(v) for k, v in (f.split("=") for f in items)}
        print("RESULT", json.dumps(row, separators=(",", ":")), flush=True)


if __name__ == "__main__":
    if sys.argv[1] == "order":
        delayed()
    elif sys.argv[1] == "ttl":
        timed_sets()
    elif sys.argv[1] == "relaxed":
        relaxed()
    elif sys.argv[1] == "appends":
        mixed(int(sys.argv[2]), probes=True, appends=True)
    elif sys.argv[1] == "probes":
        mixed(int(sys.argv[2]), probes=True)
    elif sys.argv[1] == "sparse":
        mixed(int(sys.argv[2]), skip=True)
    elif sys.argv[1] == "compare":
        mixed(int(sys.argv[2]), sys.argv[3], int(sys.argv[4]))
    else:
        mixed(int(sys.argv[2]))
