# SPDX-License-Identifier: BUSL-1.1
"""Exercise the client runner locally on port 6502 inside the isolated Linux test image."""
from contextlib import contextmanager
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"ci"))
from cycle_wire import issue, wire_order
from queue_origins import inspect_client
from tls import certificates
import admission_trial
import request_gaps


@contextmanager
def serve(env, *options):
    with tempfile.TemporaryDirectory() as db:
        cmd = ["./towerd", "--file", Path(db)/"store", "--pages", "65536", "--keys", "16384", "--reactor",
               "--shards", "4", "--rotate-accept", "--adaptive-wake", "--durability", "durable",
               "--mtls-bind", "127.0.0.1", "--port", "6502", *options]
        with subprocess.Popen(cmd, stdout=subprocess.PIPE, env=env) as server:
            try:
                assert b"ready mtls://127.0.0.1:6502" in server.stdout.readline()
                yield
            finally:
                server.terminate()
                try:
                    server.communicate(timeout=25)  # Drain the server's trace at shutdown.
                except subprocess.TimeoutExpired:
                    server.kill()
                    server.wait()
                    raise
            assert server.returncode == 0


with tempfile.TemporaryDirectory() as d:
    root = Path(d)
    certificates(root)
    os.environ["TOWER_PASSWORD"] = secrets.token_hex(24)
    env = dict(os.environ, TOWER_SERVER_PEM=str(root/"server.pem"), TOWER_CLIENT_CA=str(root/"client-ca.crt"))
    args = SimpleNamespace(host="127.0.0.1", certs=root, separate_kernels=False, queue_origins=root)
    case = wire_order("nativecheck")[0]
    with serve(env):
        meta, client = issue(args, case)
        path = root/(case+".jsonl")
        summary = inspect_client(path, client, 20)
        assert meta["status"] == 0 and summary["gets"] == 81600 and summary["sets"] == 14400
        changed = client.replace(b"blocked_ns=", b"blocked_ns=99", 1)
        assert changed != client
        try:
            inspect_client(path, changed, 20)
        except ValueError:
            pass
        else:
            raise AssertionError("different window report accepted")
        prior = path.read_bytes()
        try:
            issue(args, case)
        except ValueError:
            pass
        else:
            raise AssertionError("overwriting diagnostic file succeeded")
        assert prior == path.read_bytes()
    print("Verified 96,000 authenticated requests, mismatch rejection and exclusive creation")

    # Capture the same encrypted workload twice, once in the live recorder
    # and once by feeding every CLIENT event to the offline executable.
    for mode in ("--windows-gaps", "--windows-local", "--windows"):
        with serve(env, "--trace-owners", "--trace-capacity"):
            path, replay = root/("live"+mode), root/("replay"+mode)
            binary = "./latency_scratch" if mode == "--windows-gaps" else "./latency"
            cmd = ["taskset", "-c", "0,1", binary, "--trace-requests", "--churn-ms", "100",
                   mode, "--queue-origins", path, "--poll-workers", "2", "--tls", args.host,
                   root/"server-ca.crt", root/"client.crt", root/"client.key",
                   "6502", "20", "16000", "6", "7820"]
            if mode == "--windows-gaps":
                cmd.insert(cmd.index("--tls"), "--announce-start")
                gaps = root/"poll.bin"
                with request_gaps.record() as fd:
                    run = admission_trial.run(cmd, 90, args, case, gap_fd=fd)
                    assert not run.returncode
                    client = run.stdout
                    counts = request_gaps.save(gaps, fd, client)
                    assert counts["GET"] == 81600 and counts["SET"] == 14400
                    assert request_gaps.inspect(gaps, client) == counts
                    assert b"SCHEDULE_NS" not in client
                    try:
                        request_gaps.save(gaps, fd, client)
                    except FileExistsError:
                        pass
                    else:
                        raise AssertionError("existing gap file overwritten")
                for bad in (client+b" ", client[:-1]):
                    try:
                        request_gaps.inspect(gaps, bad)
                    except ValueError:
                        pass
                    else:
                        raise AssertionError("unmatched client log accepted")
                damaged = bytearray(gaps.read_bytes())
                raw = damaged[72:]
                raw[:16] = bytes(16)
                for data in (raw, raw[:-1]):
                    try:
                        request_gaps.verify(client, data)
                    except ValueError:
                        pass
                    else:
                        raise AssertionError("bad polling interval accepted")
                gaps.write_bytes(damaged[:-1])
                try:
                    request_gaps.inspect(gaps, client)
                except ValueError:
                    pass
                else:
                    raise AssertionError("truncated gap recording accepted")
                print("Verified 96,000 TLS gap intervals against the command trace and all window counters")
            else:
                client = subprocess.check_output(cmd, timeout=90)
            summary = inspect_client(path, client, 20)
            assert (summary["gets"], summary["sets"], summary["refused"]) == (81600, 14400, 0)
            subprocess.run(["./queue_replay", "16000", "6", replay], input=client, check=True, timeout=30)
            assert replay.read_bytes() == path.read_bytes()
            print(mode, "matched all 120 connection windows and summary for 96,000 commands")
