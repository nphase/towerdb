# SPDX-License-Identifier: BUSL-1.1
"""One arm on a fresh SPDK RAM namespace created by stall.sh."""
import json
from pathlib import Path
import signal
import subprocess
import sys

from allocator_trial import OPTIONS
from durable_report import check
from spdk_group import env, serve, shard

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from stream_check import verify


def footprint(client, enabled):
    """Cycle through all three other owners on one authenticated connection."""
    origin = client.info()["reactor_owner"]
    keys = [next(bytes([x])*256 for x in range(256) if shard(bytes([x])*256, 4) == i)
            for i in range(4) if i != origin]
    results = {}
    for phase in ("missing", "present"):
        values = [None]*3
        if phase == "present":
            values = [key*32 for key in keys]
            for key, value in zip(keys, values):
                check(client.set(key, value), "seed forwarded GET")
        with client.pipeline(transaction=False) as pipe:
            def batch():
                for key in keys*4:
                    pipe.get(key)
                check(pipe.execute() == values*4, "ordered reply mismatch")
            batch()
            before = client.info()
            for _ in range(128):
                batch()
            after = client.info()
        count = after["reactor_forwarded"] - before["reactor_forwarded"]
        check(count == 1536 and after["reactor_owner"] == origin, "GETs must all be forwarded")
        check(after.get(f"reactor_{origin}_reply_slots", 0) == int(enabled), "slot reuse")
        results[phase] = dict(gets=count, **{k[6:]: after[k]-before[k] for k in before
                                             if k.startswith("meter_") and k != "meter_mimalloc"})
    return results


def run(path, phase, arm):
    check(phase in ("meter", "timed", "next") and arm in ("promise", "slot"), "unexpected arm")
    path.mkdir()
    enabled = arm == "slot"
    meter = phase == "meter"
    options = [*OPTIONS, "--scale-reclaim", "--pack-reclaim"]
    options[options.index("--ring-start-pct")+1] = "93"
    row = dict(phase=phase, arm=arm)
    stream = path/"client"
    with serve(4, "--initialize", *options, *(["--reply-slots"] if enabled else []),
               meter=meter, startup=45) as (p, client):
        start = client.info()
        check(start["keys"] == start["cache_mib"] == start["early_replies"] == start["reuse_replies"] == 0
              and start["reply_slots"] == enabled and ("meter_calls" in start) == meter, "invalid fixture")
        if meter:
            row.update(footprint(client, enabled))
        else:
            route = ["--owner-sockets", "next"] if phase == "next" else []
            rate = "16000" if route else "4000"
            cmd = ["taskset", "-c", "10,11", "./latency", "--churn-ms", "100", "--preload-msetnx", "4",
                   "--windows-stream", *route, "--poll-workers", "2", "--auth", "6380", "20", rate, "6", "7820"]
            with stream.open("x") as log:
                subprocess.run(cmd, stdout=log, env=env, timeout=300, check=True)
        end = client.info()
        check(end["rejected_commands"] == end["storage_refusals"] == 0, "refused request")
        row.update(checkpoints=end["checkpoints"], rejected=end["rejected_commands"],
                   refused=end["storage_refusals"], forwarded=end["reactor_forwarded"],
                   slots=sum(end.get(f"reactor_{i}_reply_slots", 0) for i in range(4)))
        check(row["forwarded"] > 0 and (row["slots"] > 0) == enabled, "wrong return path")
        if not meter:
            p.kill()
            check(p.wait(15) == -signal.SIGKILL, "server survived process kill")
    if not meter:
        with serve(4, *options, startup=60) as (_, client):
            row["reopened_slots"] = client.info()["reply_slots"]
            check(row["reopened_slots"] == 0, "reply slots enabled on restart")
            row.update(verify(stream, client, deadlines=True, timing=True, population_wait_ms=5000))
    (path/"result").write_text(json.dumps(row, sort_keys=True)+"\n")
    print("SLOT_RESULT", json.dumps(row, sort_keys=True), flush=True)


if __name__ == "__main__":
    run(Path(sys.argv[1]), *sys.argv[2:])
