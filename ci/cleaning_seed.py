# SPDX-License-Identifier: BUSL-1.1
"""Create an immutable baseline for matched circular-log trials in private Docker scratch."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import uuid

from resume_capacity import HOST, certificates, env, four_controllers, kill, serve, target
from allocator_trial import OPTIONS
from durable_report import check
from file_cycle_report import initial
from file_cycle_trial import snapshot


def flags(trigger):
    result = list(OPTIONS)
    result[result.index("--ring-start-pct")+1] = str(trigger)
    return result + ["--scale-reclaim", "--pack-reclaim"]


def options(root, count):
    return dict(startup=300, limit=count//4 + count//40, nvme_set=four_controllers(root), mtls=(HOST, root))


def command(root, count, seconds, prepare, clients=20):
    mode = "--prepare-msetnx" if prepare else "--verify-mget"
    return ["taskset", "-c", "10,11", "./latency", "--churn-ms", "100", mode, "4",
            "--windows-stream", "--poll-workers", "2", *([] if prepare else ["--announce-start"]),
            "--tls", HOST, root/"server-ca.crt", root/"client.crt", root/"client.key",
            "6502", str(clients), "3000", str(seconds), str(count)]


def checksum(path):
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(4 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def prepare(folder, large, *, socket_seconds=None):
    count, pages, seconds = (1000000, 580000, 60) if large else (16000, 9600, 8)
    if socket_seconds is not None:
        check(not large and socket_seconds in (8, 60), "invalid owner socket workload")
        count, pages, seconds = 58000, 131072, socket_seconds
    sizes = initial(count)
    folder.mkdir()
    images = {folder / f"disk{i}": uuid.uuid4() for i in range(4)}
    for image in images:
        with image.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, pages * 4096)
    print("preparing", count, flush=True)
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        certificates(root)
        with target(root, images, 0) as media:
            with serve(4, "--initialize", *flags(75), **options(root, count)) as (proc, client):
                lines = subprocess.check_output(command(root, count, seconds, True), env=env,
                                                timeout=2400, text=True).splitlines()
                check(len(lines) == 2 and "prepare_only=1" in lines[0] and
                      lines[1].startswith("PRELOAD "), "incomplete preparation")
                load = {k: int(v) for k, v in (s.split("=") for s in lines[1].split()[1:])}
                state = snapshot(client)
                kill(proc)
            written = media()["bytes_written"]
    check(sum(s["groups"] for s in sizes) == load["groups"] and
          state["commit_generations"] == 4 + load["groups"] and state["keys"] == count and
          state["checkpoints"] == state["storage_refusals"] == 0 and
          written == [4096 * (1 + s["groups"] + s["pages"]) for s in sizes] and
          sum(written) == 4096 * state["pages_written"], "initial population")
    print("hashing", load, written, flush=True)
    seed = dict(count=count, pages=pages, seconds=seconds, initial=sizes, state=state,
                written=written, preparation=load, uuids=[str(v) for v in images.values()],
                sha256=[checksum(image) for image in images])
    (folder/"seed.json").write_text(json.dumps(seed, separators=(",", ":"))+"\n")
    print("seed complete", count, flush=True)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    cli.add_argument("--million", action="store_true")
    args = cli.parse_args()
    os.sched_setaffinity(0, {9})
    prepare(args.folder, args.million)
