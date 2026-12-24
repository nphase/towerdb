# SPDX-License-Identifier: BUSL-1.1
"""Check expired records before and after the opposite runtime recovers a single controller."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import uuid

from cleaning_seed import checksum, flags
from durable_report import check
from network_trial import ROOT, process, wait_port
from resume_capacity import HOST, LOADER, TRANSPORT, certificates, env, kill, serve, target
import offline_live


def trial(root, folder, seastar):
    certificates(root)
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for image in images:
        with image.open("xb") as f:
            f.truncate(8192 * 4096)
    opts = dict(limit=2048, allowed=(2,), startup=45)
    journal, log = root/"journal.db", folder/"stream.txt"
    host = [HOST, "6502", root]

    def invoke(script, *args):
        return json.loads(subprocess.check_output(
            [sys.executable, "-B", LOADER.with_name(script), *args], env=env, timeout=90))

    settings = dict(os.environ, TOWER_TLS_LISTEN=HOST + ":6502", TOWER_LOCAL_PORT="6380",
                    TOWER_SERVER_PEM=str(root/"server.pem"), TOWER_CLIENT_CA=str(root/"client-ca.crt"))
    with process(["taskset", "-c", "3", "haproxy", "-db", "-f", ROOT/"deploy/haproxy.cfg"],
                 proxy=True, env=settings, stdout=sys.stderr) as proxy:
        wait_port(HOST, 6502, 10, proxy)
        options = flags(75)
        with target(root, images, "load"):
            with serve(1, "--initialize", *options[options.index("--ring"):], "--dense-index",
                       seastar=seastar, **opts) as (proc, client):
                load = invoke("live_capacity.py", "load", journal, *host, "--first", "99999999000",
                              "--count", "1000", "--checkpoint-keys", "147", "--msetnx")
                check(load["written"] == 1000 and client.info()["dense_index"], "initial population")
                run = invoke("live_churn.py", "run", journal, log, *host, "--latency", "./latency",
                             "--rate", "1000", "--seconds", "4", "--ttl-ms", "2000")
                kill(proc)
        source = checksum(root/"disk0")
        with target(root, images, "before") as counters:
            scan = dict(kind="tcp", source=TRANSPORT, shards=1, keys=2048, prefix=("taskset", "-c", "2"))
            before = offline_live.scan(journal, log, index="compact", **scan)
            before_io = counters()
        check(source == checksum(root/"disk0") and not any(before_io["bytes_written"]), "changed cold image")
        check(before["owners"][0]["retained"] > 0, "no remaining expired values")
        with target(root, images, "online") as counters:
            with serve(1, "--ring", "--expiry-budget", "1", seastar=not seastar, **opts) as (proc, _):
                online = invoke("live_churn.py", "verify", journal, log, *host)
                kill(proc)
            writes = counters()["bytes_written"]
        cleaned = checksum(root/"disk0")
        with target(root, images, "after") as counters:
            after = offline_live.scan(journal, log, **scan)
            after_io = counters()
        check(cleaned == checksum(root/"disk0") and not any(after_io["bytes_written"]), "changed cleaned image")
        check(online["digest"] == run["digest"] == before["digest"] == after["digest"], "wrong schedule")
        return dict(writer="seastar" if seastar else "native", original=source, cleaned=cleaned,
                    before=before, after=after, before_io=before_io, after_io=after_io,
                    online=online, writes=writes)


if __name__ == "__main__":
    check(Path("/.dockerenv").is_file(), "use the isolated allocator container")
    for seastar in (False, True):
        folder = Path(sys.argv[1])/("seastar" if seastar else "native")
        folder.mkdir()
        with tempfile.TemporaryDirectory() as tmp:
            result = trial(Path(tmp), folder, seastar)
            (folder/"verified.json").write_text(json.dumps(result, sort_keys=True)+"\n")
            print(result["writer"], result["writes"], flush=True)
