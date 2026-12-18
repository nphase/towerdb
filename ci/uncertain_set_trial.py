# SPDX-License-Identifier: BUSL-1.1
"""Inject a lost SET reply into one disposable SPDK comparison. No external endpoint."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace
from unittest.mock import patch

import live_churn_trial as trial
import capacity_journal as journal
from live_capacity import owner
from powercheck import connect, value

original = subprocess.check_output


def intercept(cmd, *args, **kwargs):
    if (len(cmd) < 12 or cmd[0] != "taskset" or Path(cmd[5]).name != "live_churn.py"
            or cmd[6] != "run"):
        return original(cmd, *args, **kwargs)
    with journal.journal(Path(cmd[7]), readonly=True) as db:
        state = journal.read(db)
    host = SimpleNamespace(host=cmd[9], port=int(cmd[10]), certs=Path(cmd[11]))
    assert host.host == "127.0.0.1" and host.port == 6502 and state.count == 2000
    # Second write on lane 1, round 7. Stride 1,000,003 modulo 100 is 3.
    number = state.first + 60
    key = number.to_bytes(8, "little")
    with connect(host) as client:
        if not client.set(key, value(state.seed, number, 142)):
            raise AssertionError("injected write failed")
    # Only the SET above is real. Replace the client completion with the
    # diagnostic a polling timeout would produce after losing its reply.
    error = ("latency: benchmark request failed, incomplete results, lane=1 seq=7 SET TCP receive timeout "
             "no_progress_ns=5000000000 max_poll_gap_ns=2000 unsent_bytes=0 expected_bytes_left=5 "
             f"live_id={number} owner={owner(key, 4)} dispatch_ns=100\n")
    raise subprocess.CalledProcessError(1, cmd, stderr=error.encode())


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as d:
        root = Path(d)
        folder = root/"out"
        folder.mkdir()
        with patch.dict(os.environ, TOWER_PASSWORD=trial.env["TOWER_PASSWORD"]), \
                patch.object(subprocess, "check_output", intercept):
            try:
                trial.run(root, folder, 2000, 1, 3000, 95, "BA")
            except subprocess.CalledProcessError as exc:
                assert b"TCP receive timeout" in (exc.stderr or b"")
            else:
                raise AssertionError("unconfirmed write passed")
        out = folder/"1-B"
        assert (out/"failure.jsonl").exists() and not (out/"verified.json").exists()
        entry = json.loads((out/"unconfirmed.json").read_text())
        assert entry["after_restart"] == "attempted" and entry["slot"] == 140
        print("verified failed trial with attempted SET on disk")
