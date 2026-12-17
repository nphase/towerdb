# SPDX-License-Identifier: BUSL-1.1
"""Full payload comparison, restart and refusal controls on disposable files."""
import hashlib
import json
from pathlib import Path
import redis
import sys
import tempfile
from network import serve

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from live_capacity import LIMIT, batches, bounds, load_range, verify_range


def reject(reason, func, *args):
    try:
        func(*args)
    except ValueError as exc:
        assert reason in str(exc), exc
    else:
        raise AssertionError("accepted " + reason)


bounds(0, LIMIT)
for a, n in [(0, 0), (0, True), (-1, 2), (0, LIMIT + 1), (LIMIT, 1)]:
    reject("100B", bounds, a, n)
for n in (1, 15, 16, 17, 127, 4099):
    for w in (1, 3, 64):
        ids = [i for j in range(w) for batch in batches(LIMIT - n, n, w, j) for i in batch]
        assert sorted(ids) == list(range(LIMIT - n, LIMIT))

with tempfile.TemporaryDirectory() as name:
    path, witness = name + "/store", Path(name) / "witness"
    count = 257
    first = LIMIT - count
    with serve(path, mode="buffered") as (port, _), redis.Redis(port=port) as client:
        reject("durable", load_range, client, witness, first, count, 3)
        assert not witness.read_bytes()
        reject("empty", verify_range, client, witness, 1)
    witness = Path(name) / "completed"
    with serve(path, reactor=True) as (port, server), redis.Redis(port=port) as client:
        result = load_range(client, witness, first, count, 3)
        assert result["count"] == count and result["payload_bytes"] == 8192 * count
        try:
            load_range(client, witness, first, count, 3)
        except FileExistsError:
            pass
        else:
            raise AssertionError("replaced existing witness")
        server.kill()
        assert server.wait(10) == -9

    with serve(path, reactor=True) as (port, _), redis.Redis(port=port) as client:
        assert verify_range(client, witness, 4)["count"] == count
        seed = bytes.fromhex(json.loads(witness.read_text())["seed"])
        key = (LIMIT - 1).to_bytes(8, "little")
        value = hashlib.shake_256(seed + b"value" + key + (1).to_bytes(8, "little")).digest(8192)
        assert client.get(key) == value
        damaged = Path(name) / "damaged"
        saved = json.loads(witness.read_text())
        damaged.write_text(json.dumps(dict(saved, first=first + 1)))
        reject("100B", verify_range, client, damaged, 1)
        damaged.write_text(json.dumps(dict(saved, seed="11" * 32)))
        reject("value mismatch", verify_range, client, damaged, 1)
        damaged.write_bytes(b"x" * 513)
        reject("oversize", verify_range, client, damaged, 1)
        assert client.set(key, value[:-1] + bytes([value[-1] ^ 1]))
        reject(f"value mismatch at ID {LIMIT - 1}", verify_range, client, witness, 3)
        reject("key count", load_range, client, Path(name) / "another", 0, count, 1)
        assert client.delete(key) == 1
        reject("key count", verify_range, client, witness, 1)

    with serve(name + "/short", keys=16, reactor=True) as (port, _), redis.Redis(port=port) as client:
        failed = Path(name) / "failed"
        try:
            load_range(client, failed, 0, 17, 1)
        except redis.ResponseError:
            assert client.dbsize() == 16 and not failed.read_bytes()
        else:
            raise AssertionError("accepted incomplete load")
    print("verified high IDs, 8 KiB payloads, recovery, corruption and refused load")
