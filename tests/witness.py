# SPDX-License-Identifier: BUSL-1.1
"""Crash recovery with an independent acknowledgment record and negative controls."""
from pathlib import Path
import redis
import sqlite3
import sys
import tempfile
from network import serve

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from powercheck import key, value, verify, write


def rejects(message, function, *args):
    try:
        function(*args)
    except ValueError as exc:
        assert message in str(exc), exc
    else:
        raise AssertionError("accepted " + message)


with tempfile.TemporaryDirectory() as name:
    path, witness = name + "/store", Path(name) / "witness.db"
    with serve(path, mode="buffered") as (port, _), redis.Redis(port=port) as client:
        rejects("durable", write, client, witness, 8, 63)
        assert not witness.exists()
    with serve(path, reactor=True) as (port, server), redis.Redis(port=port) as client:
        original = client.set
        issued = 0

        def disconnect(k, v):
            global issued
            issued += 1
            reply = original(k, v)
            if issued == 64:
                server.kill()
                assert server.wait(10) == -9
                raise ConnectionError("response lost before witness update")
            return reply

        client.set = disconnect
        try:
            write(client, witness, 8, 100)
            raise AssertionError("kill did not interrupt the writer")
        except ConnectionError:
            pass
    with serve(path) as (port, _), redis.Redis(port=port) as client:
        verify(client, witness)
        assert client.set(b"not-in-witness", b"extra")
        rejects("unexpected final key count", verify, client, witness)
        assert client.delete(b"not-in-witness") == 1
        rejects("empty", write, client, Path(name) / "other.db", 8, 8)
        with sqlite3.connect(witness) as db:
            seed, = db.execute("SELECT seed FROM run").fetchone()
            assert db.execute("SELECT SUM(ack),COUNT(*) FROM events").fetchone() == (63, 64)
            # Correct bytes with an unexpected deadline must fail recovery,
            # including either permitted value for the last open intent.
            for slot, seq in ((6, 63), (7, 64), (7, 56)):
                k, data = key(seed, slot), value(seed, slot, seq)
                assert client.set(k, data, px=60000) and client.get(k) == data
                rejects("unexpected expiry", verify, client, witness)
                assert client.set(k, data)
            # Both outcomes are allowed only for the in-flight write.
            client.set(key(seed, 7), value(seed, 7, 56))
            verify(client, witness)
            client.set(key(seed, 7), value(seed, 7, 48))
            rejects("recovery mismatch", verify, client, witness)
            client.set(key(seed, 7), value(seed, 7, 64))
            client.delete(key(seed, 6))
            rejects("recovery mismatch", verify, client, witness)
            client.set(key(seed, 6), value(seed, 6, 63))
            client.set(key(seed, 0), b"torn")
            rejects("recovery mismatch", verify, client, witness)
            db.execute("DELETE FROM events WHERE seq=10")
            db.commit()
            rejects("invalid witness sequence", verify, client, witness)

    # With an unacknowledged first insertion the live count depends on
    # the observed outcome. Both endpoints still reject additional keys.
    new = Path(name) / "first.db"
    with serve(name + "/new") as (port, _), redis.Redis(port=port) as client:
        write(client, new, 4, 4)
        with sqlite3.connect(new) as db:
            seed, = db.execute("SELECT seed FROM run").fetchone()
            db.execute("UPDATE events SET ack=0 WHERE seq=4")
        verify(client, new)
        assert client.delete(key(seed, 3)) == 1
        verify(client, new)
        assert client.set(b"not-in-witness", b"extra")
        rejects("unexpected final key count", verify, client, new)
