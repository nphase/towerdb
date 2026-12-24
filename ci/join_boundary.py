# SPDX-License-Identifier: BUSL-1.1
"""Reproduce the idle-replay audit boundary on private SPDK controller images."""
import json
from pathlib import Path
import struct
import tempfile
import time
import uuid

from capacity_plan import trigger
from durable_report import check
import recovery_audit
from resume_capacity import HOST, certificates, four_controllers, kill, serve, target
import capacity_journal
import offline_live
from powercheck import value
from flush_report import PAGES
from reactor_group import shard
from storage_format import DESCRIPTOR, HEADER, PAGE, crc32c

KEY = next(i.to_bytes(8, "little") for i in range(100) if shard(i.to_bytes(8, "little"), 4) == 0)
ID = int.from_bytes(KEY, "little")
SEED = bytes(range(32))
VALUE = value(SEED, ID, 1)


def sealed(data):
    return data+struct.pack("<I", crc32c(data))


def extent(value):
    return sealed(HEADER.pack(b"TDR1", len(KEY), len(value), 0)+KEY+value)


def populate(path, used):
    # Preserve the server's four-member identity and all slice metadata.
    # Every record but the final one is an obsolete version of the same key.
    with path.open("r+b") as image:
        image.seek(PAGE)
        template = image.read(PAGE)
        magic, generation, head, active, pages, *_ = DESCRIPTOR.unpack_from(template)
        check((magic, generation, head, active, pages) == (b"TOWERRM1", 1, 0, 0, PAGES) and
              template == sealed(template[:-4]), "expected initialized empty owner")
        n, prefix = divmod(used, 3)
        check(prefix in (0, 2) and n >= 2, "wrong publication boundary")
        if prefix:
            image.write(extent(b"s"*4096).ljust(prefix*PAGE, b"\0"))
        record = extent(b"v"*8192).ljust(3*PAGE, b"\0")
        for _ in range(n-1):
            image.write(record)
        image.write(extent(VALUE).ljust(3*PAGE, b"\0"))
        check(image.tell() == (2+used)*PAGE, "wrong physical occupancy")
        for previous in (1, 0):
            data = bytearray(template[:-4])
            generation = 1+n+bool(prefix)-previous
            struct.pack_into("<Q", data, 8, generation)
            struct.pack_into("<Q", data, 24, used-3*previous)
            image.seek((generation % 2)*PAGE)
            image.write(sealed(data))


def run(root, at_limit):
    certificates(root)
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for image in images:
        with image.open("xb") as f:
            f.truncate(PAGES*PAGE)
    opts = dict(limit=4063, nvme_set=four_controllers(root), mtls=(HOST, root), startup=90)
    with target(root, images, "init"):
        with serve(4, "--initialize", "--ring", **opts) as (proc, client):
            check(client.dbsize() == 0, "initial state")
            kill(proc)
    used = trigger(PAGES, 95)-int(not at_limit)
    populate(next(iter(images)), used)
    counts = dict(persistent=[1, 0, 0, 0], expired=[0]*4)
    journal = root/"one.db"
    with capacity_journal.journal(journal, create=True) as db:
        capacity_journal.save(db, capacity_journal.Progress(ID, 1, 1, SEED, 1))

    def verify(expected, counters):
        before = counters()["bytes_written"]
        report = offline_live.scan(journal, None, kind="set", source=opts["nvme_set"], shards=4,
                                   keys=opts["limit"], index="dense", prefix=("taskset", "-c", "2"))
        check(before == counters()["bytes_written"] and
              all(all(row[k] == item[k] for k in item) for row, item in zip(report["owners"], expected)),
              "offline check changed image or disagreed with descriptor replay")
        return report

    with target(root, images, "cold") as counters:
        audit = dict(start=recovery_audit.inspect(opts, counters))
        check(audit["start"][0]["pages"] == used, "wrong fixture size")
        before = verify(audit["start"], counters)
        with serve(4, "--ring", "--ring-start-pct", "95", "--expiry-budget", "1", **opts) as (proc, client):
            check(client.get(KEY) == VALUE and client.pttl(KEY) == -1, "wrong recovered record")
            time.sleep(.25)
            audit["state"] = recovery_audit.snapshot(client.info())
            check(client.get(KEY) == VALUE and client.dbsize() == 1, "lost live value")
            written = counters()["bytes_written"]
            kill(proc)
        audit["end"] = recovery_audit.inspect(opts, counters)
        after = verify(audit["end"], counters)
        stopped = counters()["bytes_written"]
    failure = root/"audit-failure.json"
    try:
        recovery_audit.record(root, audit, written, stopped, dict(owner_counts=counts))
    except ValueError as error:
        check(at_limit and str(error) == "cleaning during cold verification", "unexplained audit failure")
        saved = json.loads(failure.read_text())
        check(saved["audit"] == audit and saved["stopped_bytes"] == written == stopped, "lost diagnostic")
    check(failure.exists() == at_limit, "incorrect activity classification")
    return dict(audit=audit, written=written, failure=failure.exists(), checked=1, before=before, after=after)


if __name__ == "__main__":
    check(Path("/.dockerenv").exists(), "use the isolated allocator container")
    for at_limit in (False, True):
        with tempfile.TemporaryDirectory(dir="/dev/shm") as tmp:
            print(json.dumps(run(Path(tmp), at_limit), sort_keys=True), flush=True)
