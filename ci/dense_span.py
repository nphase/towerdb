# SPDX-License-Identifier: BUSL-1.1
"""Exercise high NVMe LBAs on private sparse namespaces inside the allocator guest."""
import json
from pathlib import Path
import struct
import subprocess
import tempfile
import uuid

from compact_collision import OPTIONS
from compact_report import FULL, parse, plan
from durable_report import check
from reactor_group import key_hash
from resume_capacity import TRANSPORT, kill, serve, target
from spdk_group import command, env
from storage_format import DESCRIPTOR, HEADER, PAGE, crc32c

# All four keys have home 39 of 40. Their 16-bit tags differ, but the
# low bits retained by the selected namespace are all ones.
IDS = {10: (21078, 52947, 77564, 122408), 12: (21078, 159012, 178562, 274678),
       14: (712549, 2025233, 2079809, 7289853), 8: (1594, 4676, 14059, 19574)}
VALUES = [bytes([i])*8192 for i in (1, 2, 3)]


def fixture(bits):
    keys = [bytes(248)+i.to_bytes(8, "little") for i in IDS[bits]]
    hashes = [key_hash(k) for k in keys]
    tags = {((h >> 32) ^ (h >> 56)) & 65535 for h in hashes}
    mask = (1 << bits)-1
    check(all(h % 40 == 39 for h in hashes) and len(tags) == 4 and
          all(tag & mask == mask for tag in tags), "wrong alias fixture")
    return keys


def seal(data):
    return data + struct.pack("<I", crc32c(data))


def descriptor(pages, gap, generation):
    # Start two three-page records plus gap pages before the end.
    occupied = 3*(generation-1) + (gap if generation == 4 else 0)
    raw = DESCRIPTOR.pack(b"TOWERR02", generation, pages-8-gap, occupied,
                          pages, 0, 0, 0, gap if generation == 4 else 0)
    return seal(raw.ljust(PAGE-4, b"\0"))


def create(path, pages, gap):
    with path.open("xb") as disk:
        disk.truncate(pages*PAGE)
        disk.seek(PAGE)
        disk.write(descriptor(pages, gap, 1))


def inspect(path, pages, gap, keys):
    with path.open("rb") as disk:
        check(disk.read(2*PAGE) == descriptor(pages, gap, 4)+descriptor(pages, gap, 3),
              "wrong commit pages")
        for offset, key, value in zip((pages-6-gap, pages-3-gap, 2), keys, VALUES):
            raw = HEADER.pack(b"TDR1", len(key), len(value), 0)+key+value
            disk.seek(offset*PAGE)
            check(disk.read(3*PAGE) == seal(raw).ljust(3*PAGE, b"\0"), "wrong physical extent")
        disk.seek((pages-gap)*PAGE)
        check(disk.read(gap*PAGE) == bytes(gap*PAGE), "modified wrap gap")
    return path.stat().st_blocks*512


def probe(transport, pages, bits, gap, seastar, reopen):
    keys = fixture(bits)
    with serve(1, *OPTIONS, "--dense-index", limit=34, transport=transport,
               seastar=seastar) as (proc, client):
        meta = client.info()
        check(meta["pages_per_shard"] == pages and meta["index_tag_bits"] == bits and
              meta["dense_index"] == 1 and meta["index_bytes_per_shard"] == 360 and
              client.dbsize() == (3 if reopen else 0), "geometry or population")
        if not reopen:
            for k, v in zip(keys, VALUES):
                check(client.set(k, v), "unacknowledged SET")
        reads = []
        for k, v in zip(keys, [*VALUES, None]):
            start = client.info()["nvme_read_commands"]
            check(client.get(k) == v, "alias value")
            reads.append(client.info()["nvme_read_commands"]-start)
        check(reads == [1, 2, 3, 3], f"unexpected reads {reads}")
        check(not client.msetnx({keys[3]: b"no", keys[1]: b"no"}) and
              client.get(keys[3]) is None and client.get(keys[1]) == VALUES[1], "conditional batch")
        info = client.info()
        check(info["commit_generations"] == 4 and info["ring_gap_pages"] == gap and
              info["ring_wraps"] == int(not reopen), "wrong generation or wrap")
        kill(proc)
        return reads


def route(i):
    return TRANSPORT + (f".{i+1}" if i else "")


def verify_command(i, flag):
    return ["taskset", "-c", "2", "./towerctl", flag, "verify-tcp", route(i), "1", "34"]


def damage(path, pages, gap):
    # Change the last byte of the second value in the highest data page.
    offset = (pages-3-gap)*PAGE + HEADER.size + 256 + 8192 - 1
    with path.open("r+b") as disk:
        disk.seek(offset)
        check(disk.read(1) == b"\x02", "expected second record")
        disk.seek(offset)
        disk.write(b"\x03")
    return offset


def run(root, seastar):
    bins = parse(FULL.read_text())["bins"]
    sizes = [plan(bins, n)["pages"] for n in (4, 16, 64)]+[(1 << 39)+1]
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    rows = []
    for i, (path, bits, pages) in enumerate(zip(images, IDS, sizes)):
        gap = (i + int(seastar)) % 3
        create(path, pages, gap)
        rows.append(dict(pages=pages, tag_bits=bits, gap=gap, seastar=seastar))

    for reopen in (False, True):
        with target(root, images, int(reopen)) as counters:
            for i, row in enumerate(rows):
                if reopen:
                    for flag in ("--dense-index", "--compact-index"):
                        output = subprocess.check_output(verify_command(i, flag), timeout=15)
                        check(b"format=TOWERR02 generation=4 " in output and
                              output.rstrip().endswith(b"indexed=3"), "offline verification")
                row["cold" if reopen else "warm"] = probe(route(i), row["pages"], row["tag_bits"],
                                                         row["gap"], seastar ^ reopen, reopen)
            for row, n in zip(rows, counters()["bytes_written"]):
                check(n == (0 if reopen else 12*PAGE), "unexpected target writes")
                row["cold_bytes" if reopen else "warm_bytes"] = n
        for row, path in zip(rows, images):
            used = inspect(path, row["pages"], row["gap"], fixture(row["tag_bits"]))
            check(0 < used < 1024*1024, "not sparse")
            row["allocated"] = used
    # All writers and targets are down. These files belong to this one trial.
    for path, row in zip(images, rows):
        row["fault_byte"] = damage(path, row["pages"], row["gap"])
    with target(root, images, "damaged") as counters:
        for i, row in enumerate(rows):
            commands = [verify_command(i, f) for f in ("--dense-index", "--compact-index")]
            commands.append(command(1, *OPTIONS, "--dense-index", limit=34,
                                    transport=route(i), seastar=not seastar))
            for cmd in commands:
                p = subprocess.run(cmd, env=env, capture_output=True, timeout=15)
                check(p.returncode > 0 and b"record CRC32C" in p.stderr and not p.stdout,
                      f"unexpected damage result {p.returncode}, {p.stderr[-180:]!r}")
            row["crc_rejections"] = len(commands)
        check(not any(counters()["bytes_written"]), "damaged namespace changed")
    return rows


if __name__ == "__main__":
    check(Path("/.dockerenv").exists(), "use the isolated allocator container")
    for seastar in (False, True):
        with tempfile.TemporaryDirectory(dir="/dev/shm") as tmp:
            for result in run(Path(tmp), seastar):
                print(json.dumps(result, sort_keys=True), flush=True)
