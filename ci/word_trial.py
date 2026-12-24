# SPDX-License-Identifier: BUSL-1.1
"""Move short-tag records to aligned locations, kill the server and replay on the other runtime."""
import json
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import uuid

import dense_span as image
from compact_collision import OPTIONS, trial
from compact_report import FULL, POP, parse, plan
from durable_report import check
from insert_trial import run, progress, LIMIT, OWNERS, STEP
from resume_capacity import kill, serve, target
from spdk_group import command, env
from storage_format import HEADER, PAGE


def probe(transport, row, seastar, cold):
    keys = image.fixture(row["bits"])
    first, second, third, missing = keys
    initial = [b"a"*64, b"b"*64, image.VALUES[2]]
    with serve(1, *OPTIONS, "--word-index", limit=35, transport=transport, seastar=seastar) as (proc, client):
        info = client.info()
        check(info["pages_per_shard"] == row["pages"] and info["index_tag_bits"] == row["bits"]
              and info["index_aligned_tag_bits"] == 16 and info["word_index"] == 1
              and info["index_bytes_per_shard"] == 320 and client.dbsize() == (3 if cold else 0),
              "invalid layout")

        def costs(values, expected):
            reads = []
            for key, value in zip(keys, [*values, None], strict=True):
                before = client.info()["nvme_read_commands"]
                check(client.get(key) == value, "alias mismatch")
                reads.append(client.info()["nvme_read_commands"] - before)
            check(reads == expected, f"unexpected alias reads {reads}")
            return reads
        if not cold:
            check(client.msetnx(dict(zip(keys[:3], initial, strict=True))), "initial packed batch")
            row["packed"] = costs(initial, [1,1,2,2])
            check(not client.msetnx({missing:b"outside", second:b"replace"}), "conflict")
            check(client.get(second) == initial[1] and client.get(missing) is None, "partial command")
            check(client.set(second, image.VALUES[1]), "move to aligned address")
            check(client.set(first, image.VALUES[0]), "wrap")
        row["cold" if cold else "moved"] = costs(image.VALUES, [1,1,1,1])
        info = client.info()
        check(info["commit_generations"] == 4 and info["ring_gap_pages"] == row["gap"]
              and info["ring_wraps"] == int(not cold), "bad publication")
        kill(proc)


def inspect(path, row):
    keys = image.fixture(row["bits"])
    pages, gap = row["pages"], row["gap"]
    def record(key, value):
        return image.seal(HEADER.pack(b"TDR1", len(key), len(value), 0) + key + value)
    with path.open("rb") as disk:
        check(disk.read(2*PAGE) == image.descriptor(pages,gap,4) + image.descriptor(pages,gap,3),
              "descriptor mismatch")
        original = record(keys[0],b"a"*64) + record(keys[1],b"b"*64) + record(keys[2],image.VALUES[2])
        for pos, data in ((pages-6-gap, original), (pages-3-gap, record(keys[1],image.VALUES[1])),
                          (2, record(keys[0],image.VALUES[0]))):
            disk.seek(pos*PAGE)
            check(disk.read(3*PAGE) == data.ljust(3*PAGE, b"\0"), "extent mismatch")
        check(0 < path.stat().st_blocks * 512 < 1024*1024, "expected sparse image")


def spans(root, runtime):
    sizes = plan(parse(FULL.read_text())["bins"],64,word=True)
    rows = []
    images = {}
    for i,bits in enumerate((8,10,12,14)):
        pages = sizes["pages"] if bits == 8 else (1 << (41-bits))+1
        path = root/f"disk{i}"
        gap = (i+int(runtime))%3
        images[path] = uuid.uuid4()
        image.create(path,pages,gap)
        rows.append(dict(seastar=runtime, bits=bits, pages=pages, gap=gap))
    for cold in (False,True):
        with target(root,images,int(cold)) as samples:
            for i,row in enumerate(rows):
                if cold:
                    for flag in ("--word-index","--dense-index"):
                        result = subprocess.check_output(image.verify_command(i,flag), timeout=20)
                        check(b"format=TOWERR02 generation=4 " in result and
                              result.rstrip().endswith(b"indexed=3"), "bad offline index")
                probe(image.route(i),row,runtime ^ cold,cold)
            for row,n in zip(rows,samples()["bytes_written"],strict=True):
                check(n == (0 if cold else 12*PAGE), "unexpected target writes")
                row["cold_bytes" if cold else "warm_bytes"] = n
        for path,row in zip(images,rows,strict=True):
            inspect(path,row)
    for path,row in zip(images,rows,strict=True):
        row["fault"] = image.damage(path,row["pages"],row["gap"])
    with target(root,images,"fault") as samples:
        for i,row in enumerate(rows):
            cmds = [image.verify_command(i,f) for f in ("--word-index","--dense-index")]
            cmds.append(command(1,*OPTIONS,"--word-index",limit=35,transport=image.route(i),seastar=not runtime))
            for cmd in cmds:
                p = subprocess.run(cmd,env=env,capture_output=True,timeout=20)
                check(p.returncode > 0 and b"record CRC32C" in p.stderr and not p.stdout, "corrupt image accepted")
            row["rejected"] = len(cmds)
        check(not any(samples()["bytes_written"]), "damaged namespace changed")
    return rows


def main(folder):
    check(Path("/.dockerenv").exists(), "run in the allocator image")
    with (folder/"spans.jsonl").open("x") as out:
        for runtime in (False,True):
            with tempfile.TemporaryDirectory(dir="/dev/shm") as name:
                for row in spans(Path(name),runtime):
                    print(json.dumps(row,sort_keys=True),file=out,flush=True)
    with (folder/"collisions.jsonl").open("x") as out:
        for runtime in (False,True):
            for word in (False,True):
                with tempfile.TemporaryDirectory() as name:
                    row = trial(Path(name),runtime,word,word=True)
                    row["word"] = row.pop("compact")
                    print(json.dumps(row,sort_keys=True),file=out,flush=True)
    state = progress.Progress(LIMIT-POP, POP, STEP, secrets.token_bytes(32))
    scan = parse(subprocess.check_output(["./route_counts",str(state.first),str(POP),"4"]))
    layout = plan(scan["bins"], OWNERS,word=True)
    with (folder/"live.jsonl").open("x") as out:
        for indexes in (("word","dense"),("dense","word")):
            with tempfile.TemporaryDirectory() as name:
                row = run(Path(name),"MSETNX",state,layout["counts"],combine=True,check_misses=True,
                          pages=layout["pages"],pollers=1,indexes=indexes)
                print(json.dumps(row,sort_keys=True),file=out,flush=True)


if __name__ == "__main__":
    main(Path(sys.argv[1]))
