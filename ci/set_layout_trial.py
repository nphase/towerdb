# SPDX-License-Identifier: BUSL-1.1
"""Restore matching logical images into disposable ordinary and rotated controller sets."""
from contextlib import nullcontext
import json
import os
import subprocess
import sys
import uuid

from durable_report import check
from owner_watch import recorder
from resume_capacity import LOADER, target


def recording(enabled):
    return recorder(4, timing=True, publications=True) if enabled else nullcontext(None)


def snapshot(action, source, destination, limit):
    cmd = [sys.executable, "-B", LOADER.with_name("snapshot.py"), action, source, destination,
           "--towerctl", "./towerctl", "--keys", str(limit), "--shards", "4"]
    if action == "restore-set":
        cmd.extend(["--expect-serial", "TOWER0001,TOWER0002,TOWER0003,TOWER0004"])
    subprocess.run(cmd, check=True, timeout=600)


class Replacements:
    def __init__(self, root, images, options, pages):
        self.root, self.options, self.pages = root, options, pages
        self.backup = root/"seed"
        self.original = options["nvme_set"].read_text().splitlines()
        with target(root, images, "seed") as counters:
            snapshot("backup-set", options["nvme_set"], self.backup, options["limit"])
            check(not any(counters()["bytes_written"]), "backup modified source")
        self.manifest = (self.backup/"data/manifest.json").read_bytes()
        self.files = json.loads(self.manifest)["files"]
        self.hashes = [item["sha256"] for item in self.files]

    def install(self, folder, trial, mode):
        check(mode in ("O", "R"), "unknown set comparison")
        reserved = 512 if mode == "R" else 0
        kind = "tcp-rotate512" if reserved else "tcp"
        name = uuid.uuid4().hex
        layout = folder/"replacement.set"
        layout.write_text("\n".join([f"{kind} {name} 4 4", *self.original[1:]])+"\n")
        images = {folder/f"disk{i}": uuid.uuid4() for i in range(4)}
        for path in images:
            with path.open("xb") as f:
                os.posix_fallocate(f.fileno(), 0, (self.pages + reserved)*4096)
        with target(self.root, images, f"install-{trial}") as counters:
            snapshot("restore-set", self.backup, layout, self.options["limit"])
            written = counters()["bytes_written"]
            check(all(written), "missing initial installation")
            snapshot("backup-set", layout, folder/"check", self.options["limit"])
            check(counters()["bytes_written"] == written, "verification wrote to replacement")
        check((folder/"check/data/manifest.json").read_bytes() == self.manifest, "logical images differ")
        self.options["nvme_set"] = layout
        return images, dict(id=name, members=[v.hex for v in images.values()], reserved=reserved,
                            files=self.files, installed=written)


def geometry(info):
    result = {k: info[k] for k in ("nvme_set_members", "nvme_namespace_pages",
                                   "nvme_set_pages", "nvme_shard_pages")}
    result["reserved"] = info.get("nvme_rotated_pages_per_owner", 0)
    return result
