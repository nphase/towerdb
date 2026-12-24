# SPDX-License-Identifier: BUSL-1.1
"""Compare the native owner queue with bounded reads during maintenance."""
import argparse
from contextlib import ExitStack
from dataclasses import dataclass
import os
from pathlib import Path
import shutil
import sys
import tempfile

from desktop_path import ROOT, digest
from durable_report import check
from owner_watch import HISTORY, SECOND, STRIDE, recorder, sealed_recording

# Each half has one plain and one recorded pair. Reverse the second
# half to expose drift between neighboring runs in either order.
ORDER = ((False,False), (True,False), (True,True), (False,True))
ORDER = ORDER + ORDER[::-1]
FLAGS = ("resume_gets","commit_gets","queued_commit_gets","independent_gets","maintenance_gets")
COUNTERS = ("resumed_gets","before_clean_gets","queued_commit_gets","independent_checks",
            "independent_gets","maintenance_checks","maintenance_gets")
SPACE = ("nvme_shard_pages","nvme_set_members","scale_reclaim","pace_groups","reclaim_headroom",
         "reclaim_pause_us","reclaim_idle_ms","pace_reclaim","reclaim_duty_pct","wide_reclaim",
         "reuse_reclaim_reads","yield_reclaim")


def counts(fd, i):
    # Watch and --nvme-stats are exclusive. Use every occupied bin
    # including the two partial seconds and the preload on recorded runs.
    size = HISTORY*SECOND.size
    raw = os.pread(fd,size,4*STRIDE+i*size)
    check(len(raw) == size, "short owner timeline")
    rows = [row for row in SECOND.iter_unpack(raw) if row[0]]
    check(rows and max(r[0] for r in rows)-min(r[0] for r in rows) < HISTORY-1, "timeline wrapped")
    return dict(nvme_read_commands=sum(r[1] for r in rows), nvme_flush_commands=sum(r[9] for r in rows))


def save(fd, file):
    size = os.fstat(fd).st_size
    with file.open("xb") as out:
        for offset in range(0,size,1<<20):
            out.write(os.pread(fd,1<<20,offset))
        check(size == out.tell(), "short trace")


@dataclass
class Queue:
    advance: bool
    watched: bool
    owner: int = -1
    requests: int = -1
    priority: bool | None = None
    stream: bool = False
    pulse: bool = False

    def configure(self, options, cmd, opts):
        if self.stream:
            check(not self.watched, "stream cannot retain a full trace")
            cmd[cmd.index("--windows")] = "--windows-stream"
            if self.pulse:
                cmd[cmd.index("10,11")] = "7,10,11"
                tls = cmd.index("--tls")
                cmd[tls:tls] = ["--watch-cpu","7"]
        if self.priority:
            options.append("--yield-reclaim")
        if self.advance:
            options.extend(["--resume-gets","maintenance"])
        if not self.watched:
            return opts
        options.remove("--nvme-stats")
        cmd.insert(cmd.index("--versioned-capacity"),"--trace-requests")
        cmd[cmd.index("--windows")] = "--windows-gaps"
        return dict(opts, expiry_watch=True, request_fd=self.requests, watch_fd=self.owner)

    def finish(self, info, result, root, folder):
        result.update(place="linux", client_binary=digest(Path("latency")),
                      server_binary=digest(Path("towerd_expiry" if self.watched else "towerd")),
                      settings={k:info[k] for k in FLAGS+("probe_scan","queued_probe_gets")},
                      recorded=int(self.watched))
        if self.stream:
            result["client_sha256"] = digest(folder/"client")
        result["advanced"] = [{k:info.get(f"reactor_{i}_ring_{k}",0) for k in COUNTERS}
                              for i in range(4)]
        if self.priority is not None:
            result["space"] = {k:info[k] for k in SPACE}
            keys = ("min_free_pages","extra_slices","early_slices","limit_hits","paced_groups")
            if self.priority:
                keys += ("reclaim_yields",)
            result["cleaning"] = [{k:info[f"reactor_{i}_ring_{k}"] for k in keys} for i in range(4)]
        if self.watched:
            save(self.requests,folder/"server")
            save(self.owner,folder/"watch")
            shutil.copyfile(root/"client",folder/"raw")
            for i in range(4):
                result["owners"][i].update(counts(self.owner,i))


def launch(out, pilot, priority=False, stream=False, pulse=False):
    sys.path[1:1] = [str(ROOT/"tests"), str(ROOT/"tools")]
    os.environ["PATH"] = "/opt/spdk/scripts:"+os.environ["PATH"]
    from protect_group import run
    from versioned_report import ROW, RATE
    up = [f.parent.name for f in Path("/sys/class/net").glob("*/flags") if int(f.read_text(),16)&1]
    check(Path("/.dockerenv").is_file() and up == ["lo"],
          "use the isolated Linux container with no network")
    os.sched_setaffinity(0,{9})
    out.mkdir(mode=0o700)
    stream = stream or pulse
    seconds = 5 if pilot else 270 if stream else 60
    name = "pulse" if pulse else "stream" if stream else "priority" if priority else "queue"
    order = ORDER[:1] if stream else ORDER[2:3] if pilot else ORDER
    for i, (enabled, watched) in enumerate(order,1):
        folder = out/f"protect-{name}-{i}"
        with ExitStack() as stack:
            root = Path(stack.enter_context(tempfile.TemporaryDirectory(dir="/dev/shm")))
            if stream or priority:
                profile = Queue(True,watched,priority=enabled,stream=stream,pulse=pulse)
            else:
                profile = Queue(enabled,watched)
            if watched:
                profile.owner = stack.enter_context(recorder(4,timing=True))
                profile.requests = stack.enter_context(sealed_recording(RATE*seconds*ROW.size))
            run(root,folder,True,seconds,queue=profile)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out",type=Path)
    parser.add_argument("--pilot",action="store_true")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--priority",action="store_true",
                      help="keep independent reads enabled and vary --yield-reclaim")
    mode.add_argument("--stream",action="store_true",
                      help="check a 270-second version stream against a cold reopen")
    mode.add_argument("--pulse",action="store_true",
                      help="repeat the full-width stream with an independent clock observer")
    args = parser.parse_args()
    launch(args.out,args.pilot,args.priority,args.stream,args.pulse)
