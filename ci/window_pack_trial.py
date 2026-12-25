# SPDX-License-Identifier: BUSL-1.1
"""Compare ordered and repacked slices at the first automatic cleanup."""
import json
import os
from pathlib import Path
import sys
import tempfile

from desktop_path import ROOT
from durable_report import check
from page_lap_trial import NAMES, PAGES, cross_read


def run(root,seastar,window,spill):
    # Six large and six small records leave three extra pages in
    # order. Spills leave room on their first page for one header.
    sizes = ([8193,8193,4080,4080,2600,2600,1496,1496] if spill else [2600]*6+[1496]*6)
    check(sum((n+4095)//4096 for n in sizes)==12,"wrong input window")
    keys = PAGES-12+len(sizes)

    def payload(i):
        n = sizes[i] if i<len(sizes) else 3000
        return bytes([i%256])*(n-256-20)

    options = ["--ring","--word-index","--work-budgets","--nvme-stats","--async-reclaim",
               "--coalesce-reclaim","--coalesce-reclaim-reads","--reuse-reclaim-reads","--reclaim-by-page",
               "--pack-reclaim-window" if window else "--pack-reclaim-records"]
    names = [*NAMES,"ring_page_extended_commits","ring_page_extra_extents","pack_reclaim_window",
             "pack_reclaim_records","ring_packed_pages_saved"]
    if window:
        names.extend(["ring_repacked_windows","ring_window_pages_saved"])
    row = cross_read(root,seastar,keys,payload,options,names,lambda info:info["ring_async_commits"]>=1)
    return dict(row,window=window,spill=spill)


if __name__=="__main__":
    sys.path[1:1] = [str(ROOT/"tests"),str(ROOT/"tools")]
    active = [p.parent.name for p in Path("/sys/class/net").glob("*/flags") if int(p.read_text(),16)&1]
    check(Path("/.dockerenv").is_file() and active==["lo"],"requires isolated Linux container")
    os.environ["PATH"] = "/opt/spdk/scripts:"+os.environ["PATH"]
    for spill in (False,True):
        for seastar in (False,True):
            for window in (False,True):
                with tempfile.TemporaryDirectory(dir="/dev/shm") as folder:
                    print(json.dumps(run(Path(folder),seastar,window,spill),sort_keys=True),flush=True)
