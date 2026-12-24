# SPDX-License-Identifier: BUSL-1.1
"""Verify the mixed capacity run against its log and independent page count."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/"ci"))
from packed_capacity import audit,report

with redirect_stdout(StringIO()) as tables:
    original,expected,log = report(sys.argv[1])
doc = (root/"docs/packed-capacity.md").read_text()
parts = tables.getvalue().strip().split("\n\n")
assert len(parts)==7 and all(t in doc for t in parts)

for section,field,change in (
    ("verified","checked",-1),("verified","persistent",1),("verified","get_p99_ns",1),
    ("open_io","bytes_written",4096),("open_io","num_read_ops",-10000),
    ("final_io","num_read_ops",-1),("final_io","bytes_written",4096),("load_io","bytes_written",-4096),
    ("replay","windows",1),("replay","peak",-1),("replay","pages",-1),
    ("loaded","ring_retired_pages",1),("loaded","commit_generations",-1),("reopened","keys",-1)
):
    bad = deepcopy(original)
    if section.endswith("_io"):
        bad[section][field][0] += change
    elif section=="verified":
        bad[section][field] += change
    else:
        bad[section][0][field] += change
    try:
        audit(bad,expected,log)
    except ValueError:
        continue
    raise AssertionError(f"accepted invalid {section} {field}")
