# SPDX-License-Identifier: BUSL-1.1
"""Validate the failed SSD image inventory without ever opening a controller."""
from copy import deepcopy
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(repo/"ci"))
import pcie_image as p


def reject(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError(f"invalid data accepted by {fn.__name__}")


# Two valid copies of a preloaded value, packed and unaligned. Ignore
# damaged bytes, an older version, an expiring version and a torn tail.
def encode(i,v):
    body = p.encoded(i,v)
    return body+p.CHECKSUM.pack(p.crc32c(body))


a,b = encode(0,0),encode(1,21)
bad = a[:-1]+bytes([a[-1]^1])
raw = b"TDR1"+bad+a+b+a+encode(1,22)+encode(2,1)+a[:-3]+b"TDR1"
start = 4+len(bad)
assert p.locations(raw,[0,21,1]) == {0:[start,start+len(a)+len(b)],1:[start+len(a)]}
assert p.locations(a[:-1],[0]) == {}
assert p.locations(encode(0,21),[0]) == {}
p.check_client(b"META\nVERSIONS k0=0 k1=21\n",[0,21])
for raw in (b"",b"VERSIONS k0=0 k1=22\n",b"VERSIONS k0=0 k1=21\n"*2):
    reject(p.check_client,raw,[0,21])

# The last two pages wrap to the first data page. A valid record
# cannot cross the slice end, even when both pages are in the log.
P,S = p.PAGE,p.SLICE
assert p.inside(S-P,P,32765,2) and p.inside(2*P,P,32765,2)
assert not p.inside(S-P,P+1,32765,2)
assert not p.inside(P,1,32765,2) and not p.inside(2*P,P+1,32765,2)
assert p.inside(3*P+5,P-5,1,1) and not p.inside(3*P+5,P-4,1,1)

row = json.loads(p.SOURCE.read_text())
data = json.loads(p.IMAGE.read_text())
versions = p.expected(row)
reject(p.inspect,b"truncated",row,versions)
stats,missing = p.verify_inventory(row,data,versions)
assert [s["missing"] for s in stats] == [0,3,7,5]
assert [s["outside"] for s in stats] == [0,12,9,14]
assert sum(s["expected"] for s in stats) == 54714
assert sum(s["duplicates"] for s in stats) == 31
assert data["in_image"] == 54699 and len(data["exceptions"]) == 50
assert sum(v == 0 for i,v,positions in data["exceptions"]) == 3
assert all(v > 0 for i,v,positions in data["exceptions"] if not positions)
assert p.timeline(row,missing) == dict(first_ns=59972312500,last_ns=59979812500,span_ns=7500000,
    sets=19,floor_ns=47185920,latest_ns=59049187758,separation_ns=923124742)
reject(p.timeline,row,missing[::-1])
for k in ("region_sha256","digest","in_image"):
    reject(p.verify_inventory,row,dict(data,**{k:0}),versions)
bad = deepcopy(data)
bad["heads"][0][0] += 1
reject(p.verify_inventory,row,bad,versions)
bad = deepcopy(data)
bad["exceptions"][0][1] += 1
reject(p.verify_inventory,row,bad,versions)
bad = deepcopy(data)
bad["exceptions"].append(bad["exceptions"][-1])
reject(p.verify_inventory,row,bad,versions)
bad = deepcopy(data)
i,v,positions = next(e for e in bad["exceptions"] if e[2])
o = positions[0]//S
positions[0] = o*S+(data["heads"][o][0]+2)*P
reject(p.verify_inventory,row,bad,versions)
doc = (repo/"docs"/"ssd-image.md").read_text()
assert "\n".join(p.table(stats)) in doc
assert "\n".join(p.writes(missing)) in doc
print("Verified failed SSD image inventory, final versions, descriptor geometry and burst timing")
