# SPDX-License-Identifier: BUSL-1.1
"""Check clock independence and strict recovery of selected live requests."""
import gzip
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
import client_placement
from live_pair import REQUEST, Server, join, read_data, stages, verify
from live_pair_report import SSD_FLOOR, TARGET_NS, report, tables


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent evidence")


folder = root/"docs/results/reclaim-reads/live-pair"
direct = report(folder, "GF")
assert [t["counts"][TARGET_NS]["late"] for t in direct] == [2433, 8604]
assert direct[1]["counts"][SSD_FLOOR] == dict(late=194, wait=79, own=41, server=14, data=4,
                                             set_head=0, get_head=194, clipped=0)
assert direct[1]["peak"]["elapsed"] == 68773296 and direct[1]["peak"]["commands"] == 5
burst = direct[1]["overlap"]
assert burst["ns"] == 45588834 and burst["owners"] == [5, 5, 6, 4]
assert direct[1]["long_queues"] == 67 and (burst["direct"], burst["later"]) == (20, 78)
assert [v % 20 for v in burst["slots"]] == list(range(20))
loopback = report(folder.with_name("live-pair-loopback"), "GF")
assert [t["counts"][TARGET_NS]["late"] for t in loopback] == [7995, 2804]
assert all(t["overlap"] is None for t in [direct[0], *loopback])
doc = (root/"docs/live-pair.md").read_text()
for result in (direct, loopback):
    assert "\n".join(tables(result)) in doc

path = folder/"1-G"
stream = verify(path/"stream.txt")
n = stream["capture"]["rows"]
client = read_data(path/"stream.txt", n)
server = gzip.decompress((path/"requests.bin.gz").read_bytes())
expected = json.loads((path/"verified.json").read_text())["paired"]
rows = [Server(*r) for r in REQUEST.iter_unpack(server)]
assert len(rows) == 18000 and sum(s.op == 2 for s in rows) == 900
assert join(client, server, stream) == expected
# Switch the server to a clock with an unrelated epoch and reverse the
# admission order. The raw hash must change but every duration must match.
moved = b"".join(REQUEST.pack(*s[:5], *(x + 10**17 if x else 0 for x in s[5:])) for s in reversed(rows))
result = join(client, moved, stream)
assert result["owner_sha256"] != expected["owner_sha256"]
assert dict(result, owner_sha256=expected["owner_sha256"]) == expected
reject(join, client[1:] + client[:1], server, stream)
reject(join, client, server[:-1], stream)
reject(join, client, server[REQUEST.size:] + server[-REQUEST.size:], stream)
s = rows[0]
for changed in (s._replace(owner=(s.owner+1) % 4), s._replace(seq=0), s._replace(lane=0),
                s._replace(op=3), s._replace(sent=s.ready-1)):
    reject(join, client, REQUEST.pack(*changed) + server[REQUEST.size:], stream)
write = next(r for r in rows if r.op == 2)
reject(stages, write._replace(flush=write.data-1))
reject(stages, write._replace(descriptor=0))
forwarded = next(r for r in rows if r.origin != r.owner)
reject(stages, forwarded._replace(received=0))

# CPU numbers may overlap between kernels. A loopback trace cannot be
# passed off as a different machine by supplying a second CPU list.
same = dict(server="a"*64, client="a"*64)
other = dict(server="a"*64, client="b"*64)
placement = json.loads((path/"verified.json").read_text())["placement"]
remote = dict(placement, client_topology=[[i, 0, i//2] for i in range(8)], client=[2, 4, 6])
assert client_placement.verify(remote, "G") == [2, 4, 6]
reject(client_placement.verify, dict(remote, client=[2, 4, 5]), "G")
reject(client_placement.dedicated, remote["client_topology"][:4])
for p, kernels in ((remote, other), (placement, same)):
    client_placement.verify_hosts(dict(placement=p, kernels=kernels), "GF")
for row in (dict(placement=remote), dict(placement=remote, kernels=same),
            dict(placement=placement, kernels=other),
            dict(placement=placement, kernels=dict(server="z"*64, client="z"*64))):
    reject(client_placement.verify_hosts, row, "GF")
