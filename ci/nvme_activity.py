# SPDX-License-Identifier: BUSL-1.1
"""Check NVMe/TCP target activity across a bounded run on private AIO files."""
from durable_report import check


def queue_activity(cores, opened, closed):
    """Check queue placement independently of the launcher's requested CPU mask."""
    check(cores in (1, 4), "unsupported target CPU budget")
    cpus = [1, 3, 5, 7][:cores]
    per_core = 4 // cores
    check(opened["tick_rate"] == closed["tick_rate"] > 0, "target clock")
    for snapshot in (opened, closed):
        groups = snapshot["groups"]
        check(sorted(g["cpu"] for g in groups) == cpus and
              len({g["name"] for g in groups}) == cores, "missing or overlapping pollers")
        for g in groups:
            check(g["admin_qpairs"] == g["io_qpairs"] == per_core and
                  0 <= g["current_io_qpairs"] <= per_core and
                  0 <= g["current_admin_qpairs"] <= per_core and
                  g["pending_bdev_io"] == 0, "wrong queue placement or outstanding operations")
            if snapshot is opened:
                check(g["current_io_qpairs"] == g["current_admin_qpairs"] == per_core,
                      "inactive queue at open")
        for field in ("num_write_ops", "read_latency_ticks", "write_latency_ticks"):
            check(len(snapshot[field]) == 4 and all(type(n) is int and n >= 0 for n in snapshot[field]),
                  "invalid controller counters")
    check(opened["num_write_ops"] == opened["write_latency_ticks"] == [0]*4, "write before preflight")
    prior = {g["name"]: g for g in opened["groups"]}
    for group in closed["groups"]:
        first = prior.get(group["name"])
        check(first and first["cpu"] == group["cpu"] and
              group["completed_nvme_io"] > first["completed_nvme_io"] > 0,
              "poller migration or inactivity")
    # The AIO devices have already been probed before the NVMe queues
    # connect. Subtract each counter's own baseline to exclude those reads.
    initial = sum(g["completed_nvme_io"] for g in prior.values())
    check(initial <= sum(opened["num_read_ops"]), "unexpected opening commands")

    def change(field):
        delta = [v - u for u, v in zip(opened[field], closed[field])]
        check(len(delta) == 4 and min(delta) > 0, "no target activity on a controller")
        return sum(delta)

    reads, writes = change("num_read_ops"), change("num_write_ops")
    completed = sum(g["completed_nvme_io"] for g in closed["groups"])
    flushes = (completed - initial) - reads - writes
    us = 1e6 / opened["tick_rate"]
    return (reads, writes, flushes, change("read_latency_ticks") * us / reads,
            change("write_latency_ticks") * us / writes)
