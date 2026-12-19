# SPDX-License-Identifier: BUSL-1.1
"""Check bounds based on SET percentiles against individual client exchanges."""
from heapq import heappush, heapreplace

from durable_report import check
from pcie_tail import pending_limits, set_limits

FIELDS = ("elapsed", "waiting", "before_send", "before_ack")


def pending_measure(limits, worst):
    # Read the actual completions in scheduled order. An earlier tail
    # read can still be outstanding even beyond the guaranteed spacing.
    lanes = [[] for _ in range(20)]
    observed = [dict(distance=r["distance"], k=r["k"], close=0, pending=0) for r in limits]
    for elapsed, neg_slot, _ in sorted(worst, key=lambda e: -e[1]):
        slot = -neg_slot
        due = slot*62500
        earlier = lanes[slot%20]
        for metric, r in zip(observed, limits, strict=True):
            if len(earlier) >= r["k"]:
                prior, finish = earlier[-r["k"]]
                metric["close"] += slot-prior <= r["distance"]*20
                metric["pending"] += finish-due >= r["remaining_ns"]
        earlier.append((slot, due+elapsed))
    return observed


class SetWaits:
    def __init__(self, row):
        self.limits = set_limits(row, optional=True)
        self.depth = pending_limits(row)
        self.total = dict.fromkeys(FIELDS, 0)
        self.previous = [0]*20
        self.last_set = [None]*20
        self.worst = []
        self.count = row["GET"]["samples"]//100
        self.ceiling = row["GET"]["p99_ns"]
        self.observed = [dict.fromkeys(("before_send", "before_ack", "past", "reads"), 0)
                         for _ in range(5)]

    def add(self, slot, write, due, sent, finish):
        lane = slot%20
        previous = self.previous[lane]
        check(previous <= sent and due <= sent <= finish, "overlap on serial client")
        self.previous[lane] = finish
        if write:
            self.last_set[lane] = slot, sent, finish
            return
        before_send = before_ack = 0
        if self.last_set[lane]:
            earlier, start, end = self.last_set[lane]
            before_send, before_ack = max(0, start-due), max(0, end-due)
            k = (slot-earlier)//20
            check(1 <= k <= 6, "unexpected GET position")
            if k <= 5:
                item = self.observed[k-1]
                item["before_send"] += before_send
                item["before_ack"] += before_ack
                item["past"] += before_ack > self.ceiling
                if self.limits:
                    item["reads"] += before_send >= self.limits[k-1]["at_send"]
        sample = finish-due, max(0, previous-due), before_send, before_ack
        for key, value in zip(FIELDS, sample):
            self.total[key] += value
        # Break equal elapsed times by keeping the earlier scheduled slot.
        entry = (sample[0], -slot, sample)
        if len(self.worst) < self.count:
            heappush(self.worst, entry)
        elif entry > self.worst[0]:
            heapreplace(self.worst, entry)

    def summary(self):
        tail = dict.fromkeys(FIELDS, 0)
        for _, _, sample in self.worst:
            for key, value in zip(FIELDS, sample):
                tail[key] += value
        return dict(total=self.total, tail=tail, positions=self.observed,
                    pending=pending_measure(self.depth, self.worst))


def verify_waits(row):
    summary = row["set_waits"]
    full, tail = summary["total"], summary["tail"]
    check(full["elapsed"] == row["GET_SUM"]["elapsed_ns"]
          and full["waiting"] == row["DISPATCH"]["blocked_ns"]
          and all(0 <= tail[k] <= full[k] for k in FIELDS), "different client totals")
    for item in (full, tail, {k: full[k]-tail[k] for k in FIELDS}):
        check(0 <= item["before_send"] <= item["before_ack"] <= item["waiting"] <= item["elapsed"],
              "impossible SET overlap")
    limits = pending_limits(row)
    check(len(limits) == len(summary["pending"]), "missing tail overlap")
    for item, actual in zip(limits, summary["pending"], strict=True):
        check((actual["k"], actual["distance"]) == (item["k"], item["distance"])
              and item["minimum"] <= actual["close"] <= actual["pending"] <= row["GET"]["samples"]//100,
              "impossible pending GET count")
    measured = summary["positions"]
    check(len(measured) == 5, "invalid schedule")
    limits = set_limits(row, optional=True)
    for i, actual in enumerate(measured):
        minimum = limits[i] if limits else dict.fromkeys((*actual, "at_send"), 0)
        check(set(actual) == {"before_send", "before_ack", "past", "reads"}
              and all(type(value) is int and value >= minimum[key] for key, value in actual.items())
              and actual["reads"]*minimum["at_send"] <= actual["before_send"] <= actual["before_ack"]
              and actual["past"]*(row["GET"]["p99_ns"]+1) <= actual["before_ack"],
              "direct measurement violates lower bound")
    for k in ("before_send", "before_ack"):
        check(sum(m[k] for m in measured) <= full[k], "more waiting than measured")
    check(sum(m["past"] for m in measured) <= row["GET"]["samples"]//100, "wrong tail size")


def wait_report(rows):
    print("| Run | Beyond p99 by SET reply, minimum | Observed | "
          "Tail before SET send | Tail during SET | Tail after SET | Tail outside earlier waits |")
    print("|---|---:|---:|---:|---:|---:|---:|")
    for i, row in enumerate(rows, 1):
        verify_waits(row)
        limits = set_limits(row, optional=True)
        minimum = f'{sum(m["past"] for m in limits):,}' if limits else "–"
        observed = sum(m["past"] for m in row["set_waits"]["positions"])
        t = row["set_waits"]["tail"]
        parts = (t["before_send"], t["before_ack"]-t["before_send"],
                 t["waiting"]-t["before_ack"], t["elapsed"]-t["waiting"])
        print(f'| {i} | {minimum} | {observed:,} | ' +
              ' | '.join(f'{v/t["elapsed"]:.3%}' for v in parts) + ' |')
