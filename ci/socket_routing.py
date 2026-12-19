# SPDX-License-Identifier: BUSL-1.1
"""Cross-check owner-aware connection counts against the serial lane schedule."""
from durable_report import check

MODES = ("single", "mixed", "local", "next")


def routing(plan, counters):
    mode, owners = plan["owner_sockets"], plan.get("preload_owners", 0)
    check(mode in range(1, len(MODES)+1) and 2 <= owners <= 511//20
          and plan["clients"] == 20 and plan.get("sockets") == (20 if mode == 1 else 20*owners)
          and "watch_cpu" not in plan and "key_lanes" not in plan, "invalid owner socket plan")
    expected = {"gets", "sets"} | {f"to{i}" for i in range(owners)}
    if mode == 1:
        expected.update(f"lane{i}" for i in range(20))
    check(counters.keys() == expected and all(type(v) is int and v >= 0 for v in counters.values()),
          "missing or invalid route counters")
    commands = plan["seconds"] * plan["rate"]
    reads, writes = counters["gets"], counters["sets"]
    check(reads <= commands * 17//20 and writes <= commands * 3//20 and
          reads+writes == sum(counters[f"to{i}"] for i in range(owners)), "forwarding totals")
    if mode == 1:
        check(all(counters[f"lane{i}"] < owners for i in range(20)), "invalid lane owner")
    else:
        # The mixed offset repeats after one rotation of all 20x20
        # operation blocks. This stays bounded for a week-long run.
        cycles, tail = divmod(commands, owners*400)
        counts = [0, 0]
        for slot in range(owners*400):
            lane, phase = slot%20, slot//20
            if mode == 4 or (mode == 2 and (lane+phase//20) % owners):
                counts[(lane+phase)%20 in (0, 7, 14)] += cycles + (slot < tail)
        check([reads, writes] == counts, "wrong local or forwarded operation counts")
    return dict(mode=MODES[mode-1], sockets=plan["sockets"], forwarded=counters)
