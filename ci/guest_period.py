# SPDX-License-Identifier: BUSL-1.1
"""Predict periodic guest timing gaps from an earlier replay and the pilot."""
# The first unmodified timeline control had 375 peaks in a narrow phase band over eight seconds.
# Phase advanced about 2.2 ms across the 1,940 s to the Linux pilot.
# Freeze a 1.15 ppm correction and a 2 ms window before collecting repeats.
REFERENCE = 1220052854696627  # Linux pilot schedule, monotonic ns
PHASE = 12569000             # pilot spare CPU mean phase in ns
SCALE = 100000000
DRIFT = 115
PERIOD = 64000000
NS = 10**9


def phase(t):
    return (3*((t-PHASE)*SCALE-(t-REFERENCE)*DRIFT)) % (PERIOD*SCALE)


def predicted(t):
    return (phase(t)+3*750000*SCALE) % (PERIOD*SCALE) < 3*2000000*SCALE

# Reuse the minute phase from the earlier independent CPU-only experiment.
# Allow one second either side, including any subsequent catch-up.
MINUTE = 60*NS
BASE = 1172916*NS


def near_minute(t):
    return (t-BASE+NS) % MINUTE < 2*NS


if __name__ == "__main__":
    import argparse
    import guest_accounting
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--count", type=int, default=3)
    args = cli.parse_args()
    guest_accounting.LIMIT = 250000
    guest_accounting.record(BASE, args.count)
