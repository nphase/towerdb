# SPDX-License-Identifier: BUSL-1.1
"""Independent replay of the fixed-width, versioned capacity client."""
from collections import Counter
from functools import lru_cache
import random


def generator(seed):
    # Match the single-integer std::mt19937 constructor. Python normally
    # expands an integer as a seed sequence instead.
    state = [seed]
    for i in range(1, 624):
        x = state[-1]
        state.append((1812433253 * (x ^ (x >> 30)) + i) & 0xffffffff)
    rng = random.Random(0)
    rng.setstate((3, (*state, 624), None))
    return rng.getrandbits


def payload(k, version):
    return (k.to_bytes(8, "little")+version.to_bytes(8, "little"))*512


@lru_cache(maxsize=8)
def history(keys, clients, operations, popular, pct):
    if not (0 < clients <= keys <= 4194304 and 0 <= popular < keys and keys % clients == popular % clients == 0
            and (0 < pct < 100 if popular else pct == 0)):
        raise ValueError("invalid versioned capacity schedule")
    latest = [0]*keys
    reads, writes = Counter(), Counter()
    updated = hot = 0
    for i in range(clients):
        rng, cohort = generator(42+i), generator(1042+i)
        for j in range(i, operations, clients):
            frequent = popular and cohort(32) % 100 < pct
            start, count = (0, popular) if frequent else (popular, keys-popular)
            k = start + rng(32) % (count//clients) * clients + i
            if rng(32) % 100 < 85:
                reads[k] += 1
                hot += int(frequent)
                updated += latest[k] != 0
            else:
                latest[k] = j+1
                writes[k] += 1
    return latest, reads, writes, hot, updated
