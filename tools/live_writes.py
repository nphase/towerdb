# SPDX-License-Identifier: BUSL-1.1
"""Reconcile full-value client updates with two aggregate TowerDB INFO samples."""

COUNTERS = ("pages_written", "logical_bytes", "commit_generations", "checkpoints",
            "storage_refusals", "key_limit_refusals")


def sample(info, owners):
    if (info.get("durability") != "durable" or info.get("ring") != 1 or
            info.get("shards") != owners):
        raise ValueError("write accounting needs the same durable circular log")
    result = {}
    for key in COUNTERS:
        n = info.get(key)
        if type(n) is not int or not 0 <= n < (1 << 64) - 1:
            raise ValueError(f"missing or invalid INFO counter {key}")
        result[key] = n
    return result


def measure(before, after, result):
    # Only the mixed rounds mutate the data. Include SETs that finished
    # during drain, and exclude the separate read-only phase, if present.
    plan = result["live"]
    rounds, remainder = divmod(plan["commands"], 20)
    sets = 3 * rounds
    if remainder or not sets or result["commands"] - result["deadlines"]["gets"] != sets:
        raise ValueError("inconsistent full-value SET count")
    delta = {key: after[key] - before[key] for key in COUNTERS}
    if min(delta.values()) < 0 or delta["storage_refusals"] or delta["key_limit_refusals"]:
        raise ValueError("counter reset or refusal during write accounting")

    # The circular log counts 20 bytes of framing and an eight-byte ID.
    # Expiry can append one key-only record or discard it while cleaning.
    payload = sets * (8 + 8192)
    extra = delta["logical_bytes"] - payload - 20 * sets
    expired, remainder = divmod(extra, 28)
    timed = 3 * ((rounds + 15) // 16) if plan["ttl_ms"] else 0
    if remainder or not 0 <= expired <= timed:
        raise ValueError("logical writes disagree with SET and expiry schedule")
    pages = delta["pages_written"]
    generations = delta["commit_generations"]
    if (not generations or generations < delta["checkpoints"] or
            (pages - generations) * 4096 < delta["logical_bytes"]):
        raise ValueError("insufficient pages for logical writes and publication")
    return dict(before=before, after=after, delta=delta, sets=sets, expiry_records=expired,
                payload_bytes=payload, engine_bytes=pages * 4096,
                engine_per_payload=pages * 4096 / payload)
