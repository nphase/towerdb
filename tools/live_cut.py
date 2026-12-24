# SPDX-License-Identifier: BUSL-1.1
"""Recover the verified prefix and at most one unresolved SET per live socket."""
import hashlib

from live_schedule import POLL_POLICIES, SOCKET_COUNTS, Versions, writes
from stream_check import check, check_send_policy, fields, key_id
from cycle_ledger import shard


def classify(actual, previous, attempted):
    """Classify only an unresolved SET, after its final possible TTL."""
    if previous is None and attempted is None and actual is None:
        return "indistinguishable"
    if actual == previous:
        return "previous"
    if actual == attempted:
        return "attempted"
    return None


def prefixes(plan, rows, windows):
    """Reconcile the worker totals independently of the C++ value generator."""
    sockets = plan["clients"]
    rate, seconds = plan["rate"], plan["seconds"]
    pause = plan.get("read_seconds", 0)
    rounds = rate * seconds // 20
    gap = rate * pause // 20
    half = (rounds - gap) // 2
    schedule = Versions.from_header(plan, (rounds - gap) * 20)
    prefix, pending = [], {}
    by_owner = [dict(pending_gets=0, pending_sets=0, refusals=0) for _ in range(plan["preload_owners"])]
    refused = []
    reasons = {1: "inbox_full", 2: "shard_queue_full", 3: "storage_full"}
    replies = acked = unresolved = 0
    check(len(rows) == sockets, "incomplete interruption")
    for socket, row in enumerate(rows):
        group, lane = divmod(socket, 20)
        r, n, a = row["round"], row["replies"], row["sets"]
        busy = row["pending"]
        refusal = row.get("refusal")
        check(row.keys() - {"refusal"} == {"lane", "round", "replies", "sets", "pending", "attempted"}
              and ("refusal" not in row or (refusal in reasons and not busy))
              and row["lane"] == socket and busy in (0, 1)
              and windows * rate // 20 <= r <= rounds - busy - int(bool(refusal)) and a <= n <= r
              and (sockets > 20 or n == r), "invalid interruption counters")
        # During a read-only interval, every socket's mixed schedule is frozen.
        reading = half <= r < half + gap
        logical = r - min(gap, max(r - half, 0))
        position = writes(lane, logical)
        prefix.append(position)
        writing = not reading and (logical + lane) % 20 in (0, 7, 14)
        version = logical * 20 + lane + 1 if busy and writing else 0
        check(row["attempted"] == version, "invalid unresolved SET version")
        if r < rounds:
            # ReadInterval draws from beyond the mixed schedule during
            # the pause, then resumes at the original mixed slot.
            draw = r + half if reading else logical
            ordinal = position % schedule.width if writing else key_id(20 * draw + lane, plan["keys"]) // 20
            check(schedule.group(lane, ordinal, sockets // 20) == group, "wrong socket at interruption")
            if busy or refusal:
                offset = (schedule.stride * ordinal + lane * 31337) % schedule.width * 20 + lane
                key = (plan["live_first"] + offset).to_bytes(8, "little")
                owner = by_owner[shard(key, len(by_owner))]
                if refusal:
                    owner["refusals"] += 1
                elif version:
                    owner["pending_sets"] += 1
                    check(offset not in pending, "duplicate unresolved SET")
                    pending[offset] = version
                else:
                    owner["pending_gets"] += 1
        if refusal:
            check(writing or refusal != 3, "storage refusal on GET")
            refused.append(dict(socket=socket, slot=r * 20 + lane, operation="SET" if writing else "GET",
                                reason=reasons[refusal]))
        unresolved += busy
        replies += n
        acked += a
    check(schedule.confirmed_counts(prefix) == [r["sets"] for r in rows],
          "interrupted SET count contradicts schedule")
    check((unresolved or refused) and windows * rate <= replies < rate * seconds and acked,
          "no interrupted work or no acknowledged SETs")
    # Only a verified success releases a ticket. A refusal stops this
    # worker with its ticket held but has no uncertain write outcome.
    if "owner_window" in plan:
        check(all(sum(row.values()) <= plan["owner_window"] for row in by_owner),
              "interruption exceeds owner window")
    return dict(prefix=prefix, pending=pending, by_owner=by_owner, acknowledged_sets=acked, replies=replies,
                unresolved_commands=unresolved, complete_seconds=windows,
                **({"refusals": refused} if refused else {}))


def inspect(log, state, owners, *, sealing=None):
    """Seal only after the live client's dedicated nonzero exit. Verify on every reopen."""
    return _inspect(log, state.first, state.count, owners, hashlib.sha256(state.seed).digest(), sealing)


def archived(log, live):
    """Recheck a published transcript without the private value seed or permission to seal."""
    fingerprint = bytes.fromhex(live["seed_sha256"])
    check(len(fingerprint) == 32, "invalid archived fingerprint")
    return _inspect(log, live["first"], live["count"], live["owners"], fingerprint, None)


def _inspect(log, first, count, owners, fingerprint, sealing):
    digest = hashlib.sha256()

    def line():
        data = log.readline(4096)
        check(data.endswith(b"\n"), "missing or truncated interruption record")
        digest.update(data)
        return data.decode("ascii").split()

    p = fields(line())
    check_send_policy(p)
    sockets, rate, seconds = p["clients"], p["rate"], p["seconds"]
    gap = p.get("read_seconds", 0)
    check(p["keys"] == p["write_keys"] == count and p["live_first"] == first
          and p["preload_owners"] == owners and p["capacity"] == p["windows"] == p["verify_preload"] == 1
          and p.get("paired_pttl", 1) == 1
          and p["max_value_bytes"] == 8192 and p["max_key_bytes"] == 8 and p["stream_slots"] == 16384
          and sockets in SOCKET_COUNTS and sockets <= count
          and (p.get("key_lanes") == 20 if sockets > 20 else "key_lanes" not in p)
          and p["live_format"] == (4 if gap else 5 if "owner_lanes" in p else 3 if sockets > 20 else 2)
          and 20 <= rate <= 10_000_000 and rate % 20 == 0 and 1 <= seconds <= 604800
          and 0 <= p["churn_ms"] <= 60000 and 1 <= p["poll_workers"] <= 20
          and ("read_seconds" not in p or (sockets == 20 and 0 < gap < seconds and (seconds-gap) % 2 == 0)),
          "invalid interrupted live plan")
    if sealing is not None:
        check(("paired_pttl" in p) == getattr(sealing, "paired_pttl", False), "unexpected interrupted preflight")
        check(("owner_lanes" in p) == getattr(sealing, "owner_lanes", False), "wrong interrupted owner lanes")
        check(p.get("owner_window") == getattr(sealing, "owner_window", None), "unexpected interrupted window")
        check(("due_sends" in p) == sealing.due_sends, "unexpected interrupted send priority")
        policy = getattr(sealing, "poll_policy", None)
        check(p.get("poll_policy") == (POLL_POLICIES.index(policy) + 1 if policy else None),
              "unexpected interrupted poll policy")
        check((rate, seconds, p["churn_ms"], sockets, gap) ==
              (sealing.rate, sealing.seconds, sealing.ttl_ms, sealing.sockets or 20, sealing.read_seconds or 0),
              "unexpected interrupted schedule")
    name, *parts = line()
    preload = fields(parts)
    check(name == "PRELOAD" and preload["elapsed_ns"] and
          (count + 6)//7 <= preload["groups"] <= min(count, (count + 48*owners)//7),
          "missing verified preload")
    if gap:
        name, start = line()
        check(name == "SCHEDULE_NS" and start.isdecimal() and int(start) > 0, "missing start")
    windows = 0
    half = (seconds - gap) // 2
    name, *parts = line()
    while name == "WINDOW":
        w = fields(parts)
        windows += 1
        sets = 0 if half < windows <= half + gap else rate * 3 // 20
        check(w["second"] == windows < seconds and w["refused"] == 0 and w["sets"] == sets
              and w["gets"] == rate - sets, "invalid window before interruption")
        if gap and windows in (half, half + gap):
            name, *parts = line()
            check(name == "PHASE" and fields(parts)["index"] == (1 if windows == half else 2),
                  "missing phase before interruption")
        name, *parts = line()
    rows = []
    for _ in range(sockets):
        check(name == "INTERRUPTED", "missing interruption record")
        rows.append(fields(parts))
        name, *parts = line()
    check(name == "INTERRUPTED_END" and fields(parts) == {
        f"seed{i}": int.from_bytes(fingerprint[i*8:i*8+8], "little") for i in range(4)
    }, "interruption does not match this journal")
    cut = prefixes(p, rows, windows)
    seal = f"CUT_SHA256 {digest.hexdigest()}\n".encode("ascii")
    if sealing is not None:
        check(not log.read(1), "trailing interruption data")
        log.seek(0, 2)
        log.write(seal)
    else:
        check(log.read(len(seal)+1) == seal, "invalid interruption checksum")
    plan = dict(first=first, count=count, owners=owners, ttl_ms=p["churn_ms"],
                commands=rate*(seconds-gap), format=p["live_format"], sockets=sockets,
                rate=rate, read_seconds=gap, seed_sha256=fingerprint.hex())
    if "owner_window" in p:
        plan["owner_window"] = p["owner_window"]
    if "poll_policy" in p:
        plan["poll_policy"] = p["poll_policy"]
    if "paired_pttl" in p:
        plan["paired_pttl"] = True
    return dict(live=plan, interrupted=cut, complete=False, witness_sha256=digest.hexdigest())
