# SPDX-License-Identifier: BUSL-1.1
"""Inspect a single unconfirmed SET on an isolated live-capacity trial after restart."""
import re

from live_capacity import owner
from live_schedule import SOCKET_COUNTS, Versions, writes
from powercheck import require, value


# Persist only this synthetic client diagnostic. Other stderr may contain
# command arguments or private paths. Never replay a mutation on timeout.
TIMEOUT = re.compile(
    rb"^latency: benchmark request failed, incomplete results, lane=([0-9]+) seq=([0-9]+)"
    rb" SET TCP (send|receive) timeout no_progress_ns=([0-9]+) max_poll_gap_ns=([0-9]+)"
    rb" unsent_bytes=([0-9]+) expected_bytes_left=([0-9]+) live_id=([0-9]+)"
    rb" owner=([0-9]+) dispatch_ns=([0-9]+)$", re.MULTILINE)


def identify(stderr, state, owners, commands, sockets=20, *, owner_lanes=False):
    match = TIMEOUT.search(stderr)
    if not match:
        return None
    lane, seq, direction, stalled, gap, unsent, expected, key, shard, dispatch = match.groups()
    lane, seq, key, shard = map(int, (lane, seq, key, shard))
    # The client prints a one-based socket ID and the original round.
    # Reconstruct the lane and verify this socket owns the SET even after
    # wrapping a permutation that divides unevenly across socket groups.
    group, original = divmod(lane-1, 20)
    slot = seq * 20 + original
    require(state.done == state.count and sockets in SOCKET_COUNTS and
            1 <= lane <= sockets <= state.count and slot < commands
            and (seq + original) % 20 in (0, 7, 14), "unexpected timed mutation")
    position = writes(original, seq) % (state.count // 20)
    schedule = Versions(state.count, commands, first=state.first, owner_lanes=owners if owner_lanes else 0)
    require(group == schedule.group(original, position, sockets // 20), "wrong timeout socket")
    require(state.first <= key < state.first + state.count
            and owner(key.to_bytes(8, "little"), owners) == shard, "unexpected timeout owner")
    # Every earlier SET on this key used this same serial connection.
    # Other sockets may still have older operations outstanding.
    offset = key - state.first
    require(Versions(state.count, (seq + 1) * 20).version(offset) == slot + 1,
            "timeout ID does not match SET slot")
    previous = Versions(state.count, seq * 20).version(offset) if seq else 0
    require(int(stalled) >= 5_000_000_000 and int(gap) <= int(stalled)
            and (int(unsent) > 0) == (direction == b"send"), "invalid polling timeout")
    return dict(key_id=key, owner=shard, slot=slot, previous_version=previous,
                direction=direction.decode(), no_progress_ns=int(stalled), max_poll_gap_ns=int(gap),
                dispatch_ns=int(dispatch), unsent_bytes=int(unsent), expected_bytes_left=int(expected))


def observe(client, state, request, ttl_ms):
    """Call after waiting out the maximum TTL. No new traffic is allowed."""
    key = request["key_id"]
    binary = key.to_bytes(8, "little")
    data = client.get(binary)
    ttl = client.pttl(binary)

    def expires(version):
        return ttl_ms and version and (version - 1) // 20 % 16 == 0

    current, previous = request["slot"] + 1, request["previous_version"]
    if data is None and ttl == -2 and (expires(current) or expires(previous)):
        return "absent_after_ttl"
    if ttl == -1:
        for version, label in ((current, "attempted"), (previous, "previous")):
            if not expires(version) and data == value(state.seed, key, version + 1):
                return label
    return "unexpected"
