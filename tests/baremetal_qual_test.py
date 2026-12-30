# SPDX-License-Identifier: BUSL-1.1
"""Deterministic unit tests for the M12 bare-metal PLP ledger and 72-hour wear gate evaluators."""
from pathlib import Path
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))
from baremetal_qual import (
    AckLedger,
    evaluate_plp_gate,
    evaluate_wear_gate,
    payload_for,
    replay_ledger,
)


def test_plp_ledger_and_gate():
    with tempfile.TemporaryDirectory() as tmp:
        lp = Path(tmp) / "ledger.jsonl"
        led = AckLedger(lp)
        # Key 0: acked persistent v1, then in-flight v2 at power cut
        led.record("intent", 0, 1, 0)
        led.record("ack", 0, 1, 0)
        led.record("intent", 0, 2, 0)
        # Key 1: acked persistent v1
        led.record("intent", 1, 1, 0)
        led.record("ack", 1, 1, 0)
        # Key 2: acked expiring v1
        led.record("intent", 2, 1, 100)
        led.record("ack", 2, 1, 100)
        # Key 3: never acked (only intent v1)
        led.record("intent", 3, 1, 0)
        led.close()

        acked, inflight = replay_ledger(lp)
        assert set(acked.keys()) == {0, 1, 2}
        assert inflight == {0: {2}, 3: {1}}

        # Clean post-power-cut observation: key 0 committed v2, key 1 has v1, key 2 expired, key 3 absent
        obs_ok = {
            0: (payload_for(0, 2), -1),
            1: (payload_for(1, 1), -1),
            2: (None, -2),
            3: (None, -2),
        }
        rep = evaluate_plp_gate(
            acked, inflight, obs_ok, read_only_flag=1, pages_written_before=500, pages_written_after=500
        )
        assert rep["passed"], rep
        assert rep["verified_acked"] == 3 and rep["verified_inflight_committed"] == 1
        assert rep["expired_absent"] == 1 and rep["cold_writes"] == 0

        # Lost acknowledged persistent key MUST FAIL
        obs_lost = obs_ok | {1: (None, -2)}
        bad = evaluate_plp_gate(
            acked, inflight, obs_lost, read_only_flag=1, pages_written_before=500, pages_written_after=500
        )
        assert not bad["passed"] and any("LOST ACKNOWLEDGED KEY 1" in e for e in bad["errors"]), bad

        # Torn/corrupt bytes MUST FAIL
        obs_torn = obs_ok | {1: (b"corrupt", -1)}
        bad2 = evaluate_plp_gate(
            acked, inflight, obs_torn, read_only_flag=1, pages_written_before=500, pages_written_after=500
        )
        assert not bad2["passed"] and any("CORRUPT" in e for e in bad2["errors"]), bad2

        # Cold scan writing pages MUST FAIL
        bad3 = evaluate_plp_gate(
            acked, inflight, obs_ok, read_only_flag=1, pages_written_before=500, pages_written_after=501
        )
        assert not bad3["passed"] and any("wrote pages" in e for e in bad3["errors"]), bad3


def test_wear_72h_gate():
    smart_ok = [
        {"media_errors": 0, "num_err_log_entries": 0, "percent_used": 1},
        {"media_errors": 0, "num_err_log_entries": 0, "percent_used": 2},
    ]
    windows_ok = [{"name": f"h{i}", "seconds": 3600, "get_p99_us": 118.5, "refused": 0} for i in range(72)]
    polls_ok = [{"read": {"slow": 0, "handoff_late": 0}, "flush": {"slow": 0, "handoff_late": 0}}]

    rep = evaluate_wear_gate(smart_ok, windows_ok, polls_ok)
    assert rep["passed"] and rep["duration_hours"] == 72.0, rep

    # Reject short duration
    short = evaluate_wear_gate(smart_ok, windows_ok[:10], polls_ok)
    assert not short["passed"] and any("below required 72.0h" in e for e in short["errors"])

    # Reject SMART media error
    smart_bad = [smart_ok[0], {"media_errors": 1, "num_err_log_entries": 0, "percent_used": 2}]
    bad_m = evaluate_wear_gate(smart_bad, windows_ok, polls_ok)
    assert not bad_m["passed"] and any("media_errors" in e for e in bad_m["errors"])

    # Reject p99 breach
    win_bad = list(windows_ok[:-1]) + [{"name": "h71", "seconds": 3600, "get_p99_us": 265.0, "refused": 0}]
    bad_p = evaluate_wear_gate(smart_ok, win_bad, polls_ok)
    assert not bad_p["passed"] and any("GET p99" in e for e in bad_p["errors"])

    # Reject late handoff
    polls_bad = [{"read": {"slow": 0, "handoff_late": 1}}]
    bad_h = evaluate_wear_gate(smart_ok, windows_ok, polls_bad)
    assert not bad_h["passed"] and any("late callback handoffs" in e for e in bad_h["errors"])


if __name__ == "__main__":
    test_plp_ledger_and_gate()
    test_wear_72h_gate()
    print("baremetal_qual unit tests passed")
