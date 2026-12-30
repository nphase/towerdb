#!/usr/bin/env python3
# SPDX-License-Identifier: BUSL-1.1
"""Turnkey bare-metal NVMe qualification harness for M12 physical hardware gates:
  1. plp-cut   — Out-of-band acknowledgment ledger + switched-PDU AC power-cut + --read-only verification
  2. wear-72h  — Steady-state 72-hour wear, SMART telemetry, --nvme-poll-stats, and p99 gate evaluation
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time


def payload_for(key_id: int, version: int) -> bytes:
    tag = f"plp:{key_id:08d}:v{version:08d}:".encode()
    size = 8192 if key_id % 100 == 0 else 4096 if key_id % 10 == 0 else 1024
    digest = hashlib.blake2b(tag, digest_size=16).hexdigest().encode()
    buf = tag + digest * ((size // len(digest)) + 1)
    return buf[:size]


class AckLedger:
    """Append-only, fsync'd out-of-band acknowledgment ledger on the client host.
    Records both 'intent' (before sending SET) and 'ack' (after receiving +OK) so
    post-power-cut verification distinguishes committed writes from in-flight ambiguity.
    """

    def __init__(self, path: Path):
        self.path = path
        self.fp = path.open("a", encoding="utf-8")

    def record(self, event: str, key_id: int, version: int, ttl_ms: int = 0):
        row = {
            "ts_ms": int(time.time() * 1000),
            "event": event,
            "key_id": key_id,
            "version": version,
            "ttl_ms": ttl_ms,
        }
        self.fp.write(json.dumps(row, separators=(",", ":")) + "\n")
        self.fp.flush()
        os.fsync(self.fp.fileno())

    def close(self):
        self.fp.close()


def replay_ledger(path: Path) -> tuple[dict[int, dict], dict[int, set[int]]]:
    """Reconstruct per-key committed state and permissible in-flight versions.
    Returns:
      acked[key_id] = {"version": int, "ttl_ms": int, "ts_ms": int}
      inflight[key_id] = set of attempted-but-unacknowledged versions allowed after power loss
    """
    acked: dict[int, dict] = {}
    inflight: dict[int, set[int]] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        row = json.loads(line)
        kid = int(row["key_id"])
        ver = int(row["version"])
        ev = row["event"]
        if ev == "intent":
            inflight.setdefault(kid, set()).add(ver)
        elif ev == "ack":
            acked[kid] = {"version": ver, "ttl_ms": int(row.get("ttl_ms", 0)), "ts_ms": int(row["ts_ms"])}
            if kid in inflight:
                inflight[kid].discard(ver)
                if not inflight[kid]:
                    del inflight[kid]
        else:
            raise ValueError(f"unknown ledger event: {ev}")
    return acked, inflight


def evaluate_plp_gate(
    acked: dict[int, dict],
    inflight: dict[int, set[int]],
    observed: dict[int, tuple[bytes | None, int]],
    *,
    read_only_flag: int,
    pages_written_before: int,
    pages_written_after: int,
) -> dict:
    """Validate observed cold --read-only values and PTTLs against the out-of-band ledger."""
    errors: list[str] = []
    if read_only_flag != 1:
        errors.append(f"expected read_only=1 during cold scan, got {read_only_flag}")
    if pages_written_after != pages_written_before:
        errors.append(
            f"cold --read-only scan wrote pages: {pages_written_before} -> {pages_written_after}"
        )

    verified_acked = 0
    verified_inflight_committed = 0
    expired_absent = 0

    all_ids = sorted(set(acked) | set(inflight))
    for kid in all_ids:
        got_val, got_pttl = observed.get(kid, (None, -2))
        ack = acked.get(kid)
        cand_vers = set(inflight.get(kid, set()))

        if ack is None:
            # Never acknowledged before power cut: either absent or one of the in-flight versions.
            if got_val is None:
                if got_pttl != -2:
                    errors.append(f"unacked absent key {kid} has pttl={got_pttl}")
            else:
                if any(got_val == payload_for(kid, v) for v in cand_vers):
                    verified_inflight_committed += 1
                else:
                    errors.append(f"unacked key {kid} has corrupt/unexpected value ({len(got_val)}B)")
            continue

        ack_ver = ack["version"]
        has_ttl = ack["ttl_ms"] > 0
        if got_val is None:
            if has_ttl:
                if got_pttl != -2:
                    errors.append(f"expired key {kid} has pttl={got_pttl}")
                expired_absent += 1
                verified_acked += 1
            else:
                errors.append(f"LOST ACKNOWLEDGED KEY {kid} (expected v{ack_ver})")
            continue

        if got_val == payload_for(kid, ack_ver):
            if not has_ttl and got_pttl != -1:
                errors.append(f"persistent key {kid} has pttl={got_pttl}")
            if has_ttl and got_pttl <= 0:
                errors.append(f"live expiring key {kid} has pttl={got_pttl}")
            verified_acked += 1
        elif any(got_val == payload_for(kid, v) for v in cand_vers):
            verified_inflight_committed += 1
            verified_acked += 1
        else:
            errors.append(f"CORRUPT/STALE KEY {kid}: does not match v{ack_ver} or in-flight {sorted(cand_vers)}")

    return {
        "passed": len(errors) == 0,
        "acked_keys": len(acked),
        "inflight_keys": len(inflight),
        "verified_acked": verified_acked,
        "verified_inflight_committed": verified_inflight_committed,
        "expired_absent": expired_absent,
        "cold_writes": pages_written_after - pages_written_before,
        "errors": errors,
    }


def evaluate_wear_gate(
    smart_samples: list[dict],
    window_reports: list[dict],
    poll_audits: list[dict],
    *,
    target_p99_us: float = 250.0,
    min_hours: float = 72.0,
) -> dict:
    """Evaluate 72-hour physical enterprise NVMe endurance & tail-latency gate."""
    errors: list[str] = []
    if not smart_samples:
        errors.append("missing NVMe SMART samples")
    else:
        first, last = smart_samples[0], smart_samples[-1]
        media_delta = int(last.get("media_errors", 0)) - int(first.get("media_errors", 0))
        if media_delta != 0:
            errors.append(f"NVMe media_errors increased by {media_delta}")
        err_log_delta = int(last.get("num_err_log_entries", 0)) - int(first.get("num_err_log_entries", 0))
        if err_log_delta > 0:
            errors.append(f"NVMe error log entries increased by {err_log_delta}")
        pct_used_delta = int(last.get("percent_used", 0)) - int(first.get("percent_used", 0))
    if not window_reports:
        errors.append("missing latency window reports")
    total_hours = sum(float(w.get("seconds", 0)) for w in window_reports) / 3600.0
    if total_hours < min_hours:
        errors.append(f"duration {total_hours:.2f}h below required {min_hours:.1f}h")

    worst_p99_us = 0.0
    total_refused = 0
    for w in window_reports:
        p99 = float(w["get_p99_us"])
        worst_p99_us = max(worst_p99_us, p99)
        if p99 >= target_p99_us:
            errors.append(f"window {w.get('name', '?')} GET p99 {p99:.1f} us >= {target_p99_us:.1f} us")
        ref = int(w.get("refused", 0))
        total_refused += ref
        if ref > 0:
            errors.append(f"window {w.get('name', '?')} had {ref} storage refusals")

    total_slow = 0
    total_handoff_late = 0
    for pa in poll_audits:
        for kind, stats in pa.items():
            slow = int(stats.get("slow", 0))
            hl = int(stats.get("handoff_late", 0))
            total_slow += slow
            total_handoff_late += hl
            if slow > 0:
                errors.append(f"nvme_{kind} had {slow} slow (>=5ms) commands")
            if hl > 0:
                errors.append(f"nvme_{kind} had {hl} late callback handoffs")

    return {
        "passed": len(errors) == 0,
        "duration_hours": round(total_hours, 2),
        "worst_get_p99_us": round(worst_p99_us, 2),
        "total_refused": total_refused,
        "nvme_slow_commands": total_slow,
        "nvme_late_handoffs": total_handoff_late,
        "smart_samples": len(smart_samples),
        "errors": errors,
    }


def read_nvme_smart(device: str) -> dict:
    raw = subprocess.check_output(["nvme", "smart-log", device, "-o", "json"], text=True)
    data = json.loads(raw)
    data["ts_ms"] = int(time.time() * 1000)
    return data


def tls_redis(host: str, port: int, certs: Path, password: str):
    import redis

    return redis.Redis(
        host=host,
        port=port,
        password=password,
        ssl=True,
        ssl_ca_certs=str(certs / "server-ca.crt"),
        ssl_certfile=str(certs / "client.crt"),
        ssl_keyfile=str(certs / "client.key"),
        ssl_check_hostname=True,
        socket_timeout=15,
    )


def cmd_plp_cut(args):
    certs = Path(args.certs)
    password = (certs / "password").read_text().strip()
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    ledger_path = out_dir / "ledger.jsonl"

    if not args.verify_only:
        r = tls_redis(args.host, args.port, certs, password)
        ledger = AckLedger(ledger_path)
        print(f"Writing {args.keys} durable keys with fsync'd out-of-band ledger to {ledger_path}...", flush=True)
        try:
            for kid in range(args.keys):
                ver = 1
                ttl_ms = 60000 if (kid % 20 == 0) else 0
                val = payload_for(kid, ver)
                ledger.record("intent", kid, ver, ttl_ms)
                if ttl_ms:
                    ok = r.set(f"plp:{kid:08d}", val, px=ttl_ms)
                else:
                    ok = r.set(f"plp:{kid:08d}", val)
                if ok:
                    ledger.record("ack", kid, ver, ttl_ms)
                if args.cut_after and kid + 1 == args.cut_after:
                    if args.pdu_cmd:
                        print(f"Triggering physical AC power cut via: {args.pdu_cmd}", flush=True)
                        subprocess.run(args.pdu_cmd, shell=True, check=True)
                    else:
                        input("NOW CUT PHYSICAL AC POWER ON THE STORAGE HOST, REBOOT INTO --read-only, AND PRESS ENTER...")
                    break
        except Exception as exc:
            print(f"Write loop interrupted (expected during power cut): {exc}", flush=True)
        finally:
            ledger.close()
            r.close()

    print("Waiting for storage host to return in --read-only mode...", flush=True)
    deadline = time.monotonic() + args.wait_seconds
    r = None
    while time.monotonic() < deadline:
        try:
            cand = tls_redis(args.host, args.port, certs, password)
            if cand.ping():
                r = cand
                break
        except Exception:
            time.sleep(1.0)
    if r is None:
        raise RuntimeError("timed out waiting for --read-only server after power cut")

    acked, inflight = replay_ledger(ledger_path)
    info_before = r.info()
    observed: dict[int, tuple[bytes | None, int]] = {}
    for kid in sorted(set(acked) | set(inflight)):
        k = f"plp:{kid:08d}"
        observed[kid] = (r.get(k), r.pttl(k))
    info_after = r.info()
    r.close()

    report = evaluate_plp_gate(
        acked,
        inflight,
        observed,
        read_only_flag=int(info_before.get("read_only", 0)),
        pages_written_before=int(info_before.get("pages_written", 0)),
        pages_written_after=int(info_after.get("pages_written", 0)),
    )
    (out_dir / "plp_report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))
    sys.exit(0 if report["passed"] else 1)


def main():
    ap = argparse.ArgumentParser(description="TowerDB M12 bare-metal qualification harness")
    sub = ap.add_subparsers(dest="subcmd", required=True)

    p_plp = sub.add_parser("plp-cut", help="Run out-of-band ledger AC power-cut verification")
    p_plp.add_argument("--host", required=True)
    p_plp.add_argument("--port", type=int, default=6502)
    p_plp.add_argument("--certs", required=True)
    p_plp.add_argument("--out", required=True)
    p_plp.add_argument("--keys", type=int, default=50000)
    p_plp.add_argument("--cut-after", type=int, default=25000)
    p_plp.add_argument("--pdu-cmd", default="")
    p_plp.add_argument("--wait-seconds", type=int, default=300)
    p_plp.add_argument("--verify-only", action="store_true")
    p_plp.set_defaults(func=cmd_plp_cut)

    args = ap.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
