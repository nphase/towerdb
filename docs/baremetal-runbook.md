# Bare-Metal NVMe Power-Loss & 72-Hour Endurance Qualification Runbook (M12)

Cloud SPDK runs ([m12-qualification.md](m12-qualification.md)) validate TowerDB's guest SPDK path, mTLS networking, monotonic TTL expiration, partial-cache behavior, and multi-million-key recovery. However, virtualized cloud Local SSDs **cannot** certify physical AC power-loss protection (PLP) or multi-day NAND wear. This runbook defines the turnkey physical-hardware gates required before any production or cost-per-billion claim.

## 1. Physical Hardware Prerequisites

- **Storage host:** Dedicated bare-metal Linux server (Ubuntu 24.04, kernel 6.8+, IOMMU enabled, `vfio-pci` loaded, CPU isolation `isolcpus`/`nohz_full` for storage owners).
- **Storage media:** Enterprise Gen4/Gen5 NVMe SSDs with **hardware capacitor-backed PLP** (e.g., Micron 7450/7500, Kioxia CM7, Samsung PM9A3/PM1743). Confirm Volatile Write Cache behavior and SMART health baseline (`nvme smart-log /dev/nvme0n1`).
- **Client host:** Separate physical Linux host on a 25/100 GbE private VLAN with direct L2 switch adjacency (<50 µs RTT).
- **Power control:** Switched rack PDU (SNMP / REST / IPMI chassis hard-off) wired to the storage host's AC feeds so power loss is unannounced at the wall, **not** an OS `reboot` or `SIGKILL`.

## 2. Gate A — Physical AC Power-Cut PLP Verification

1. Bind the target NVMe controller to `vfio-pci` (`HUGEMEM=8192 /opt/spdk/scripts/setup.sh`).
2. Start stock `towerd` on the storage host with `--reactor --ring --word-index --durability durable --overlap-reads --async-writes --mtls-bind <storage_ip> --port 6502 --initialize`.
3. From the **client host**, launch [tools/baremetal_qual.py](../tools/baremetal_qual.py) with an fsync'd out-of-band acknowledgment ledger and your switched PDU cut hook:

```sh
python3 tools/baremetal_qual.py plp-cut \
  --host <storage_ip> --port 6502 \
  --certs /path/to/mtls-certs \
  --out ./plp-run-01 \
  --keys 50000 --cut-after 25000 \
  --pdu-cmd "/path/to/pdu_hard_power_cycle.sh <outlet_id>"
```

4. When the storage host boots back up, rebind the NVMe controller to `vfio-pci` and start `towerd` with **`--read-only`** (no `--initialize`).
5. `baremetal_qual.py` connects, verifies `read_only == 1`, checks every acknowledged key/version/PTTL and every ambiguous in-flight key against `plp-run-01/ledger.jsonl`, confirms `pages_written` increased by **0** during the cold scan, and writes `plp-run-01/plp_report.json`.
6. **Pass criteria:** Repeat **10 consecutive AC power cuts** (including during active 93% circular-log reclamation) with `"passed": true`, 0 lost acknowledged keys, 0 corrupt records, and 0 cold writes.

## 3. Gate B — 72-Hour Steady-State Wear & Tail-Latency Qualification

1. Capture initial `nvme smart-log /dev/nvme0n1 -o json` before binding to `vfio-pci` (or read SPDK admin health counters hourly via `towerctl`).
2. Run continuous 16,000+ ops/s 85/15 mixed-width churn (`--churn-ms 100 --windows-stream`) with `--nvme-poll-stats` for **72 continuous hours** at steady-state high occupancy (`--ring-start-pct 93`).
3. Record hourly window summaries (`get_p99_us`, `get_p999_us`, `refused`), hourly `tools/nvme_poll.py` deltas, and post-run `nvme smart-log`.
4. Evaluate via `evaluate_wear_gate()` in [tools/baremetal_qual.py](../tools/baremetal_qual.py):
   - **Duration:** ≥72.0 hours continuous steady state.
   - **Tail latency:** Every hourly scheduled GET p99 <250 µs with 0 storage refusals.
   - **NVMe polling:** 0 slow (≥5 ms) NVMe commands and 0 late callback handoffs.
   - **Drive health:** 0 new `media_errors`, 0 new `num_err_log_entries`, and measured physical write amplification (`Host Writes / Logical Writes`) matching the circular-log model.
5. Finish with an unannounced AC power cut and full `--read-only` population scan with 0 cold writes.
