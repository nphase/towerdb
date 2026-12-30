# CLI Flag & Compile-Time Macro Audit (M10)

TowerDB accumulated **107 CLI flags** in [src/server_config.hpp](../src/server_config.hpp) and **35 `TOWER_*` compile-time macros** across `src/` during M0–M8 exploration. This audit classifies every switch into **Core**, **Active Experimental**, or **Prune Candidate** so future consolidation removes dead state-machine branches without losing verified capabilities.

## 1. CLI Flags (107 total)

### Core / Production (25 flags)

Keep permanently as the stable server interface.

| Group | Flags |
|---|---|
| Storage target & geometry | `--file`, `--pages`, `--keys`, `--shards`, `--direct`, `--prefill`, `--initialize`, `--nvme-tcp`, `--nvme-pcie`, `--nvme-set`, `--ring`, `--ring-start-pct` |
| Durability & recovery | `--durability`, `--flush-ms`, `--read-only`, `--replay-depth`, `--allow-shard-checkpoints` |
| Networking & TLS | `--port`, `--mtls-bind`, `--mtls-pending`, `--handshake-cpu` |
| Reactor & cache | `--reactor`, `--read-depth`, `--cache-mib`, `--poll-us` |

### Active Experimental — Retain Pending Bare-Metal Qualification (27 flags)

Keep while validating on physical enterprise PLP NVMe drives; graduate winners to defaults and retire the rest.

| Group | Flags |
|---|---|
| Index density (100B path) | `--compact-index`, `--dense-index`, `--word-index` |
| Durable overlap & grouping | `--overlap-reads`, `--async-writes`, `--group-sets`, `--pace-groups`, `--work-budgets`, `--adaptive-wake`, `--rotate-accept` |
| Async reclamation & expiry | `--async-reclaim`, `--coalesce-reclaim`, `--scale-reclaim`, `--pack-reclaim`, `--reclaim-headroom`, `--expiry-budget`, `--async-expiry` |
| Overwrite verification & concurrency | `--async-probes`, `--early-probes`, `--publish-during-gets`, `--resume-gets`, `--overwrite-cache-mib` |
| Cache placement | `--ring-cache`, `--protect-cache` |
| Live NVMe diagnostics | `--nvme-stats`, `--nvme-poll-stats`, `--descriptor-fua` |

### Prune Candidates — No Repeatable Latency Win (55 flags)

These flags remained off by default after reversed-order A/B comparisons showed mixed or regressed scheduled GET p99, or exist solely for one-off local diagnostics. Retire once their corresponding regression tests are archived.

| Category | Flags |
|---|---|
| Superseded two-bank checkpoint tweaks | `--checkpoint-step-pct`, `--reserve-checkpoint`, `--async-checkpoint`, `--defer-mirrors`, `--skip-empty`, `--async-appends` |
| Reclamation micro-variants | `--pack-appends`, `--pack-reclaim-records`, `--pack-reclaim-set`, `--pack-reclaim-window`, `--coalesce-reclaim-reads`, `--pace-reclaim`, `--wide-reclaim`, `--reclaim-by-page`, `--reclaim-feedback`, `--reclaim-idle-ms`, `--reclaim-pause-us`, `--reclaim-duty-pct`, `--reclaim-read-duty-pct`, `--yield-reclaim`, `--reuse-reclaim-reads`, `--join-reclaim-set`, `--trim-prefix` |
| Probe & TTL micro-variants | `--group-probes`, `--defer-follower-probes`, `--reclaim-probes`, `--async-ttl-sets`, `--ttl-probes`, `--ttl-reclaim` |
| Read/write/reply micro-variants | `--yield-reads`, `--sector-gets`, `--share-gets`, `--async-mget`, `--coalesce-sets`, `--coalesce-mset`, `--reply-slots`, `--reuse-replies`, `--early-replies`, `--poll-gets-before-service` |
| One-off tracing & test hooks | `--profile-get`, `--profile-handshakes`, `--trace-requests`, `--trace-owners`, `--trace-cpu`, `--trace-work`, `--trace-capacity`, `--trace-progress`, `--trace-reclaim-cpu`, `--trace-reply-pass`, `--owner-watch-fd`, `--request-watch-fd`, `--request-watch-first-round`, `--scratch-cleaner-delay-us`, `--test-descriptor-fua`, `--trial-clean-owner` |

---

## 2. Compile-Time `TOWER_*` Macros (35 total)

### Core Platform & Runtime Config (8 macros — Keep)

- `TOWER_SPDK`, `TOWER_SEASTAR`, `TOWER_SERVER_TLS`, `TOWER_ARM_CRC_RUNTIME`
- Runtime credential env vars: `TOWER_PASSWORD`, `TOWER_SERVER_PEM`, `TOWER_CLIENT_CA`
- `TOWER_LARGE_OWNER_WATCH` (optional diagnostic buffer sizing)

### Scratch Hardware Fixture (5 macros — Keep in Test Targets Only)

- `TOWER_SCRATCH`, `TOWER_SCRATCH_SERIAL`, `TOWER_SCRATCH_SLOT`, `TOWER_SCRATCH_PUBLICATION_FD`, `TOWER_SCRATCH_REPLY_TCP_FD`

### One-Off Experiment Probes (22 macros — Prune Candidates)

- `TOWER_ADDRESS_PROBE`, `TOWER_ADMISSION_CLOCK`, `TOWER_ALLOC_METER`, `TOWER_CLEANER_SLOTS`, `TOWER_DESCRIPTOR_PULSE`, `TOWER_EXPIRY_WATCH`, `TOWER_FUA_LOOPBACK`, `TOWER_GAP_CLOCK`, `TOWER_GAP_CPU_FD`, `TOWER_GAP_FD`, `TOWER_PACKED_CLOCK`, `TOWER_PHASE_PROBE`, `TOWER_POLL_STEPS`, `TOWER_PUBLICATION_CUT`, `TOWER_QPAIR_CLOCK`, `TOWER_READ_CLOCK`, `TOWER_RX_CLOCK`, `TOWER_TEST_POLL_FD`, `TOWER_TEST_SOCKET_FD`, `TOWER_TRIGGER_TRIAL`, `TOWER_TURN_CLOCK`, `TOWER_WRITE_CLOCK`

## Storage Format Convergence Recommendation

The circular log (`--ring`) has superseded the two-bank format on write amplification, high-fill admission, and index compactness (all compact/dense/word index layouts require `--ring`). Freeze the two-bank format as legacy/compatibility-only and target `--ring` as the sole forward production layout.
