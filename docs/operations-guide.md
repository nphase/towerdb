[← Back to README](../README.md) · [Docs Home](README.md)

# Operations, Security & Recovery

This guide covers deploying, securing, monitoring, backing up, and verifying TowerDB in production-like environments.

---

## Security: Native TLS 1.3 mTLS & Per-Namespace ACLs

### Native Mutual TLS (`--mtls-bind`)
TowerDB embeds an OpenSSL TLS 1.3 mutual TLS listener (`--mtls-bind IPv4`) with no external proxy required:
- **Zero-downtime certificate rotation:** Send `SIGHUP` to `towerd` or invoke `TOWER.TLS.RELOAD` to atomically reload `TOWER_SERVER_PEM` and `TOWER_CLIENT_CA` without dropping active connections.
- **Dedicated handshake CPU:** Pass `--handshake-cpu N` on Linux to isolate TLS handshakes from storage reactor cores.
- **Inter-node replication mTLS:** Configure `TOWER_PEER_PEM` and `TOWER_PEER_CA` to encrypt and mutually authenticate all cluster replication and Raft traffic.

See [native-tls.md](native-tls.md) for full configuration and tuning.

### Authentication & Per-Namespace ACLs
- Single-password `AUTH` via `TOWER_PASSWORD`.
- Fine-grained per-namespace ACLs via `[acl.<username>]` sections in `--config` with 2-argument `AUTH <user> <pass>`.

---

## Observability & Monitoring

- **RESP Telemetry:** `INFO` exposes server, storage, page cache, reactor, replication, and Group-0 cluster metrics (`topology_epoch`, `repl_batches_sent`, `storage_pages_read`, `cache_page_hits`, etc.).
- **Prometheus Exporter:** [tools/metrics_exporter.py](../tools/metrics_exporter.py) scrapes `towerd` and serves `/metrics` on `:9121`.
- **Grafana Dashboard:** Pre-built dashboard in [deploy/grafana-dashboard.json](../deploy/grafana-dashboard.json), auto-provisioned by `deploy/docker-compose.cluster.yml`.

---

## Backups & Recovery Verification

### Online & Offline Backups
- **Online backup & restore:** Use `towerctl backup` / `towerctl restore` (backed by `TOWER.BACKUP.EXPORT` / `TOWER.BACKUP.IMPORT`) to snapshot and restore live servers.
- **Offline verified shard-set snapshots:** Use [tools/snapshot.py](../tools/snapshot.py) to take SHA-256-manifested, `towerctl verify`-checked backups of stopped shard files.
- **Offline integrity check & repack:**

```sh
./build/towerctl verify build/demo/db.1.0 100000
./build/towerctl copy build/demo/db.1.0 100000 build/demo/repacked.1.0
```

### Read-Only Recovery Verification (`--read-only`)
When auditing recovery after a crash or power event, start `towerd` with `--read-only`:
- Opens files read-only, disables automatic cleaning and checkpoints, and rejects all mutations with `-READONLY` (0 recovery writes guaranteed).
- Generates a unique `recovery_id` exposed via `INFO` and `CONFIG GET tower-recovery-id` so long multi-worker verification scans detect any unexpected server restart.

See [operations.md](operations.md) for full backup, restore, SPDK inspection, and resumable `--scan-journal` verification procedures.

---

## Deployment Options

Turnkey manifests are maintained in [deploy/README.md](../deploy/README.md):

| Target | Artifact | Notes |
|---|---|---|
| **Docker Compose** | [deploy/docker-compose.cluster.yml](../deploy/docker-compose.cluster.yml) | 4-node cluster (3 voters + 1 data node) + Prometheus + Grafana |
| **Container Image** | [Dockerfile](../Dockerfile) | Multi-stage Release build with `towerd`, `towerctl`, and `metrics_exporter.py` |
| **Bare-Metal / VM** | [deploy/towerd.service](../deploy/towerd.service) | `systemd` unit with `SIGHUP` reload and graceful `SIGTERM` handoff |
| **Kubernetes** | [deploy/k8s-statefulset.yaml](../deploy/k8s-statefulset.yaml) | Namespace, `namespaces.toml` ConfigMap, headless Service, 3-replica `StatefulSet` + metrics sidecar |

---

## Bare-Metal Qualification Runbook

Before deploying TowerDB as the sole copy of production data on physical NVMe hardware, run the turnkey power-loss protection (PLP) and 72-hour endurance qualification harness documented in [baremetal-runbook.md](baremetal-runbook.md) (`tools/baremetal_qual.py` and `tools/soak_cluster.py`).
