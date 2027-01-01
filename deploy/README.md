# TowerDB Production Deployment Kit

Turnkey packaging, orchestration, and observability manifests for `towerd --cluster-mode`.

## Ports

| Port | Protocol | Purpose |
| --- | --- | --- |
| `6380` | RESP / TLS | Client traffic and Group 0 control commands |
| `16380` | TCP / mTLS | Primary-backup replication mesh |
| `17001` | TCP | Group 0 `libraft` consensus |
| `9121` | HTTP | Prometheus `/metrics` exporter (`metrics_exporter.py`) |
| `8080` | HTTP | TowerDB Studio Web UI (`tower ui`) |

## 1. Docker Compose (4-Node Cluster + Studio UI + Prometheus + Grafana)

Starts 3 `libraft` Group 0 voters (`towerdb-1`..`3`), 1 data-only node (`towerdb-4`), `towerdb-studio` (`http://127.0.0.1:8080`), `towerdb-exporter`, Prometheus (`:9090`), and Grafana (`:3000`, `admin`/`admin`) with `deploy/grafana-dashboard.json` auto-provisioned.

```bash
docker compose -f deploy/docker-compose.cluster.yml up --build -d
```

Verify cluster health:

```bash
docker exec towerdb-1 /usr/local/bin/tower -p 6380 cluster status
docker exec towerdb-1 /usr/local/bin/tower -p 6380 namespaces
curl -s http://127.0.0.1:9121/metrics | head -n 30
```

Stop gracefully (sends `SIGTERM` for leadership handoff):

```bash
docker compose -f deploy/docker-compose.cluster.yml down
```

## 2. Bare-Metal / VM (`systemd`)

1. Build and install binaries (`towerd`, `towerctl`, `metrics_exporter.py`) into `/usr/local/bin`.
2. Create the `towerdb` user, data directory, and environment file:

```bash
sudo useradd --system --home-dir /var/lib/towerdb --shell /usr/sbin/nologin towerdb
sudo mkdir -p /var/lib/towerdb /etc/towerdb
sudo chown -R towerdb:towerdb /var/lib/towerdb /etc/towerdb
sudo cp deploy/towerd.service /etc/systemd/system/towerd.service
```

3. Populate `/etc/towerdb/towerd.env` with `TOWERD_ARGS`, for example:

```bash
TOWERD_ARGS="--file /var/lib/towerdb/towerdb.db --bind 0.0.0.0 --port 6380 --shards 3 --reactor --ring --repl-node-id 1 --repl-listen 0.0.0.0:16380 --repl-host node1.internal --cluster-mode --g0-voter-id 1 --g0-voters 1=node1.internal:6380,2=node2.internal:6380,3=node3.internal:6380 --g0-raft-peers 1=node1.internal:17001,2=node2.internal:17001,3=node3.internal:17001 --g0-dir /var/lib/towerdb/g0 --slot-scheme crc16 --auto-failover"
```

4. Enable and manage the service:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now towerd
# Hot-reload TLS certificates via SIGHUP (zero dropped connections):
sudo systemctl reload towerd
# Graceful leadership handoff and shutdown via SIGTERM:
sudo systemctl stop towerd
```

## 3. Kubernetes (`StatefulSet`)

1. Build and push the image from the repository root:

```bash
docker build -t towerdb:latest .
```

2. Apply the manifest (creates the `towerdb` namespace, `namespaces.toml` ConfigMap, headless Service, and 3-replica StatefulSet with sidecar `metrics_exporter.py` on `:9121`):

```bash
kubectl apply -f deploy/k8s-statefulset.yaml
kubectl -n towerdb rollout status statefulset/towerdb
```

3. Inspect pods and metrics:

```bash
kubectl -n towerdb get pods -o wide
kubectl -n towerdb port-forward pod/towerdb-0 9121:9121
curl -s http://127.0.0.1:9121/metrics
```
