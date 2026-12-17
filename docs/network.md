# Private Redis access with mutual TLS

TowerDB binds its plaintext TCP socket to 127.0.0.1. The optional [HAProxy configuration](../deploy/haproxy.cfg) runs alongside one single-node server. It accepts TLS 1.3, requires a certificate issued by the configured client CA and forwards RESP over loopback. The server sees a local connection and still checks its own AUTH password. See the [HAProxy bind options](https://docs.haproxy.org/2.8/configuration.html#5.1-verify).

See also the [loopback proxy and TLS comparison](stalls.md#separating-proxy-and-tls-costs) with independent plaintext controls and connection queue counters.

## Isolated test

From the repository root with Docker running, build the test image and start two containers on a private internal network.

```sh
docker build --target linux -t towerdb-linux - < ci/Dockerfile
bash ci/private-network.sh
```

The test publishes no host ports. It creates temporary server and client certificates and puts only the client fixtures, server CA and test connection details on the shared volume. The second container checks that it cannot reach the plaintext port. It then tests missing and untrusted client certificates, missing AUTH, a valid redis-py login, and a binary SET/GET/DEL/GET pipeline with a 256-byte key and 8 KiB value. The script removes the containers, network and volume on exit. The local CI variant runs `python3 -B tests/tls.py ./build/towerd` with HAProxy, OpenSSL and redis-py installed.

## Private host example

Use a dedicated host or network namespace. Restrict ingress to trusted clients. Supply real certificates from your private PKI and a dedicated client CA. The server PEM must contain its certificate chain and matching private key, readable only by the service account. Use a DNS name in the server certificate that clients verify. Keep CA private keys off the service host. Use a separate unprivileged process for HAProxy, with access only to the material it needs.

Start [towerd](server.md) on port 6380 with a nonempty `TOWER_PASSWORD` injected by the service manager. In the proxy process environment, replace the example IP with the host's private interface address. Check the configuration before starting the proxy.

```sh
export TOWER_TLS_LISTEN=10.10.0.12:6381
export TOWER_LOCAL_PORT=6380
export TOWER_SERVER_PEM=/etc/towerdb/server.pem
export TOWER_CLIENT_CA=/etc/towerdb/clients-ca.crt
haproxy -c -f deploy/haproxy.cfg && haproxy -db -f deploy/haproxy.cfg
```

On a client with the correct CA and its own certificate and key, supply the matching password via a protected environment. This example uses redis-py with hostname checking enabled.

```python
import os
import redis

db = redis.Redis(host="towerdb.internal.example", port=6381,
                 ssl=True, ssl_check_hostname=True, ssl_cert_reqs="required",
                 ssl_ca_certs="servers-ca.crt", ssl_certfile="client.crt",
                 ssl_keyfile="client.key", password=os.environ["TOWER_PASSWORD"],
                 socket_connect_timeout=3, socket_timeout=5)
assert db.ping()
```

## Boundaries

Any trusted client certificate plus the shared password grants the same command access. The proxy does not implement Redis ACLs, tenant isolation or certificate revocation management. Local processes can reach the plaintext socket. The example uses a 60-second inactivity timeout, a 480-connection proxy limit and no automatic write retries. An interrupted write can have an ambiguous outcome. Keep this experimental service private. The Raft transport is separate and outside this configuration. Measure proxy overhead on your own network before using any of the [loopback latency results](performance.md).

## Authenticated latency client

Use only a disposable test fixture. The [load generator](../tools/latency.cpp) preloads and overwrites `bench:*` keys. Set `TOWER_PASSWORD` in the process environment on both ends. Configure the [proxy](../deploy/haproxy.cfg) first for TLS. The existing positional CLI still connects to plaintext loopback. `--auth` authenticates on loopback. `--tls` takes a DNS name or IPv4 address, trusted CA file, client certificate chain and client key before the normal positional parameters.

```bash
./build/latency --auth 6380 16 4500 8 4096 8192
./build/latency --tls tower-test server-ca.crt client.crt client.key 6381 16 4500 8 4096 8192
```

CMake enables the remote path when OpenSSL 1.1.1 or later is available. The [client](../tools/latency_connection.hpp) requires TLS 1.3, verifies the server certificate chain and checks the requested DNS name or IP against the certificate. It sends AUTH after verification. The [integration test](../tests/tls.py) includes an untrusted client certificate, incorrect CA, wrong server name, incorrect password and missing password. Connections, authentication and preload precede the timed schedule. A request failure ends the trial without printing latency distributions.

Every connection sends one request at a time. The `DISPATCH` row splits GET dispatch delay into time occupied by the previous reply (`blocked_ns`) and the remaining time before the client calls send (`other_ns`). These two sums must equal `GET_SUM dispatch_ns`. The counters `after_get` and `after_set` count GETs already due when the preceding reply on that connection was verified. The remaining delay can include client scheduling and request construction. It cannot identify either cause on its own.

From the repository root, build the Linux image as described above and run `bash ci/network-smoke.sh`. This [test](../ci/network-smoke.sh) uses a private Docker network, a temporary password and test certificates. It checks direct, local TLS and cross-container TLS workloads with file-backed storage. No host ports are published.

## Two-host SPDK comparison

**The hot-set workload missed the 250 µs scheduled GET P99 goal on both remote passes.** They measured 561 and 653 µs with no GETs waiting behind a preceding request. The uniform workload had a different failure mode. Its second remote pass fell behind by seconds. The results leave the cost of the TCP stack unresolved.

### Trial design

The [trial runner](../ci/network_trial.py) used two Ubuntu 24.04 n2-standard-8 VMs in Google Cloud us-central1-a. The single-shard [reactor](server.md#single-shard-reactor) used SPDK v25.05 on a dedicated 375 GB Local SSD through virtual PCIe, hardware CRC32C, read depth 8, a 4 MiB cache, durable acknowledgments, overlapping reads and asynchronous data writes. TowerDB was allowed CPUs 0–3, HAProxy used CPU 4 and the client used CPUs 6–7 on its VM. The [source](https://github.com/nphase/towerdb/tree/4423340) was built in Release mode on the server. The remote driver compiled the same latency client directly with GCC, C++23, `-O3` and TLS enabled.

Every trial restarted the server on the same device, then preloaded 4,096 keys with 8 KiB values. The first preload inserted keys. Subsequent preloads overwrote them. Each trial left one additional completion marker after timing. This accounts for 9,458 async commits per trial, including 4,096 preload writes, 5,361 measured SETs and the marker. The 32 MiB logical value set exceeded cache capacity. With skew enabled, 90% of operations targeted 128 keys. Every pass used the same deterministic schedule of 30,639 GETs and 5,361 SETs across 16 connections over eight seconds. The offered rate was 4,500 requests/s. Setup, authentication, preload and the marker were outside the timed workload.

| Route | Request path |
|---|---|
| direct | Client on the server VM, AUTH over plaintext loopback |
| local | Client on the server VM, mutual TLS to HAProxy on its private IP, AUTH over the tunnel |
| peer | Client on the other VM, same proxy, TLS policy and AUTH |

Each distribution ran in forward and reverse order. The last two peer trials enabled server GET profiling and are separate diagnostics. Direct to local changes the TLS and proxy path together. Local to peer adds the inter-VM path and moves the load generator off the server VM. The measurements cannot separate TLS overhead from proxy overhead or isolate wire latency.

### Measurements

The [validated measurements](results/gce-network.txt) include all 14 trials, **504,000 verified operations**, zero server rejections and zero checkpoints. Latencies are in microseconds. GET and SET measure scheduled arrival through verified reply. Dispatch and RTT refer to GETs. Blocked counts GETs already due before the previous reply on their connection was verified. The achieved rate counts completions [inside the eight-second window](performance.md#reading-the-client-load-counters).

| Keys | Route | GET P99 | P99.9 | Dispatch P99 | RTT P99 | SET P99 | Blocked GETs | Ops/s | DB / proxy vCPU |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform | direct | 1,033.2 | 1,972.2 | 30.6 | 997.4 | 1,943.6 | 19 | 4,499.875 | 0.749 / 0.000 |
| uniform | local | 673.8 | 1,208.3 | 31.7 | 656.4 | 2,994.2 | 36 | 4,499.750 | 0.838 / 0.245 |
| uniform | peer | 1,779.7 | 3,559.4 | 45.7 | 1,728.5 | 4,030.5 | 89 | 4,499.750 | — |
| uniform | peer | 4,089,446.4 | 4,194,304.0 | 4,089,446.4 | 3,178.5 | 4,089,446.4 | 10,081 | 3,269.500 | 0.864 / 0.160 |
| uniform | local | 9,191.4 | 18,612.2 | 8,388.6 | 1,554.4 | 17,563.6 | 1,608 | 4,499.750 | 0.881 / 0.236 |
| uniform | direct | 5,300.2 | 20,938.8 | 4,702.2 | 1,454.1 | 15,286.3 | 734 | 4,499.875 | 0.905 / 0.000 |
| hot | direct | 314.4 | 1,638.4 | 36.0 | 298.5 | 2,752.5 | 16 | 4,500.000 | 0.411 / 0.000 |
| hot | local | 399.9 | 777.2 | 33.6 | 389.1 | 1,794.0 | 0 | 4,499.875 | 0.430 / 0.238 |
| hot | peer | 561.2 | 1,189.9 | 32.9 | 554.0 | 2,150.4 | 0 | 4,499.875 | 0.390 / 0.205 |
| hot | peer | 653.3 | 1,040.4 | 73.5 | 629.8 | 1,810.4 | 0 | 4,499.750 | 0.391 / 0.203 |
| hot | local | 411.6 | 1,122.3 | 35.5 | 398.3 | 2,871.3 | 23 | 4,499.875 | 0.446 / 0.238 |
| hot | direct | 314.4 | 1,280.0 | 33.6 | 299.0 | 3,039.2 | 27 | 4,500.000 | 0.410 / 0.000 |
| uniform | peer profiled | 1,085.4 | 2,445.3 | 69.9 | 1,058.8 | 3,121.2 | 18 | 4,499.750 | 0.781 / 0.210 |
| hot | peer profiled | 629.8 | 1,251.3 | 55.9 | 615.4 | 2,707.5 | 5 | 4,499.750 | 0.396 / 0.205 |

| Profiled peer | Server GET P99 (µs) | Client GET P99 (µs) | Active passes ≥250 µs | Longest active pass (µs) |
|---|---:|---:|---:|---:|
| uniform | 343.6 | 1,085.4 | 2,555 | 2,391.2 |
| hot | 249.3 | 629.8 | 894 | 2,656.9 |

[Server GET timing](server.md#single-shard-reactor) ends when the reply is ready, before the next socket send. [Active passes](server.md#reactor-stall-timing) include work during preload and may include descheduling. They exclude idle polling. The profile covers separate trials, so its counts cannot explain the timing of an individual request in an earlier pass.

DB and proxy vCPU are average process CPU from just before the driver through the completion marker, including preload and any wait for the remote driver. The table omits CPU when the two measurement intervals differ by over one second. On the first peer trial the listener waited for a replacement client VM to finish setup. The TCP retransmission deltas cover the respective VM over each observation interval, including unrelated traffic. All deltas were zero except for one retransmission on the driver VM in the profiled hot-set run.

### What the client saw

- **Uniform traffic exposed backlog.** The second peer pass completed 26,156 of 36,000 requests within the eight-second window and took another 3.031 s to drain. Its scheduled GET P99 was 4.089 s, while GET RTT P99 was 3.179 ms. Of 10,081 GETs already due at the previous reply, 8,549 followed a GET and 1,532 followed a SET. Previous requests occupied over 99.99% of total GET dispatch time. This fraction comes from the paired time sums. The percentiles cannot be subtracted. SET RTT P99 reached 250.6 ms. These measurements identify the backlog but cannot establish what caused the initial long replies.
- **Hot traffic exposed round-trip latency.** On the two unprofiled peer passes, 30,033 and 30,263 GETs respectively spent at least 250 µs on RTT alone while dispatch remained below it. Both passes completed all but one or two requests in the window. Even at that rate the target remains open.
- **Next experiment.** Repeat below saturation and increase the rate in steps. Record the first long reply alongside client scheduling, proxy queues, intervals between socket polls and both SPDK flushes. Require progress on writes and maintenance when testing the [R2 scheduling ideas](redpanda.md#what-to-test-next). These small virtualized runs do not establish bare-metal latency, 100B-key capacity or power-loss safety.

An earlier attempt stopped during connection readiness after five trials. Its two completed remote uniform GET P99s were 596 and 585 µs. They are outside this complete series. The runner now retries connection timeouts during readiness. It never retries a failed timed operation.

### Reproduce the comparison

Use two isolated Linux test machines with Python 3, redis-py and taskset. Install HAProxy on the server. Use a disposable, initialized and empty [SPDK fixture](nvme.md) with exclusive controller access and space for all trials. This workload writes to the device. Use only a scratch device with no valuable data. Start with a fresh fixture for each full series.

Build `towerd` with SPDK on the server and `latency` with OpenSSL on both machines. Set the same nonempty `TOWER_PASSWORD` securely on each host. Have `tower-test` resolve to the server's private address and match its certificate. Both directories need `server-ca.crt`, `client.crt` and `client.key` for their respective driver. Only the server also needs `server.pem` and `client-ca.crt`. Restrict access to the private proxy listeners to the test machines. Remote trials use TCP ports 6502, 6503, 6508, 6509, 6512 and 6513.

Run the commands from the respective build directories with the server and driver running concurrently. Supply the verified scratch device address in `BDF` on the server.

```sh
# Server VM
python3 -B ../ci/network_trial.py server tower-test /path/to/creds \
  --transport "trtype:PCIe traddr:$BDF" > server.log

# Driver VM
python3 -B ../ci/network_trial.py client tower-test /path/to/creds > driver.log
```

Collect the two logs privately. From the repository root, run `python3 -B ci/network_report.py server.log driver.log --clean measurements.txt`. The [report generator](../ci/network_report.py) checks both completion markers, workload parameters, sample counts, cache activity, dispatch totals and server state before exporting measurement fields. To regenerate this table, run `python3 -B ci/network_report.py docs/results/gce-network.txt`.
