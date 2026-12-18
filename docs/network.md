# Private Redis access with mutual TLS

Choose one TLS endpoint. The [native listener](native-tls.md) terminates mutual TLS within TowerDB and can [assign handshakes to a separate CPU](native-tls.md#dedicated-handshake-cpu). The configuration below uses a separate proxy.

By default TowerDB binds its plaintext TCP socket to 127.0.0.1. The optional [HAProxy configuration](../deploy/haproxy.cfg) runs alongside one single-node server. It accepts TLS 1.3, requires a certificate issued by the configured client CA and forwards RESP over loopback. The server sees a local connection and still checks its own AUTH password. See the [HAProxy bind options](https://docs.haproxy.org/2.8/configuration.html#5.1-verify).

The [remote TLS comparison](remote-tls.md) covers native TLS, HAProxy and a dedicated native handshake worker on separate Linux VMs. It includes both persistent connections and 100 additional authenticated sessions per second.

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

## Dedicated proxy CPU

If the host can dedicate a CPU to the proxy, the optional [polling profile](../deploy/haproxy-poll.cfg) uses a single worker. Run this in the same private environment as the example above. Replace CPU 3 with an available CPU separate from storage, database workers and interrupts. Check [the measured tradeoff](proxy.md) on your hardware. Busy polling consumes one core even with no traffic. Load the polling profile first so HAProxy sees the worker count before the frontend. Omit the polling profile to restore the normal wait policy.

```sh
taskset -c 3 haproxy -c -f deploy/haproxy-poll.cfg -f deploy/haproxy.cfg &&
    taskset -c 3 haproxy -db -f deploy/haproxy-poll.cfg -f deploy/haproxy.cfg
```

## Authenticated latency client

Use only a disposable test fixture. The [load generator](../tools/latency.cpp) preloads and overwrites `bench:*` keys. Set `TOWER_PASSWORD` in the process environment on both ends. For TLS, configure either the [proxy](../deploy/haproxy.cfg) or the [native server](native-tls.md) first. The existing positional CLI still connects to plaintext loopback. `--auth` authenticates on loopback. `--tls` takes a DNS name or IPv4 address, trusted CA file, client certificate chain and client key before the normal positional parameters.

```bash
./build/latency --auth 6380 16 4500 8 4096 8192
./build/latency --tls tower-test server-ca.crt client.crt client.key 6381 16 4500 8 4096 8192
./build/latency --poll-workers 2 --tls tower-test server-ca.crt client.crt client.key 6381 16 4500 8 4096 8192
```

CMake enables the remote path when OpenSSL 1.1.1 or later is available. The [client](../tools/latency_connection.hpp) requires TLS 1.3, verifies the server certificate chain and checks the requested DNS name or IP against the certificate. It sends AUTH after verification. The [integration test](../tests/tls.py) includes an untrusted client certificate, incorrect CA, wrong server name, incorrect password and missing password. Connections, authentication and preload precede the timed schedule. A request failure ends the trial without printing latency distributions.

The optional [polling client](wire.md) assigns each connection to one worker. Use `--windows` for client-relative observations on either side of a network. Loopback-only tracing and `--windows-local` still reject nonlocal addresses. On a fresh disposable server, the mixed-width mode uses binary keys and overwrites their versions, including SET PX. For example, run `./build/latency --churn-ms 100 --windows --poll-workers 2 --tls tower-test server-ca.crt client.crt client.key 6381 20 16000 60 7820`. The client verifies expected versions and expiry bounds and exits 3 on a capacity refusal.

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
- **Follow-up.** The [paired two-host replay](#two-host-replay-with-paired-traces) increased the scheduled rate in steps, recording client scheduling, proxy queues, intervals between socket polls and both SPDK flushes. Require progress on writes and maintenance when testing the [R2 scheduling ideas](redpanda.md#what-to-test-next). These small virtualized runs do not establish bare-metal latency, 100B-key capacity or power-loss safety.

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

## Two-host replay with paired traces

The [earlier multi-second backlog](#two-host-spdk-comparison) did not recur. **All four traced runs at 4,500/s had the same pattern at the start of their largest backlog. A SET spent milliseconds queued and then milliseconds in descriptor publication.** This is a new finding about short stalls. The cause of the earlier four-second P99 is still unknown.

The [runner](../ci/peer_trial.py) used the same two n2-standard-8 machine types in us-central1-a, Ubuntu 24.04, SPDK v25.05, dedicated virtual PCIe Local SSD, durable acknowledgments, async writes, overlapping reads, read depth 8, 4 MiB cache, 16 connections and 4,096 preloaded 8 KiB values. The [server and latency client](https://github.com/nphase/towerdb/tree/4111345) used the default read policy. All requests passed through AUTH and HAProxy mutual TLS over the private network. Hot directs 90% of operations to 128 keys. Every trial preloaded the fixture, ran the deterministic 85/15 schedule for eight seconds and checked every reply. Tracing was off for the first two and last two passes.

Times are µs. GET and SET percentiles include dispatch lateness. RTT starts at client dispatch. Max block is how late an earlier reply kept the next scheduled operation on that connection waiting, across both GETs and SETs. In window counts requests completed within the eight-second schedule. CPU figures are average vCPUs during client execution, including preload. The [results](results/gce-peer.jsonl) include total counts, queue maxima, retransmission deltas and events from the [paired analyzer](stalls.md#how-to-read-a-trace).

| Mix | Ops/s | Trace | GET P99 | P99.9 | RTT P99 | SET P99 | In window | Max block | DB / proxy CPU |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|
| uniform | 4,500 | no | 803.8 | 1,198.1 | 791.6 | 2,449.4 | 35,998 | — | 0.743 / 0.248 |
| hot | 4,500 | no | 585.7 | 817.2 | 575.5 | 1,615.9 | 35,998 | — | 0.423 / 0.234 |
| uniform | 1,000 | yes | 743.4 | 1,065.0 | 720.9 | 954.4 | 8,000 | 0.0 | 0.323 / 0.088 |
| hot | 1,000 | yes | 747.5 | 816.1 | 721.9 | 947.2 | 8,000 | 0.0 | 0.225 / 0.099 |
| uniform | 3,000 | yes | 653.3 | 969.7 | 640.0 | 969.7 | 23,999 | 0.0 | 0.610 / 0.177 |
| hot | 3,000 | yes | 640.0 | 728.1 | 622.6 | 900.1 | 24,000 | 0.0 | 0.345 / 0.188 |
| uniform | 4,500 | yes | 756.7 | 972.8 | 742.4 | 1,916.9 | 35,998 | 639.0 | 0.749 / 0.227 |
| hot | 4,500 | yes | 579.6 | 1,134.6 | 565.2 | 1,876.0 | 35,998 | 643.5 | 0.411 / 0.231 |
| uniform | 4,500 | yes | 745.5 | 1,062.9 | 730.1 | 2,433.0 | 35,997 | 1,591.9 | 0.756 / 0.233 |
| hot | 4,500 | yes | 565.2 | 785.4 | 554.0 | 1,923.1 | 35,998 | 1,107.8 | 0.413 / 0.231 |
| hot | 4,500 | no | 567.3 | 1,003.5 | 555.0 | 2,125.8 | 35,998 | — | 0.413 / 0.233 |
| uniform | 4,500 | no | 735.2 | 964.6 | 725.0 | 2,388.0 | 35,998 | — | 0.749 / 0.228 |

All 352,000 operations completed, with 351,982 within their scheduled windows. The longest drain was 632 µs. HAProxy recorded zero backend connection queueing, connection errors and response errors. Host-wide TCP counters recorded four server retransmissions and zero client retransmissions. The counters include other traffic. No run met the 250 µs client GET P99 target.

### Where the delays began

| Pass at 4,500/s | First blocking request | Queue ms | Descriptor ms | Total server ms | Client RTT ms |
|---|---|---:|---:|---:|---:|
| Uniform 1 | SET | 1.689 | 1.837 | 3.912 | 4.191 |
| Hot 1 | SET | 1.967 | 1.851 | 3.946 | 4.199 |
| Uniform 2 | SET | 2.573 | 2.018 | 4.882 | 5.131 |
| Hot 2 | SET | 2.225 | 1.996 | 4.377 | 4.663 |

Each row describes the first blocking request in the chain leading to the largest backlog on one connection. Interval endpoints come from individual requests. The descriptor interval spans completion of the first flush through observation of the descriptor write completion. Scheduling and polling can contribute. These numbers do not isolate device service time. A comparison of bounded durable write groups against individual publication should keep both barriers and validate acknowledgments after restart.

At 3,000/s there was no blocked successor on either traced run. For uniform traffic, 20,375 GETs spent at least 250 µs in the client round trip and only 1,682 measured at least 250 µs inside the reactor from admission through send. This leaves at least 18,693 round trips over budget with under 250 µs in that server interval. Both directions of the network, client scheduling, TLS, socket buffers and time before admission are all possible contributors. The [response controls](#ping-and-cached-get-controls) separate a small fixed response and cached GETs over an authenticated route. None of these measurements establishes a need for a new TCP stack.

### Reproduce the paired run

Use the [same isolated fixture setup](#reproduce-the-comparison). The driver and server need redis-py and the benchmark credentials. Permit private TCP 6502 for the mutual TLS database path and 6590 for a separate, mutually authenticated control socket. Do not expose either port publicly. Each server trial is restarted with the prior fixture, and only the first requires an empty database. No client trace is written to the database. The control socket sends the release signal and transfers client timestamps after the measured run.

```sh
# Server build directory, dedicated initialized scratch controller
python3 -B ../ci/peer_trial.py server tower-test /path/to/creds --transport "trtype:PCIe traddr:$BDF" > server.log
# Driver build directory, concurrently
python3 -B ../ci/peer_trial.py client tower-test /path/to/creds > client.log
# Repository root, with both logs
python3 -B ci/peer_report.py server.log client.log
python3 -B ci/peer_report.py docs/results/gce-peer.jsonl
```

To test the [dedicated proxy profile](#dedicated-proxy-cpu), pass `--poll-proxy` to both roles and to the report command. HAProxy must support `BusyPolling` in `show info`. The fixture checks one worker on server CPU 4 and records its active polling state. The client and server compare their plans over the authenticated control channel before scheduling. The report checks both logs and rejects a different profile. Use the same revision on each host. Leave `--poll-workers` unchanged between server profiles to hold the client policy constant.

For a local test with no hardware access, use the [SPDK container](stalls.md#reproduce) with `bash /src/ci/stall.sh peer-test` and a fresh output directory. Run `python3 -B ci/peer_report.py --ram-test "$out/peer-test/server" "$out/peer-test/client"`. This checks the control connection and a traced and untraced workload on loopback. For two polling workers, use `bash /src/ci/stall.sh peer-poll` and `python3 -B ci/peer_report.py --ram-test --poll-workers 2 "$out/peer-poll/server" "$out/peer-poll/client"`. On two hosts, pass `--poll-workers 2` to both roles and to the report command. Both peers must use the same code revision. See the [paired controls](wire.md#ping-and-cached-reads) for a driver comparison on an internal container network.

The [polling proxy smoke test](proxy.md#two-host-runner-check) uses `bash /src/ci/stall.sh peer-busy` in that fixture. Check its output with `python3 -B ci/peer_report.py --ram-test --poll-workers 2 --poll-proxy "$out/peer-busy/server" "$out/peer-busy/client"`.

The [proxy and client comparison](proxy.md#client-and-proxy-combinations) repeats the controls locally. For separate hosts, add `--controls --compare-clients` to both roles without a device and use `ci/control_report.py --compare-clients`. Repeat with `--poll-proxy` on both roles and the report. Save the two reports with `--save` and compare them using `python3 -B ci/control_report.py wait.jsonl --against-poll poll.jsonl`.

## PING and cached GET controls

**On this private two-VM route, even PING exceeded the 250 µs target.** PING P99 was 344.6 and 347.6 µs. Cached 8 KiB GET P99 was 372.7 µs on both passes. PING never accessed an index or storage. Optimizing the NVMe path alone cannot address these delays.

The [mixed workload](#two-host-replay-with-paired-traces) includes device reads, writes and both publication barriers. This control removes those sources of latency during the eight-second schedule. Six fresh server processes handle PING, GET of eight bytes and GET of 8 KiB, then repeat in reverse. Each pass has 16 authenticated clients and 4,500 scheduled requests/s. As before, the latency clock starts at scheduled arrival and stops at the verified reply. The RTT interval starts at dispatch. Neither includes connection setup, authentication or preload.

The initial server setup did not complete. The successful run used a direct GCC Release build of the file-backed server with C++23, -O3 and -DNDEBUG, and a CMake Release client. No timed pass was retried. The pair used two Ubuntu 24.04 n2-standard-8 VMs in us-central1-a. HAProxy handled mutual TLS on CPU 4. The client used CPUs 6–7 on the other host. The server used the file reactor on CPU 0 with a fresh temporary memory filesystem and a 4 MiB cache. The client checked all 216,000 responses. Every PING returned PONG. Each GET trial preloaded 128 distinct keys with durable SETs before timing. The page counters span preload and the measured interval. The [report](../ci/control_report.py) requires exactly 128 publications and 256 or 512 pages written for those SETs, zero page-cache misses, zero storage reads, and one or three page hits per GET. PING performs no database work. CPU is average vCPUs during client execution, including connection setup and preload.

| Response | P50 | P99 | P99.9 | Dispatch P99 | RTT P99 | In window | Page hits | DB / proxy CPU |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| PING | 221.2 | 347.6 | 481.8 | 16.0 | 345.1 | 35,999 | 0 | 0.124 / 0.231 |
| GET 8 B | 218.1 | 364.0 | 1,128.4 | 11.4 | 361.0 | 35,999 | 36,000 | 0.135 / 0.238 |
| GET 8192 B | 249.9 | 372.7 | 482.3 | 15.2 | 369.2 | 35,999 | 108,000 | 0.163 / 0.272 |
| GET 8192 B | 244.0 | 372.7 | 630.8 | 16.4 | 369.7 | 35,999 | 108,000 | 0.161 / 0.269 |
| GET 8 B | 213.5 | 336.9 | 1,142.8 | 8.6 | 333.8 | 36,000 | 36,000 | 0.133 / 0.231 |
| PING | 211.7 | 344.6 | 1,282.0 | 11.3 | 342.0 | 35,999 | 0 | 0.125 / 0.231 |

No backend connection queueing, response errors or TCP retransmissions were recorded. Across six passes 215,995 of 216,000 responses finished within their scheduled windows. The longest drain was 53 µs. Dispatch P99 ranged from 8.6 to 16.4 µs. Measured round-trip P99 exceeded the target in every pass. Retain the authenticated route for subsequent experiments and first check host placement, client scheduling, socket service and proxy processing with the same PING workload. Compare the full mixed workload again after any change.

The [saved data](results/gce-controls.jsonl) cover the operating system, scheduling, network, proxy, client and TowerDB together. A PING includes parsing, authorization checks and response handling. Its percentile cannot be subtracted from a GET percentile to infer storage time. The previous mixed runs used different VMs with SPDK on the server. These controls do not establish an absolute latency floor for Google Cloud or a different network topology.

### Local validation of the controls

The [local results](results/docker-controls.jsonl) cover six passes on Linux ARM64 in a single Docker container without an external network. The server and client used loopback with HAProxy and mutual TLS. The 216,000 replies and page counters verified the measurement protocol. This is a separate environment with different scheduling behavior. The slowest PING pass had a 488 µs dispatch P99 before network work even began.

| Response | P50 | P99 | P99.9 | Dispatch P99 | RTT P99 | In window | Page hits | DB / proxy CPU |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| PING | 173.3 | 538.6 | 2,351.1 | 178.9 | 418.3 | 36,000 | 0 | 0.110 / 0.202 |
| GET 8 B | 179.2 | 475.6 | 3,469.3 | 155.6 | 369.2 | 36,000 | 36,000 | 0.116 / 0.205 |
| GET 8192 B | 185.9 | 507.9 | 816.1 | 155.4 | 412.2 | 36,000 | 108,000 | 0.135 / 0.225 |
| GET 8192 B | 183.8 | 482.3 | 864.3 | 150.3 | 392.7 | 36,000 | 108,000 | 0.133 / 0.217 |
| GET 8 B | 177.2 | 474.6 | 838.7 | 157.4 | 378.9 | 36,000 | 36,000 | 0.119 / 0.208 |
| PING | 183.0 | 1,900.5 | 7,241.7 | 487.9 | 1,095.7 | 36,000 | 0 | 0.116 / 0.220 |

### Reproduce the response controls

Use the [paired setup](#reproduce-the-paired-run) without any NVMe device, running the commands concurrently from the respective Linux build directories. Build the client with OpenSSL. The runner creates temporary files under /dev/shm and does not accept a storage transport in this mode.

```sh
python3 -B ../ci/peer_trial.py server tower-test /path/to/creds --controls > server.log
python3 -B ../ci/peer_trial.py client tower-test /path/to/creds --controls > client.log
# From the repository root
python3 -B ci/control_report.py server.log client.log
python3 -B ci/control_report.py docs/results/gce-controls.jsonl
```

The client can also run each probe directly. Use `latency --probe ping` with the usual authentication options followed by PORT CLIENTS RATE SECONDS. The `--probe get` option also accepts KEYS VALUE_BYTES. **GET probes overwrite the numbered benchmark keys during preload.** Both modes reject skew arguments and request tracing. The default 85/15 workload is unchanged.
