# Native mutual TLS

TowerDB can serve encrypted Redis connections directly on the native socket owners. This is experimental. The default listener remains plaintext on 127.0.0.1. Use [the existing proxy configuration](network.md) if you need TLS termination in a separate process.

## Private fixture

Build `towerd` with the OpenSSL development package available to CMake. The build looks for OpenSSL 1.1.1 or later. Use a maintained library from your platform. Builds without OpenSSL, the allocator meter and the Seastar comparison binary reject `--mtls-bind`. They cannot silently fall back to plaintext when given the option.

Use an isolated host, a new empty directory and an explicit loopback or private IPv4 address assigned to that host. Allow only trusted clients through the firewall. The example uses loopback. Provision a private server PEM containing the chain and matching unencrypted private key, readable only by the service account. Point `TOWER_CLIENT_CA` at a CA dedicated to authorizing client certificates. Keep signing keys off the service host. Inject a strong `TOWER_PASSWORD` through the service manager. Use the same password on clients.

```sh
set -eu
test -n "$TOWER_PASSWORD"
export TOWER_SERVER_PEM=/etc/towerdb/server.pem
export TOWER_CLIENT_CA=/etc/towerdb/clients-ca.crt
work=$(mktemp -d)
./build/towerd --reactor --shards 2 --file "$work/db" --durability durable \
    --mtls-bind 127.0.0.1 --port 6502
```

Use a name or IP listed in the certificate's subject alternative names. For the loopback example the server certificate must include 127.0.0.1 as an IP address. This client uses a separate trust root for servers.

```python
import os
import redis

with redis.Redis(host="127.0.0.1", port=6502, password=os.environ["TOWER_PASSWORD"],
                 ssl=True, ssl_cert_reqs="required", ssl_check_hostname=True,
                 ssl_ca_certs="server-ca.crt", ssl_certfile="client.crt",
                 ssl_keyfile="client.key", socket_timeout=5) as db:
    assert db.info()["native_mtls"] == 1
    assert db.set(b"profile:42", b"active")
    assert db.get(b"profile:42") == b"active"
```

## Connection contract

- A single listener replaces the default endpoint. There is no second plaintext management port. TowerDB rejects wildcard addresses, hostnames, public addresses, missing credentials and mismatched private keys before opening storage. The accepted prefixes are 127/8, 10/8, 172.16/12 and 192.168/16.
- [The listener](../src/native_tls.hpp) requires TLS 1.3, validates clients against the configured CA, disables session tickets and requires Redis AUTH before commands. All admitted clients have the same privileges. This path provides no certificate revocation checks, user ACLs, tenant boundaries, live credential rotation or handshake rate limiter. Restart to replace keys and trust roots. Do not expose it to the public internet.
- By default the owner that accepts a socket keeps its SSL state. Nonblocking calls follow the [OpenSSL retry rules](https://docs.openssl.org/3.5/man3/SSL_get_error/). In particular the owner retains the exact reply buffer across a blocked [SSL_write](https://docs.openssl.org/3.5/man3/SSL_write/). It defers subsequent commands on that connection and keeps servicing other sockets, in-flight storage and forwarded work.
- The server allows five seconds for a handshake, then five seconds for AUTH. A blocked TLS write also has a five-second retry deadline. The thread responsible for each phase checks the deadline while servicing sockets. Authenticated idle connections remain open and count against the shared 512-client limit. QUIT drains its reply and sends a TLS close alert. Process termination can interrupt a response.
- Durable SET still waits for both storage barriers. A disconnect before receipt of a reply can leave the outcome unknown. Verify application state before retrying an update. These tests exercise server process loss while the storage target remains powered.

## Pending connections

`--mtls-pending N` limits how many sockets can be in TLS negotiation or waiting for their first successful AUTH across all owners. It requires `--mtls-bind`. The range is 1 through 512 and the default is 512. The existing overall 512-client limit applies first. If the pending limit is reached, the server closes the new socket before allocating its TLS state. A wrong password still holds a pending slot. Successful AUTH releases the slot once, even with repeated AUTH. A disconnect before authentication releases it as well. The cap bounds concurrent admissions. A stream of fast successful handshakes can still consume time on storage owners.

INFO includes the following cumulative counts and gauges while native TLS is enabled. Each field is read independently, so compare totals after connections settle.

| Field | Meaning |
|---|---|
| `mtls_pending_limit`, `mtls_pending` | Configured limit and current unauthenticated sockets |
| `mtls_limit_refused` | Connections closed specifically by the pending limit, excluding overall client limit refusals |
| `mtls_abandoned` | Admitted connections dropped before the first successful AUTH, including failed TLS negotiations |
| `mtls_handshakes` | Completed TLS handshakes, including clients that never authenticated |
| `mtls_authenticated` | Connections with at least one successful AUTH |

Add `--profile-handshakes` with `--mtls-bind` to enable three additional counters. `mtls_handshake_calls` counts all server handshake calls including retries and failures. `mtls_handshake_cpu_ns` totals thread CPU time around those calls and their error handling. `mtls_auth_ns` totals wall time from starting the TLS connection object through first successful AUTH. It excludes time in the listen queue and delivery of the AUTH response. Client timing in the [connection turnover experiment](admission.md) includes both of those waits.

## Dedicated handshake CPU

The optional Linux `--handshake-cpu N` runs TLS negotiation on one extra CPU. Use it with `--reactor` and `--mtls-bind` on the native binary. The number is a Linux CPU ID from the process affinity mask. The server removes it from the mask before opening storage and assigning owners. The option fails at startup if that would leave fewer allowed CPUs than owners. Reserve this CPU separately from other workloads when testing.

For example, given the environment, credentials and empty directory from the private fixture above, use five allowed CPUs to place four owners on 2, 4, 6 and 8 with a handshake worker on 5.

```sh
taskset -c 2,4,5,6,8 ./build/towerd --file "$work/data" --reactor --shards 4 \
    --mtls-bind 127.0.0.1 --port 6502 --mtls-pending 32 --handshake-cpu 5
```

The accepting owner reserves the same global client and pending slots before sending the socket to the [worker](../src/handshake_worker.hpp). One worker polls multiple nonblocking sockets, including partial handshakes. Its queue time counts toward the original handshake deadline. Only that worker drives `SSL_accept`. After successful negotiation the original owner takes back the socket and its TLS state. It checks for buffered input immediately, including AUTH sent alongside the last handshake record. The original owner handles Redis authentication, application traffic and TLS shutdown. The worker never handles a command or touches storage.

Each owner processes at most one returned socket per turn. Both successful and failed handshakes return through the same queue. A successful handshake holds its pending slot through AUTH. A failed handshake releases both slots on collection. Shutdown joins the worker and closes outstanding sockets without waiting for silent peers. Every queued socket counts against the configured limits.

With the worker enabled, INFO adds `mtls_handshake_cpu` (CPU ID), `mtls_submitted` (reservations sent to the worker) and `mtls_handoffs` (successful negotiations returned to the original owner). These counts include setup and monitoring clients. A failed handshake increments submissions only. A successful handshake followed by a failed password increments both. Compare counter differences after pending connections drain.

### When to use the worker

If connections turn over frequently and an extra CPU is available, test the worker with the actual client arrival pattern. In the [two-host comparison](remote-tls.md#moving-handshakes-off-the-storage-owners), 100 new sessions per second left established clients at **231.4 and 236.0 µs scheduled GET p99** with the worker, versus 643.1 and 632.8 µs inline. This was a small, RAM-backed workload. The [shared-VM repeat](admission.md#timing-the-repeat) showed why changing the default for all hosts would be premature. Reuse connections whenever possible and include handshake failures and pending counts in monitoring.

## Benchmark protocol

The [runner](../ci/cycle_wire.sh) creates an internal Docker bridge, two containers and a temporary credential volume. No port is published. Both paths use the same verified server identity, client CA, password, client code, 20 timed connections and two polling client workers. The server runs four native SPDK owners on CPUs 2, 4, 6 and 8. The polling proxy uses an additional CPU, number 3. Native TLS leaves that CPU free. Handshakes and the serial preload finish before the timed schedule.

Each second contains 13,600 GETs and 2,400 durable SETs, including 100 ms expiry on selected updates. The population uses keys of 8, 64 and 256 bytes with values of 1, 4 and 8 KiB. Latency starts at scheduled arrival. The client checks every reply. After each schedule the runner kills the server, waits for expiry and compares every key on restart against an independent reconstruction of accepted writes. These containers share a Linux ARM64 VM. RAM-backed NVMe/TCP targets do not establish physical SSD latency or power-loss durability.

The [six-second check](results/docker-cycle-nativecheck.jsonl) uses 7,820 records on a 64 MiB target. The five-minute comparison uses the same workload plus [the independent client CPU observer](pulse.md). Both comparisons run native TLS first. Trial order, host scheduling and the shared guest can affect the measurements.

## Six-second runs

In these tables `mtls` is direct mutual TLS and `peer` is mutual TLS through HAProxy with busy polling. Both clients use the same private bridge. The sixth second accounted for 2,713 of the 3,030 late native GETs. The short run had no observer, so its timing cannot establish the cause.

| Rate | Path | GET p99 µs | GET p99.9 µs | SET p99 µs | Late GETs | Blocked | RTT only | Refused |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 16,000 | mtls 1 | 27,951.1 | 57,212.9 | 28,082.2 | 3,030 | 2,049 | 867 | 0 |
| 16,000 | peer 1 | 95.4 | 555.0 | 192.3 | 202 | 37 | 139 | 0 |

An [earlier pilot](results/docker-native-pilot.json) measured 74.0 µs GET p99 with all 96,000 commands accepted. Its report failed after recovery because the validator expected a trailing hyphen on the parsed route. The client ledger matched the independent replay. The runner did not save its final reopen metadata. This incomplete pilot is separate from the verified comparisons and their totals.

## Five-minute comparison

The [five-minute results](results/docker-cycle-native.jsonl) include all scheduled requests. Native means direct mutual TLS and Poll means HAProxy with one polling worker. CPU figures are average cores during preload, connection setup and the timed run. Server-side intervals include the control exchange. They exclude the SPDK target. The GET RTT column starts when the client sends the request, while the service goal includes dispatch delay and any wait behind an earlier reply. See [the observer protocol](pulse.md#reading-the-timing-tables) for the three slow-exchange classes.

Native TLS reached **114.9 µs scheduled GET p99** in this run. All 4,080,000 GETs and 720,000 SETs succeeded. One operation drained 6.513 µs past the deadline. The final state included 488 expired keys. The remaining 7,332 values matched byte for byte after process loss. The worst one-second GET p99 was 31.785 ms. The five worst seconds, numbers 36, 96, 156, 216 and 276, all intersected the same second of the wall-clock minute observed in earlier tests. The client saw 20,971 late GETs, including 9,484 outside the ten windows overlapping second 13. Removing the proxy preserves this recurring stall.

| Worker | GET p99 µs | GET p99.9 ms | SET p99 µs | Seconds over budget | Late GETs | Peak backlog | Peak queue | Client peak KiB, first → last | Refused |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 114.9 | 8.88 | 260.4 | 19 | 20,971 | 2 | 35 | 68,456 → 69,860 | 0 |
| Poll | 226.3 | 10.65 | 407.0 | 42 | 37,274 | 383 | 22 | 68,520 → 68,772 | 0 |

| Path | Server CPU | Proxy CPU | Client CPU | GET p50 µs | GET RTT p99 µs | Worst second p99 ms | Drain µs | Verified after restart |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 3.99 | 0.00 | 2.99 | 37.5 | 101.9 | 31.785 | 6.5 | 7,820 |
| Poll | 3.98 | 1.00 | 2.99 | 47.9 | 194.3 | 40.239 | 2.3 | 7,820 |

| Path | Clock gaps | Worker gaps | Shared gaps | Total shared ms | Slow exchanges | Late followers | Follower wait (s) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Native | 6 | 10 / 7 | 4 | 32.25 | 80 / 83 / 364 | 1,211 / 1,597 / 3,764 | 17.78 / 21.93 / 45.42 |
| Poll | 6 | 7 / 7 | 3 | 20.81 | 60 / 53 / 352 | 889 / 1,628 / 4,523 | 17.10 / 33.44 / 55.86 |

| Path | Minute | Shared gap start (s) | Clock second | Shared gap (ms) | Sockets | Worst second | GET p99 then (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Native | 1 | 35.090 | 13.356 | 5.90 | 20 | 36 | 31.785 |
| Native | 2 | — | — | — | — | 96 | 20.644 |
| Native | 3 | 155.090 | 13.356 | 7.06 | 20 | 156 | 31.195 |
| Native | 4 | 197.059 | 55.324 | 6.55 | 20 | 216 | 22.381 |
| Native | 5 | 275.200 | 13.465 | 12.73 | 20 | 276 | 24.445 |
| Poll | 1 | — | — | — | — | 23 | 34.341 |
| Poll | 2 | 83.046 | 13.415 | 8.53 | 20 | 84 | 40.239 |
| Poll | 3 | — | — | — | — | 144 | 37.421 |
| Poll | 4 | — | — | — | — | 204 | 16.482 |
| Poll | 5 | 263.013 | 13.382 | 6.18 | 20 | 264 | 22.872 |

| Path | Starts in second 13 | Most starts in another second | Late followers | Follower wait (s) | Overlapping windows | Late GETs elsewhere | Share of all GETs | Slow RTT floor elsewhere |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 366 | 39 | 5,350 | 79.08 | 10 | 9,484 | 0.23% | 2,890 |
| Poll | 321 | 66 | 5,621 | 97.50 | 10 | 22,728 | 0.56% | 16,192 |

Both paths passed the aggregate target of GET p99 under 250 µs with no failed writes. Direct TLS used about one fewer CPU core on the server side and recorded 16,303 fewer late reads. The peak backlog fell from 383 to two at the sampled second boundaries. This does not measure the largest queue inside a second. Neither run held every second under budget. Earlier [polling runs](stream.md) varied widely. Repeat in reverse order without the observer on dedicated hosts before choosing the deployment default.

## Larger working set

The [four-controller trial](results/docker-cycle-multidrive.jsonl) runs native TLS on the same four owners. Each owner has its own 1 GiB RAM-backed NVMe/TCP controller and 81,920 index positions. The load generator preloads 300,000 records. A durable SET uses one to three data pages plus a commit page during serial preload. The empty log has one setup page per owner. The 93% cleaning trigger, packing, rotating writes and expiration policy match the smaller experiment. This changes the device count, size and population together. It cannot isolate the effect of adding a drive.

| Worker | GET p99 µs | GET p99.9 ms | SET p99 µs | Seconds over budget | Late GETs | Peak backlog | Peak queue | Client peak KiB, first → last | Refused |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 632.8 | 219.68 | 1,224.7 | 42 | 58,306 | 3,403 | 78 | 77,608 → 78,048 | 0 |

| Path | Server CPU | Proxy CPU | Client CPU | GET p50 µs | GET RTT p99 µs | Worst second p99 ms | Drain µs | Verified after restart |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 3.84 | 0.00 | 2.73 | 43.4 | 222.2 | 311.951 | 0.0 | 300,000 |

| Path | Clock gaps | Worker gaps | Shared gaps | Total shared ms | Slow exchanges | Late followers | Follower wait (s) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Native | 29 | 45 / 39 | 23 | 215.12 | 290 / 276 / 1,003 | 2,736 / 2,390 / 24,837 | 241.11 / 206.93 / 2,634.59 |

| Path | Minute | Shared gap start (s) | Clock second | Shared gap (ms) | Sockets | Worst second | GET p99 then (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Native | 1 | 1.060 | 13.694 | 13.94 | 20 | 1 | 248.513 |
| Native | 2 | 60.754 | 13.388 | 8.93 | 20 | 100 | 76.153 |
| Native | 3 | 120.911 | 13.546 | 9.42 | 20 | 121 | 311.951 |
| Native | 4 | 180.727 | 13.362 | 7.57 | 20 | 181 | 61.080 |
| Native | 5 | 241.018 | 13.653 | 24.95 | 20 | 241 | 200.278 |

| Path | Starts in second 13 | Most starts in another second | Late followers | Follower wait (s) | Overlapping windows | Late GETs elsewhere | Share of all GETs | Slow RTT floor elsewhere |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 1,215 | 87 | 25,692 | 2,999.01 | 10 | 21,124 | 0.52% | 0 |

All 4.8 million requests finished within the five-minute schedule. The preload contained 1,331,256,320 value bytes. Its data pages, individual commits and setup pages account for 900,019 pages, about 85.8% of the four namespaces. Of the 720,000 durable SETs, 45,000 requested expiry. At the end, 17,019 keys had an expiring last version. After SIGKILL, startup through the authenticated INFO reply took 6.819 seconds. All 282,981 surviving values matched and all 17,019 expected absences were confirmed. Verification time is separate from startup time.

| Owner | Initial records | Final expirations | Keys checked | 4 KiB pages written |
|---|---:|---:|---:|---:|
| 0 | 74,689 | 4,279 | 74,689 | 968,720 |
| 1 | 75,052 | 4,347 | 75,052 | 976,047 |
| 2 | 74,880 | 4,152 | 74,880 | 973,455 |
| 3 | 75,379 | 4,241 | 75,379 | 978,703 |

After process loss, controller write counters totaled 15,961,804,800 bytes, exactly matching the 3,896,925 pages reported by the server before the kill. The engine reported 4,666,048,416 logical bytes including record headers and keys. These counters include preload and give **3.42× engine write amplification**. They cannot establish NAND write amplification or drive wear.

**This larger run missed the latency goal.** Of 58,306 late GETs, 37,182 arrived in ten one-second windows intersecting wall-clock second 13. The worst backlog at a second boundary reached 3,403 commands. Of the 3,096.7 seconds of late GET dispatch delay summed across sockets, 3,090.2 seconds came from waiting for a preceding reply. Slow exchanges propagated into later requests. Server-side TCP counters also increased by 109 retransmitted segments and client counters by three. Those counters cover the whole network namespace, including the control connection and NVMe/TCP traffic on the server. They do not identify which exchanges were affected.

The [instrumented repeat](owner-watch.md) compares pauses across four owners, two client workers and the independent observer. The same-VM test leaves VM scheduling, client delays, storage and network stalls entangled. Repeat with a separate load host, record socket and storage owner progress on the server and keep the slower runs. Reverse the order of the two TLS paths and include uninstrumented trials. Keep the existing deployment defaults until the comparison is repeatable.

## Reproduction and tests

The Linux [native TLS regression test](../tests/native_tls.py) also exercises the handshake worker when an extra CPU is available. It repeats credential rejection, the AUTH gate, fragmented pipelines, output backpressure, process loss, slot reuse and recovery. It holds 24 partial negotiations during a fresh authenticated command and then stops the server with those peers still connected.

The Linux `tls_client_limit` test fills the global 512-client limit while the worker is enabled. One authenticated observer stays connected, and 511 partial handshakes take the remaining slots. Sixteen extra connections must close without entering TLS. A durable SET and GET must still succeed on the observer. The test closes all partial connections, checks the abandoned count and authenticates a fresh client. It repeats three times per layout. With the default pending limit there is still one pending slot free, so this exercises the overall connection limit separately from [pending admission](#pending-connections).

The test needs two allowed CPUs and a soft descriptor limit of at least 1,024. It runs one owner and, when possible, up to four owners plus the worker. The ARM64 Linux fixture passed five consecutive runs on one and four owners and separate runs on two and three owners. A single owner layout with the worker exercised 1,533 abandoned handshakes and 48 additional refusals across its three rounds. This check uses temporary files and loopback. It does not measure scheduled latency.

```sh
ctest --test-dir build -R '^tls_client_limit$' --repeat until-fail:5 --output-on-failure
```

The file-backed suite also passed under GCC ThreadSanitizer in the ARM64 Linux fixture with `TSAN_OPTIONS=halt_on_error=1`. The exercised modes included one and two owners using the worker. To repeat with a Linux toolchain that supplies the runtime, run from the source directory.

```sh
cmake -S . -B build-handshake-tsan -DCMAKE_CXX_COMPILER=g++ \
  -DCMAKE_CXX_FLAGS="-fsanitize=thread -fno-omit-frame-pointer -fno-pie -no-pie -g"
cmake --build build-handshake-tsan --target towerd --parallel 3
TSAN_OPTIONS=halt_on_error=1 python3 -B tests/native_tls.py ./build-handshake-tsan/towerd
TSAN_OPTIONS=halt_on_error=1 python3 -B tests/native_tls.py ./build-handshake-tsan/towerd --client-limit
```

Use [the allocator image](allocator.md#reproduce) with at least twelve allowed CPUs, enough guest memory for the 5 GiB SPDK pool and the clients, and an empty output directory. The first two suites use one controller. The last creates four RAM devices. The first attempt at the larger fixture stopped on a Python import conflict before loading any keys. The common controller setup now lives in [the SPDK fixture](../tests/spdk_group.py).

```sh
set -eu
out=$(mktemp -d)
for suite in nativecheck native multidrive
do
    bash ci/cycle_wire.sh "$out" "cycle-$suite"
done
for log in "$out"/cycle-native-*/client "$out"/cycle-nativepoll1-*/client "$out"/cycle-multidrive-*/client
do
    python3 -B tools/stream_check.py "$log"
done
```

Regenerate tables from saved data with `python3 -B ci/wire_report.py --nativecheck`, `--native` and `--multidrive`. [Report tests](../tests/cycle_results.py) check routes, server settings, schedules, per-owner recovery counts, independent version digests and controller totals.

Run `ctest --test-dir build -R '^native_tls$' --output-on-failure` with OpenSSL, its command-line tools and Python available. [The test](../tests/native_tls.py) creates short-lived certificates for loopback. It checks startup rejection, plaintext attempts, missing and untrusted client certificates, TLS 1.2, AUTH failure, partial handshakes, idle clients awaiting AUTH, protocol fragmentation, shared pending limits, repeated AUTH, slot release, a slow reader with 12 MiB of pipelined values, ordered QUIT and crash recovery. The separate `python3 -B tests/native_tls.py ./build/towerd ./build/latency` test also requires redis-py and exercises both benchmark clients and the high end of the 100B key ID range.
