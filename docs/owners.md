# Pinned SPDK owners on one namespace

The [multi-controller option](nvme-set.md) extends native shard ownership to separate devices. This page describes the single-controller controls.

The native `towerd` experiment uses one SPDK queue pair per owner. The [Seastar experiment](runtime.md) remains single-shard. Both use Linux TCP for Redis clients. The native experiment tests whether independent publication and checkpoint work can keep GET latency predictable under concurrent writes. The single-shard default stays in place.

## Storage layout and startup

Use only a fresh, disposable, exclusively assigned namespace. TowerDB has no distributed writer lock on raw storage. The Docker procedure below creates a RAM-backed test namespace and passes through no host devices.

* Use a Linux SPDK build with `--reactor --shards N` and an explicit `--nvme-tcp` or `--nvme-pcie` transport. N ranges from 2 to 64 and requires at least N allowed CPUs and N available queue pairs. The tested transport is NVMe/TCP. The server uses namespace 1. Index capacity, read depth, checkpoint memory and cache size are per owner.
* The [transport](../src/nvme.cpp) connects once. Each reactor pins to a separate logical CPU from the original affinity mask. The main thread shares the first CPU and services the controller admin queue through parallel recovery, operation and shutdown. It allocates all queue pairs before parallel execution and frees them serially after the threads join. Each reactor alone processes its I/O completions. A failure fences the process.
* For P complete 4 KiB pages, owner i gets floor(P/N) contiguous pages starting at i × floor(P/N). Tail pages remain unused. Every synchronous transfer, gather, asynchronous read and commit translates shard-local addresses to namespace LBAs. Each region has its own two commit pages and two banks. A namespace flush may persist another owner's data as well. Each durable writer still waits for both of its own barriers.
* The [commit format](../src/engine.cpp) uses `TOWERS01` for slices. It keeps the original descriptor fields through byte 39 and adds three little-endian 64-bit fields at offsets 40, 48 and 56 for P, N and i. CRC32C covers the layout. The single-shard and file format remains `TOWER001`. A valid alternate with a conflicting layout fences recovery even if the other slot is newer. A torn alternate permits recovery from the remaining valid descriptor.
* Use `--initialize` exactly once. The server first checks both commit pages in every slice for zeros. This check cannot establish that the rest of the device is empty. It publishes empty descriptors in order starting at owner zero. An interrupted format can leave a partial group. A partial group with missing descriptors fails startup and cannot be reformatted in place through this option. Never erase a device to work around a failed open.
* Omit `--initialize` on restart. A [replacement restore](replacement.md#verification-and-publication-order) guards owner zero before writing records and publishes its descriptor last. The server validates every layout before parallel replay and waits for every owner before listening. The server rejects a different owner count or mismatched layout. Ordinary file tools cannot open raw slices directly. There is no online resharding or automatic repair.

For stopped namespaces, the [offline exporter](operations.md#offline-spdk-export) converts each validated slice to a file-backed recovery image. It preserves the owner order and committed generation.

## Forwarding and publication

The [socket owner](server.md#multicore-file-reactors) retains authentication, protocol state and the connection. Key routing uses the upper 16 hash bits modulo N. Cross-owner multi-key commands return CROSSSLOT. The [inbox](../src/reactor_group.hpp) limits each destination to 256 queued and in-flight transfers together. Each pass accepts up to 16 forwarded requests. A stable reply target on the executing owner lives through read completion or final publication even after the socket disappears. A disconnected writer can therefore still commit. SIGTERM stops admission, waits for all producers, drains existing work and then drains the last inbox entries before teardown.

During asynchronous publication the owner retains the previous key and logical byte counts. INFO and DBSIZE combine independently refreshed per-owner snapshots. They provide no atomic cross-shard snapshot. INFO exposes `reactor_I_cpu`, `reactor_I_keys`, `reactor_I_forwarded`, `reactor_I_inflight`, `reactor_I_publishing`, `reactor_I_async_gets` and `reactor_I_async_commits` for each owner I. Forwarded counts include preload operations. Unprefixed read-depth, scheduling and asynchronous counters describe the accepting reactor. Keys, page transfers, checkpoint switches, commit generations, cache counts and command totals cover the group. Use [multicore tracing](routes.md) to follow transfers. GET profiling and the original single-owner trace still require one owner.

The [integration suite](../tests/spdk_group.py) delays each write completion by 300 ms. It observes a remote MSET in flight, checks published counts from another socket, completes an independent 8 KiB GET and verifies ordering of a dependent GET and a pipelined reply. It disconnects another writer during publication, terminates the process and verifies both updates after reopening. The two- and four-owner tests also exercise RESP3, wrong owner counts, attempted reinitialization, redis-py and redis-cli. The [engine tests](../tests/engine.cpp) cover changed geometry, wrong shard identity, mixed descriptors and torn alternates.

### Relaxed durability and idle controllers

The four-owner test rejects an affinity mask containing only three CPUs. It then writes one 256-byte binary key and 8 KiB value per owner in periodic mode with a 5 ms interval. It waits for all four published generations before SIGKILL. A buffered reopen idles for 13 seconds, past the test target's 10-second keep-alive timeout, before uncached reads check all four values. Four replacements leave the generation count unchanged until graceful shutdown. A durable reopen verifies four additional generations and the complete replacement values. The test only checks already published periodic writes and clean shutdown of the buffered path. Either relaxed mode can lose acknowledged writes after an abrupt stop.

## Scheduled arrivals

Each pass starts a fresh 512 MiB RAM-backed SPDK NVMe/TCP namespace in an ARM64 Linux Docker VM. The target uses CPU 1. The native server uses the first N CPUs of 2, 4, 6 and 8. Sixteen authenticated loopback connections share CPUs 10 and 11. The total index budget is 8,192 keys, the page cache is off and the durable workload uses 4,096 numbered keys with 8 KiB values. Each owner has eight foreground read slots, asynchronous writes and checkpoint reads, selective mirroring, work budgets and a limit of eight queued SETs per group. Additional owners increase aggregate queue depth, split the storage space into smaller banks and add message passing.

The [client](../tools/latency.cpp) preloads every key, then schedules 32,000 operations/s for six seconds at 85% reads and 15% writes. Hot directs 90% to 128 keys. Every reply is checked. Timed writes use the preload bytes. After measurement the client writes a distinct value to one key in each shard, waits for every acknowledgment and kills the server. On restart it compares all 4,096 complete values, including those last writes.

GET and SET times in µs start at scheduled arrival and end at verified reply. Dispatch measures lateness before sending a GET. RTT includes sending and verifying a GET. Percentiles are histogram estimates and cannot be added. In window counts requests finishing by the six-second deadline. CPU µs/op includes server time for preload and setup divided by preload plus timed commands. The [report checker](../tests/owners_report.py) verifies the workload, arrival accounting, per-owner GETs, commits and checkpoint switches.

### First comparison

[First series](results/docker-owners.jsonl) before tightening key count publication during a forwarded GET that polls another writer to completion.

| Mix | Owners | Pass | GET P50 | GET P99 | GET P99.9 | Dispatch P99 | RTT P99 | SET P99 | In window | Forwarded | Switches | CPU µs/op |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform | 1 | 1 | 53.2 | 1,583.1 | 3,452.9 | 1,138.7 | 574.5 | 1,921.0 | 191,998 | 0 | 2 | 26.93 |
| uniform | 2 | 1 | 73.7 | 195.8 | 506.9 | 71.8 | 169.0 | 326.7 | 191,995 | 96,701 | 4 | 36.61 |
| uniform | 4 | 1 | 100.1 | 1,468.4 | 7,905.3 | 1,065.0 | 356.9 | 1,288.2 | 191,990 | 148,118 | 8 | 47.94 |
| uniform | 4 | 2 | 99.8 | 526.3 | 4,374.5 | 189.4 | 321.5 | 769.0 | 191,996 | 147,072 | 8 | 50.54 |
| uniform | 2 | 2 | 88.3 | 239,861.8 | 265,289.7 | 239,599.6 | 729.1 | 241,434.6 | 192,000 | 99,057 | 4 | 40.54 |
| uniform | 1 | 2 | 57.0 | 474.1 | 1,728.5 | 104.8 | 365.1 | 730.1 | 191,999 | 0 | 2 | 26.57 |
| hot | 1 | 1 | 58.0 | 4,931.6 | 20,709.4 | 4,538.4 | 452.1 | 5,218.3 | 191,996 | 0 | 2 | 26.52 |
| hot | 2 | 1 | 76.5 | 216.8 | 455.7 | 74.2 | 187.9 | 355.3 | 191,996 | 97,570 | 4 | 38.20 |
| hot | 4 | 1 | 98.0 | 276.0 | 1,828.9 | 81.5 | 218.4 | 398.3 | 191,998 | 149,657 | 7 | 46.30 |
| hot | 4 | 2 | 97.5 | 461.8 | 20,185.1 | 145.9 | 239.4 | 618.5 | 191,998 | 146,403 | 7 | 45.18 |
| hot | 2 | 2 | 126.8 | 98,697.2 | 111,542.3 | 98,304.0 | 1,749.0 | 99,090.4 | 191,994 | 98,538 | 4 | 44.52 |
| hot | 1 | 2 | 58.4 | 477.7 | 1,892.4 | 98.7 | 390.7 | 721.9 | 191,995 | 0 | 2 | 26.77 |

The first two-owner passes reached 195.8 µs uniform and 216.8 µs hot. Their repeats reached 239.9 ms and 98.7 ms. The two slow repeats spent 99.1% and 97.9% of summed GET time waiting to dispatch. Of that dispatch time, 99.91% and 99.85% elapsed before the preceding reply on that connection finished. This measures accumulated backlog. It cannot identify whether the first slow request stalled in a reactor, the client, the TCP target or the host scheduler. All 192,000 requests in the worst uniform pass still completed before the six-second deadline.

The first development run stopped after a wrong-layout rejection raced between multiple owners. Ordered preflight now gives a deterministic error. A later four-owner Redis comparison generated a two-owner key pair and received CROSSSLOT. The comparison now hashes both keys with the actual owner count. The two full timing series use separate fresh targets. The development runs are excluded.

### Repeat with the publication fix

[Second series](results/docker-owners-repeat.jsonl) with the same workload. The beginning overlapped local sanitizer testing on the host. The Docker VM does not provide dedicated physical cores. The two series cannot isolate the effect of the snapshot change.

| Mix | Owners | Pass | GET P50 | GET P99 | GET P99.9 | Dispatch P99 | RTT P99 | SET P99 | In window | Forwarded | Switches | CPU µs/op |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform | 1 | 1 | 50.2 | 899.1 | 2,478.1 | 476.2 | 477.7 | 1,224.7 | 191,997 | 0 | 2 | 26.77 |
| uniform | 2 | 1 | 93.8 | 28,770.3 | 50,724.9 | 28,409.9 | 608.3 | 28,737.5 | 191,996 | 97,701 | 4 | 40.85 |
| uniform | 4 | 1 | 234.0 | 290,455.6 | 314,048.5 | 289,931.3 | 2,142.2 | 291,504.1 | 191,988 | 147,247 | 8 | 70.58 |
| uniform | 4 | 2 | 166.9 | 44,761.1 | 55,902.2 | 44,302.3 | 1,898.5 | 43,778.0 | 191,996 | 146,118 | 8 | 64.20 |
| uniform | 2 | 2 | 89.2 | 183,238.7 | 195,559.4 | 182,976.5 | 628.7 | 184,811.5 | 191,999 | 97,571 | 4 | 40.29 |
| uniform | 1 | 2 | 68.0 | 18,972.7 | 28,999.7 | 18,579.5 | 1,089.5 | 19,202.0 | 191,988 | 0 | 2 | 28.15 |
| hot | 1 | 1 | 61.4 | 38,338.6 | 71,958.5 | 37,748.7 | 689.2 | 37,879.8 | 190,518 | 0 | 2 | 27.13 |
| hot | 2 | 1 | 78.6 | 4,956.2 | 15,843.3 | 4,513.8 | 373.8 | 5,095.4 | 191,996 | 97,522 | 4 | 37.63 |
| hot | 4 | 1 | 102.8 | 13,254.7 | 42,991.6 | 12,812.3 | 452.1 | 14,041.1 | 191,996 | 152,122 | 7 | 49.31 |
| hot | 4 | 2 | 98.9 | 820.2 | 3,493.9 | 421.9 | 374.8 | 1,101.8 | 191,997 | 144,365 | 7 | 48.80 |
| hot | 2 | 2 | 83.3 | 6,553.6 | 19,333.1 | 6,094.8 | 501.2 | 6,733.8 | 191,999 | 98,216 | 4 | 38.76 |
| hot | 1 | 2 | 61.4 | 1,697.8 | 4,882.4 | 1,290.2 | 547.8 | 2,039.8 | 191,997 | 0 | 2 | 26.67 |

Together the 24 trials verified 4,608,000 timed replies with zero rejections. Of those, 4,606,422 finished in the scheduled windows. The server recorded 1,963,978 forwarded commands including preload, 108 bank switches and 98,304 matching values across 24 reopens. Only two passes met the 250 µs scheduled GET P99 target, both on two owners in the first series. All 12 repeat passes missed. Four owners consumed more server CPU per request than one or two in every matched trial. These data do not establish a scaling benefit or select a production runtime.

Keep multicore opt-in. The [follow-up comparison](routes.md) records the first late reply on each connection, varies client CPU allocation independently and times both transfers between reactors. Repeat on dedicated hardware with separate client and server hosts. A process kill leaves the target powered. Physical NVMe power cuts, hardware wear, production-sized populations, TLS between hosts and multicore backup remain separate qualification work.

## Reproduce

Use the [SPDK image](../ci/Dockerfile) with CPUs 0 through 11 available. The [runner](../ci/stall.sh) and [fixture](../tests/spdk_group.py) use disposable memory and loopback only. These commands start fresh servers, kill test processes and recreate the synthetic namespace for each trial.

```sh
docker build --target spdk -t towerdb-spdk -f ci/Dockerfile .
docker run --rm --network none -v "$PWD:/src:ro" towerdb-spdk bash /src/ci/stall.sh owners-test
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" towerdb-spdk bash /src/ci/stall.sh owners > "$out/owners.log"
sed -n 's/^RESULT //p' "$out/owners.log" > "$out/owners.jsonl"
python3 -B tests/owners_report.py "$out/owners.jsonl"
python3 -B tests/owners_report.py
```
