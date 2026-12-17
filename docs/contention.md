# Four SPDK owners under CPU contention

**The controlled repeat reproduced the backlog. All twelve servers exited cleanly and the original request failure remains unexplained.** Across [2,304,000 scheduled operations](results/docker-contention.jsonl), the client verified every reply. Every owner wrote a distinct version marker. Across all twelve restarts, all 49,152 keys matched, including the markers. All twelve GET P99s were above 250 µs.

The two isolated controls were close to the latency target, at 258.6 and 257.3 µs. Sharing only the target CPU produced 488 and 52 ms. Sharing only the first owner produced 2.17 and 185 ms. In both cases the backlog largely drained inside the scheduled window. Completing the offered work within six seconds can hide long individual delays.

With the two client CPUs busy, GET P99 reached 4.56–5.33 seconds. Loading the target and first owner together produced 10.75–12.40 seconds. Loading all four CPUs produced 29.19–31.17 seconds. In each of the latter two runs 163,109 of 163,122 GETs waited for the preceding reply on their connection. The P99 round trip after dispatch was 24–29 ms. Scheduled latency can grow far beyond the socket timeout when clients fall behind before sending.

Keep the load generator and SPDK pollers on separate, unshared CPUs when measuring service capacity. Record both scheduled and round-trip latency. This experiment controls CPU competition in a VM. It cannot reproduce the storage, memory and networking effects of running two complete SPDK fixtures.

## Scope

In an [earlier run](appends.md#recovery-under-load) two SPDK fixtures overlapped. A request failed and the four-owner process did not exit within twelve seconds. That client could not distinguish a timeout, early close or mismatched response. The [current client](../tools/latency.cpp) records the first failure with the connection, sequence and command. The plain TCP [connection](../tools/latency_connection.hpp) has a five-second timeout per blocking socket call. The load generator has a separate ninety-second process deadline including preload. The server still has twelve seconds to exit after SIGTERM.

These trials used one isolated Linux ARM64 Docker VM, one fresh 512 MiB RAM-backed SPDK NVMe/TCP namespace per run and the default two-bank layout. The [fixture](../ci/route_trial.py) used the original four-owner settings including asynchronous overwrite checks, asynchronous destination writes, deferred mirrors, groups of up to eight SETs, read depth eight and durable publication. Four owners ran on CPUs 2, 4, 6 and 8. The target polled CPU 1. Sixteen authenticated connections shared CPUs 10 and 11. The load generator preloaded 4,096 keys of the form `bench:123` with 8 KiB values. Each six-second schedule offered 163,122 GETs and 28,878 SETs, 32,000 operations/s, uniformly distributed. This uses shorter keys and lower physical occupancy than the [combined relocation tests](coalesce.md).

The [CPU competitors](../ci/contention.py) use ordinary Linux scheduling. Each pinned process runs a busy loop without storage or network traffic. It starts before preload and stays active through shutdown. The harness verifies affinity, records CPU ticks and checks liveness. It removes all competitors before restart. The first four settings run in order and then in reverse. A second series runs clients, both, both and clients to separate the two sides of the shared case.

| Setting | Additional busy processes |
|---|---|
| alone | None |
| target | One on the target CPU |
| first | One on CPU 2, shared by owner zero and controller admin |
| shared | One each on CPUs 1, 2, 10 and 11 |
| clients | One each on CPUs 10 and 11 |
| both | One each on CPUs 1 and 2 |

## Timing and verification

GET and SET times in the first table start at scheduled arrival. Good operations/s includes time to drain late requests. Dispatch includes time waiting for the preceding reply on the same connection. Blocked GETs count arrivals that had to wait for that reply. GET RTT starts when the client begins the request. Percentiles of separate intervals do not add. Server and client CPU include preload and exclude restart. Peer CPU sums competitor time through the last marker write. Shutdown runs from sending SIGTERM to observing process exit. The caller first checks the workload, drains the client and writes a marker per owner. The [report](../ci/contention_report.py) checks counters, active competitors, clean exit and recovery.

| Case | Peer CPU s | GET P99 ms | GET P99.9 ms | Worst GET ms | SET P99 ms | In window | Drain ms | Good ops/s | Shutdown ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| alone-1 | 0.00 | 0.26 | 0.43 | 1.66 | 0.41 | 191,995 | 0.12 | 31,999 | 36.22 |
| target-1 | 3.75 | 487.59 | 495.45 | 499.09 | 487.06 | 191,996 | 0.18 | 31,999 | 69.14 |
| first-1 | 6.23 | 2.17 | 6.61 | 9.27 | 2.56 | 191,993 | 0.52 | 31,997 | 67.32 |
| shared-1 | 147.44 | 29,192.36 | 29,695.67 | 29,885.20 | 29,192.36 | 32,473 | 29,884.98 | 5,350 | 64.52 |
| shared-2 | 154.49 | 31,172.07 | 31,708.94 | 31,863.17 | 31,172.07 | 31,830 | 31,862.99 | 5,071 | 79.00 |
| first-2 | 6.13 | 184.55 | 195.04 | 198.29 | 185.86 | 191,988 | 1.56 | 31,992 | 38.71 |
| target-2 | 3.77 | 51.77 | 63.96 | 68.26 | 52.89 | 191,924 | 1.86 | 31,990 | 67.42 |
| alone-2 | 0.00 | 0.26 | 3.76 | 7.39 | 0.42 | 191,997 | 0.08 | 32,000 | 68.59 |
| clients-1 | 29.80 | 5,326.77 | 5,419.04 | 5,442.84 | 5,326.77 | 103,399 | 5,442.99 | 16,779 | 65.65 |
| both-1 | 24.40 | 10,754.20 | 11,140.07 | 11,268.88 | 10,737.42 | 64,919 | 11,268.84 | 11,118 | 79.69 |
| both-2 | 26.65 | 12,398.36 | 12,784.24 | 12,888.26 | 12,415.14 | 62,912 | 12,888.23 | 10,165 | 65.64 |
| clients-2 | 27.86 | 4,555.01 | 4,655.68 | 4,707.03 | 4,563.40 | 116,786 | 4,707.00 | 17,932 | 34.31 |

| Case | Dispatch P99 µs | GET RTT P99 µs | Blocked GETs | Server CPU s | Client CPU s | GC commits | Appends | Forwarded |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| alone-1 | 97.8 | 220.4 | 153 | 11.14 | 5.22 | 8 | 8,186 | 146,742 |
| target-1 | 487,063.6 | 3,547.1 | 136,961 | 21.70 | 2.81 | 8 | 8,184 | 146,478 |
| first-1 | 1,722.4 | 1,010.7 | 35,879 | 10.32 | 4.73 | 8 | 8,185 | 147,889 |
| shared-1 | 29,192,355.8 | 24,018.9 | 163,109 | 74.29 | 1.99 | 8 | 8,186 | 147,853 |
| shared-2 | 31,172,067.3 | 29,032.4 | 163,109 | 76.48 | 1.80 | 8 | 8,186 | 147,905 |
| first-2 | 184,287.2 | 1,073.2 | 51,955 | 10.68 | 4.44 | 8 | 8,185 | 148,055 |
| target-2 | 51,314.7 | 3,199.0 | 117,626 | 20.99 | 3.03 | 8 | 8,183 | 146,834 |
| alone-2 | 98.2 | 213.5 | 383 | 10.67 | 5.07 | 8 | 8,186 | 146,270 |
| clients-1 | 5,326,766.1 | 1,097.7 | 157,752 | 9.27 | 1.99 | 8 | 8,186 | 147,097 |
| both-1 | 10,754,195.5 | 25,821.2 | 163,074 | 30.50 | 2.46 | 8 | 8,184 | 147,702 |
| both-2 | 12,398,362.6 | 30,015.5 | 163,094 | 32.24 | 2.44 | 8 | 8,186 | 147,080 |
| clients-2 | 4,555,014.1 | 1,116.2 | 128,837 | 9.81 | 2.54 | 8 | 8,186 | 147,696 |

## Shutdown during a write

The timing trials stopped the server after the client finished. A [separate drill](../ci/contended_shutdown.py) closes four writer sockets with no replies and sends SIGTERM immediately afterward. One MSET per owner inserts two distinct maximum-sized records. A delayed SPDK device holds each write completion for 300 ms.

An initial attempt to observe all owners through INFO missed the observation window. INFO itself queues behind a publication on the local owner. Instead the drill checks the lower RAM device for 48 KiB of writes in less than 300 ms. Each owner can submit only its first three-page extent in this interval. All four must therefore have started. The drill also checks that no writer socket has a reply before closing it. The [observations](results/docker-contended-shutdown.txt) include the disconnect and shutdown timings.

| Additional load | Remote writers | Disconnected by | Shutdown | Values verified after reopen |
|---|---:|---:|---:|---:|
| None | 3 of 4 | 84.0 ms | 853.6 ms | 8 of 8 |
| Target, owner zero and both client CPUs | 3 of 4 | 84.8 ms | 882.3 ms | 8 of 8 |

The main process finished accepted work on shutdown. These eight values per run had no observed acknowledgment before disconnect. They are separate from the timed workload and the [acknowledged-write recovery checks](coalesce.md#recovery).

## Reproduce

Run the [SPDK fixture](ring.md#reproduce) by itself with at least twelve logical CPUs visible to Docker. The test creates a RAM-backed target inside an isolated container. No host storage device is passed through.

```sh
out=$(mktemp -d)
for series in contend contend-pairs contend-stop; do
    docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh "$series"
done
python3 -B ci/contention_report.py "$out" --save "$out/summary.jsonl"
python3 -B ci/contention_report.py docs/results/docker-contention.jsonl
python3 -B tests/contention_results.py
```
