# Crossing the Docker Desktop network with the same database

**Keep the native runtime as the default.** Moving the client across the Docker Desktop port forward exposed large stalls with both servers. Their order changed on repeat. Seastar met the 250 µs scheduled GET p99 goal once in the Linux guest. No configuration met it twice. The experiment gives us a repeatable way to verify recovery across runtimes and to test how much client delay affects a result.

## What this measures

The [driver](../ci/desktop_path.py) used macOS and the Linux ARM64 guest on **one computer**. A macOS client crossed the Docker Desktop port forward. A Linux client in the guest reached the same TLS proxy at its bridge address. The macOS client used two unpinned workers. The Linux client used two workers on guest CPUs 10 and 11. Moving the client changes its binary, scheduler, TCP stack and network path together. This cannot measure any one of those effects separately. It also cannot establish latency between independent hosts.

Each row starts with a fresh 64 MiB **RAM** namespace behind the [SPDK NVMe/TCP target](../ci/desktop_trial.py) on CPU 1. The target and database listeners stay on guest loopback. HAProxy on CPU 3 terminates mutual TLS and forwards to one database owner on CPU 2. Only the proxy has a port published on the host, bound to `127.0.0.1`. The controller checks that mapping, the number of sessions and proxy errors. The test generates temporary credentials and requires AUTH.

Both server binaries use the same storage engine, durable commits, a circular log with a 93% reclamation threshold, packed relocation, asynchronous expiry and groups of up to eight writes. Seastar runs a single shard. The container denied real-time scheduling and the performance event stall detector, so Seastar reported the POSIX timer fallback. This comparison has no native TLS endpoint and no physical SSD.

Each client loads 4,100 keys with grouped MSETNX commands. A control session, eight preload sessions and 20 persistent workload connections give 29 authenticated proxy sessions. The timed [workload](stream.md) schedules 4,500 commands/s, 85% reads and 15% durable writes, with mixed record widths, keys through 256 bytes, values through 8 KiB and 100 ms expiry churn. Every latency uses one client's clock. The GET budget is 250 µs from scheduled arrival to verified reply. Peak backlog counts unfinished operations at one-second boundaries. The [exact deadline test](deadlines.md) allows up to 38 late GETs among 3,825 reads in each second. Streaks count consecutive seconds with more than 38 late reads.

## One-minute trials

The first four runs cover both clients and both runtimes. The next four reverse the order. The [retained rows](results/docker-desktop.jsonl) include the per-second measurements and hashes of the binaries and client logs. This series is separate from the [local SPDK totals](validation.md#recent-latency-and-capacity-checks).

| Client | Server | GET p50 µs | GET p99 µs | GET p99.9 ms | Send to reply p99 µs | SET p99 ms | Late GETs | Peak backlog | Missed seconds | Longest streak (s) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Linux | native | 73.2 | 353.3 | 6.898 | 331.3 | 0.530 | 3,921 | 0 | 27 | 7 |
| Linux | seastar | 75.8 | 324.6 | 4.153 | 291.3 | 0.513 | 3,984 | 0 | 37 | 18 |
| Darwin | seastar | 398.3 | 638,582.8 | 796.918 | 7,725.1 | 637.534 | 227,159 | 2,559 | 60 | 60 |
| Darwin | native | 287.2 | 7,282.7 | 73.531 | 4,579.3 | 7.504 | 175,770 | 221 | 60 | 60 |
| Darwin | native | 284.2 | 459,800.6 | 617.611 | 5,972.0 | 461.898 | 172,194 | 2,097 | 60 | 60 |
| Darwin | seastar | 294.4 | 19,202.0 | 77.726 | 5,537.8 | 19.300 | 176,388 | 347 | 60 | 60 |
| Linux | seastar | 53.7 | 219.1 | 9.945 | 199.2 | 0.345 | 1,993 | 1 | 7 | 2 |
| Linux | native | 56.5 | 666.6 | 11.551 | 468.0 | 1.118 | 4,522 | 3 | 19 | 4 |

With the macOS client, the first pair favored native at 7.28 ms versus 638.58 ms. On repeat, Seastar reached 19.20 ms against 459.80 ms for native. All 240 seconds on this path exceeded the budget. The corresponding send-to-reply p99 values ranged from 4.58 to 7.73 ms. Waiting for earlier replies on the same connection can make the delay from scheduled arrival much larger. These are separate percentiles, so subtracting them would give a misleading estimate of queue time.

With a Linux client, Seastar had lower scheduled GET p99 on both passes. Its repeat reached 219.1 µs with 1,993 late reads out of 229,500, below the allowance of 2,295. Even then, seven seconds missed the budget and p99.9 was 9.945 ms. Across two runs, Seastar had 5,977 late GETs compared with 8,443 for native. On the first pass, it had a lower p99 and a longer streak of slow seconds. A single-shard result on one machine does not settle the multicore decision.

The eight schedules completed 1,836,000 GETs and 324,000 durable SETs with zero refusals. Each opposite runtime checked 4,100 keys, for 32,800 final value or absence checks.

## Verifying the restart

After the timed stream, the driver kills the server and keeps the RAM target running. [Offline replay](operations.md#inspecting-a-stopped-nvme-database) checks the selected commit without changing storage. The opposite runtime opens it and checks every value or expected absence against the client's version ledger. The [report](../ci/desktop_report.py) regenerates the ledger independently and checks the end state, settings and schedule. With `--logs` it also verifies the client log hashes and checks the measurements against every original window and summary. This covers process loss with the storage service still powered.

Initial development checks caught two sources of background writes during recovery. Reopening at the default 75% threshold could start cleaning. Reopening at 93% can still commit an expired record's deletion. The driver now retains the original threshold and allows one candidate per synchronous expiry check during recovery. Every extra generation must be explained by a cleaning checkpoint or an expiry deletion. The recorded pages must equal relocation pages plus checkpoint descriptors plus two pages per separate deletion. The drop in indexed keys must equal the expiry count. Writes to the namespace during offline verification always fail the check.

## Short pilot

The [12-second pilot](results/docker-desktop-pilot.jsonl) tested the macOS client with Seastar and reopened the data with the native server. It shared the machine with a separate recovery experiment. Use it as a functional check only.

| Client | Server | GET p50 µs | GET p99 µs | GET p99.9 ms | Send to reply p99 µs | SET p99 ms | Late GETs | Peak backlog | Missed seconds | Longest streak (s) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Darwin | seastar | 1,007.6 | 572,522.5 | 619.708 | 15,204.4 | 572.522 | 45,896 | 2,370 | 12 | 12 |

## Reproduce

Use the [allocator image](allocator.md#reproduce) with at least twelve allowed CPUs and a macOS build of `latency` linked against OpenSSL. Run from the repository root with Docker Desktop. Allow about ten minutes for the full series after building. The container and temporary credentials are discarded. Keep the output directory for independent replay.

```sh
set -eu
out=$(mktemp -d)
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target latency -j4
mkdir "$out/linux"
docker run --rm --network none -v "$PWD:/src:ro" -v "$out/linux:/build" -w /build \
  towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j4 --target latency towerd towerd_seastar towerctl'
python3 -B ci/desktop_path.py "$out/linux" "$out/pilot" --pilot
python3 -B ci/desktop_report.py "$out/pilot/runs.jsonl" --pilot --logs "$out/pilot"
python3 -B ci/desktop_path.py "$out/linux" "$out/series"
python3 -B ci/desktop_report.py "$out/series/runs.jsonl" --logs "$out/series"
```
