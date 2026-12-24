# Comparing NVMe read paths

[read_bench](../tools/read_bench.cpp) measures single-key Engine GETs on a database populated by the [latency client](../tools/latency.cpp). It opens an existing single-shard database, rebuilds its index and verifies every numbered key and value before taking measurements. It never initializes the device or commits a change. The file and Linux block paths open read-only and take an exclusive lock. SPDK needs exclusive controller ownership for the entire run.

This test measures one synchronous read at a time. It excludes TCP, client scheduling, concurrent writes, recovery, fixture verification and the comparison of each returned value with its expected payload. It includes index probing, storage transfer, CRC validation, key comparison and materializing the record. The TowerDB page cache stays off. The test does a full sequential key verification before the timed reads, so other cache layers can be warm.

## Quick check with a local file

Use a fresh private directory and a free loopback port. Run after the [release build](../README.md#run-locally). The latency client populates the database and overwrites `bench:` keys during its mixed workload.

```sh
dir=$(mktemp -d)
./build/towerd --file "$dir/test" --keys 8192 --pages 65536 --durability durable
```

From another terminal run `./build/latency 6380 4 1000 12 4096 8192`. Stop the test server with Ctrl+C once the client finishes. In the first shell run the following command.

```sh
./build/read_bench file "$dir/test.1.0" 4096 8192 50000
```

On Linux use `direct` in place of `file` for O_DIRECT. The file mode uses buffered system reads. The final arguments are the exact key count, value length and number of timed GETs. Key counts must be between 1 and 100 million, value lengths between 1 and 8,192 bytes and sample counts between 1 and one billion. The tool reserves memory for the index. Use a fixture containing only the numbered benchmark keys, without expiration. The read sequence uses MT19937 with seed 43 and takes the remainder modulo the key count. The first eight payload bytes (or fewer for short values) encode the numeric ID, with the remaining bytes filled with `x`.

## Same-device comparison

The SPDK build also accepts `tcp` and `pcie` with an explicit transport string for namespace 1. The [isolated Docker test](storage.md#reproduce-the-linux-integration-test) runs this workflow against a separate file-backed namespace over NVMe/TCP. The server writes the fixture through SPDK. After SPDK reads the image and detaches, Linux direct I/O reads the same bytes. The test checks generation, read counts, values and a SHA-256 digest of the image. [Example run](results/docker-nvme-image.txt) on ARM64 Docker. This checks compatibility and data integrity. Both paths use the Linux kernel for the backing file. The PCIe experiment requires an exclusively assigned test controller and a Linux host prepared for [SPDK](https://spdk.io/doc/system_configuration.html). Keep the boot disk, mounted devices, production data and unrelated namespaces off that controller. Driver changes affect the entire controller. Even a read-only SPDK process takes control of the device.

1. Prepare one disposable raw TowerDB fixture with the latency client and a single SPDK shard. Stop the server cleanly. The server's `--initialize` option is destructive on a blank namespace. Only use it once on dedicated scratch space.
2. Run the read-only benchmark against that namespace. Keep the CPU assignment fixed. Wait for the process to exit before returning the controller to Linux.
3. Identify the same whole namespace under the kernel driver. Keep it unmounted. Run the Linux direct benchmark twice without changing the image.
4. Return the isolated controller to SPDK and repeat the original measurement. Restore the original driver after the last process exits. Never let a filesystem or a second writer open the namespace during the comparison.

These commands illustrate the four read steps. Perform the ownership changes separately between backends. Set the transport and disk variables to the verified scratch fixture. The command sequence assumes CPU 0 is available.

```sh
taskset -c 0 ./build/read_bench pcie "$transport" 4096 8192 50000
# After returning the same unmounted namespace to Linux
taskset -c 0 ./build/read_bench direct "$disk" 4096 8192 50000
taskset -c 0 ./build/read_bench direct "$disk" 4096 8192 50000
# After restoring exclusive SPDK ownership
taskset -c 0 ./build/read_bench pcie "$transport" 4096 8192 50000
```

Collect the four READ lines in order. Run `python3 ci/nvme_report.py measurements.log` to validate the paired runs. The [report](../ci/nvme_report.py) checks matching generation, workload, page counts, sample count and percentile order. For 8 KiB values it expects three pages per timed GET. A generation match cannot establish physical device identity. Verify the device independently. The over_budget counter includes every timed GET taking at least 250 µs.

## PCIe restart safety

[Forced UIO restarts corrupted data in a virtual PCIe test](remote-ssd.md#failed-recovery-on-direct-reattachment). After a process loss, stop all users, reset the dedicated controller under operator control and confirm exclusive ownership before attaching again. An offline verifier also attaches to the controller. The UIO startup guard applies before SPDK initialization in both the server and offline tools. It now also refuses an in-progress or unrecognized shutdown state. The [archived image audit](ssd-image.md) identified 15 non-expiring values missing from the original captured region.

## Descriptor persistence

The default publisher completes its data flush, writes the descriptor and waits for the final namespace flush. An [experimental PCIe option](server.md#descriptor-force-unit-access) retains the data flush and sets Force Unit Access on the asynchronous descriptor write. Validate the controller and platform under real power interruption before considering use with valuable data. The [comparison](descriptor-fua.md) records command order, errors and cold scans on an isolated software target. All existing attach and reset requirements still apply.

## Google Cloud virtual PCIe results

On December 16, 2026 TowerDB used SPDK 25.05 to drive the NVMe controller presented to an Ubuntu 24.04 N2-standard-8 VM. The test used a single fresh 375 GiB [Google Cloud Local SSD](https://cloud.google.com/compute/docs/disks/add-local-ssd) and a separate SCSI boot disk. The guest handed the scratch controller to `uio_pci_generic` for SPDK and returned it to `nvme` for Linux direct I/O. Both paths accessed the same raw namespace. This exercises guest kernel bypass. The physical controller and host storage stack were outside the experiment.

### Engine GET

The benchmark ran the [four read steps](#same-device-comparison) on CPU 0 with the code from `efef367`. Each process reopened generation 5,852, checked the full 4,096-key population, then performed 50,000 seeded GETs for 8 KiB values. Each run fetched 150,000 pages for those timed GETs. No intervening writes occurred. The reported percentiles are histogram estimates.

| Run | Backend | P50 (µs) | P99 (µs) | P99.9 (µs) | Max (µs) | GETs ≥250 µs |
|---:|---|---:|---:|---:|---:|---:|
| 1 | pcie | 150.0 | 228.9 | 253.2 | 543.0 | 62 |
| 2 | direct | 159.2 | 250.9 | 290.8 | 1267.5 | 538 |
| 3 | direct | 160.0 | 254.0 | 299.5 | 1093.0 | 686 |
| 4 | pcie | 151.8 | 232.2 | 294.4 | 661.8 | 142 |

In these two pairs, SPDK reduced engine P99 by 22.0 and 21.8 µs (8.8% and 8.6%). The 250 µs threshold was reached or exceeded on 204 of 100,000 SPDK GETs and 1,224 of 100,000 direct GETs. SPDK actively polls for completions. CPU cost was not measured. Two pairs on one VM are insufficient to predict an advantage on other hardware. [Raw engine results](results/gce-pcie.txt) can be checked with `python3 ci/nvme_report.py docs/results/gce-pcie.txt`.

### TCP with durable writes

The [client runs](results/gce-pcie-client.txt) bracketed the four read tests. The first populated the raw scratch namespace. The second reopened that namespace after both driver changes and repeated the preload and workload. Both used one SPDK shard, no TowerDB cache, durable acknowledgments, GET timing enabled and optional thread polling disabled. The SPDK driver still polled for I/O completions. The client scheduled 1,000 requests/s for 12 seconds over four loopback connections with the seeded 85/15 mix. Each run verified 10,245 GET and 1,755 SET responses. There were no rejected commands or checkpoints.

| Pass | GET P99 (µs) | SET P99 (µs) | GET RTT P99 (µs) | GET server P99 (µs) | GET transfer P99 (µs) |
|---|---:|---:|---:|---:|---:|
| Initial | 412.2 | 578.6 | 387.1 | 292.9 | 248.1 |
| Reopened | 398.8 | 575.5 | 375.3 | 293.4 | 245.5 |

The **250 µs client GET P99 target remains open**. Across all GETs, mean RTT outside the [measured server interval](server.md#get-timing-and-polling) was 60.4 and 63.7 µs, computed from the matched sums. The server interval alone reached 250 µs on 1,396 and 1,318 requests. These counts include waits for command processing and reply pickup. Percentiles from separate columns cannot be added or subtracted.

To repeat the mixed runs, use the same empty, isolated scratch setup as above. Supply `--initialize` on first creation only. In the first shell run the following command for the reopened server.

```sh
taskset -c 0-3 ./build/towerd --nvme-pcie "$transport" --durability durable --profile-get --keys 8192
```

In another shell run the client, capture INFO and stop the server cleanly before changing controller ownership.

```sh
taskset -c 6-7 ./build/latency 6380 4 1000 12 4096 8192
redis-cli -p 6380 INFO
```

The client runs used SPDK only. The Linux comparison above covers synchronous engine GETs. The earlier four-shard file tests differ in concurrency, load and server settings. The VM test cannot qualify host power-loss behavior, long-term durability, remote networking or performance at 100 billion keys.

The [follow-up reactor comparison](performance.md#single-shard-spdk-reactor-comparison) measures concurrent single-key reads with the same virtual PCIe device type and a higher offered load.

## NVMe/TCP keep-alives

A longer local trial exposed a timeout about ten seconds after connecting to the SPDK 25.05 RAM target. Its log reported a keep-alive timeout even though requests were moving through the I/O queue. The original implementation polled the I/O queue alone.

The [TCP driver](../src/nvme.cpp) now services SPDK's controller admin queue on the owning thread, with a 100 ms interval between polls. It checks the deadline during synchronous waits, asynchronous completions and gather reads. Engine maintenance also checks it while the server is idle or serving cached requests. This leaves the negotiated keep-alive enabled and adds no background thread. Admin failures fence the owner. Automatic reconnection is still unsupported. A prolonged scheduling pause can still exceed the target's timeout.

The [integration test](../tests/nvme.py) leaves the worker and the concurrent reactor idle for 12 seconds each, then verifies an uncached three-page GET on the original connection. To exercise sustained traffic, use the [SPDK container build](storage.md#reproduce-the-linux-integration-test) and run the following from the repository root. This optional protocol test requires CPUs 0 through 7 available in Docker and enough memory for a 4 GiB SPDK allocation plus the server, clients and OS. It uses a fresh 3 GiB RAM namespace inside the container.

```sh
set -o pipefail
docker run --rm --network none -v "$PWD:/src:ro" towerdb-spdk bash -ec '
  export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
  cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
  cmake --build . -j4 --target towerd latency
  bash /src/ci/nvme.sh --skew' | tee tcp-skew.log
python3 ci/reactor_report.py --skew tcp-skew.log
```

The generated results exercise connection lifetime, data verification and the measurement protocol. The RAM namespace loses all contents when the target stops. Latency on this container setup includes virtual CPU scheduling and the software target.

The [post-fix local log](results/docker-reactor-skew.txt) contains all 264,000 scheduled operations across six server starts. Each server completed both eight-second loads on one controller connection. All 88,338 SETs including preloads advanced the commit generation. The 4 MiB cache sent 11.81–12.08% of GETs to the target. Timing varied widely across passes. At 4,500 requests/s with the cache disabled, GET P99 was 176.69 ms and 1.07 ms. The high outlier included 173.28 ms of P99 client dispatch lag. The first pass overlapped another local SPDK test container. Use this log to check correctness and timeout behavior. Recreate the tables with `python3 ci/reactor_report.py --skew docs/results/docker-reactor-skew.txt`.
