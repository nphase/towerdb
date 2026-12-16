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
