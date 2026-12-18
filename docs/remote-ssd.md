# Remote TLS on a disposable PCIe SSD

The `pcie` schedule repeats the [handshake worker experiment](remote-tls.md) with a bigger working set and a guest PCIe controller. Two things change at once, so a difference between the two experiments cannot be attributed to storage alone. Compare worker and inline trials **within** a schedule. The timings include client backlog, network round trips and reply validation.

## Procedure

Use two isolated Linux hosts and the [private mTLS setup](admission.md#separate-linux-hosts). Restrict server ports 6502 and 6590 to the client. Include the server private IP in its certificate. Set `TOWER_PASSWORD` on both hosts. Use the same revision of the repository, Linux SPDK with huge pages on the server and OpenSSL plus Python with redis-py on both. The client needs guest CPUs 0, 1 and 3. The server uses 2, 4, 6 and 8 for owners, 5 for the optional handshake worker and 9 for orchestration.

**This writes raw NVMe blocks. Use a newly provisioned, disposable, blank SSD dedicated to this test.** Check the device identity, size, mount status, partitions, signatures and holders before assigning the single test controller to SPDK. Keep the operating system on another device. Record the test controller's serial and PCI address before binding. Never use a drive with data to preserve.

Build the explicit `towerd_scratch` target in a release build with `TOWER_SPDK=ON` on the server. It is excluded from default builds. Build `latency` on the client. Run each side from its build directory with `ROOT` set to the absolute repository path, `SERVER` set to the private server IPv4 address and `PKI` set to that host's credentials directory.

```bash
# Client
python3 -B "$ROOT/ci/cycle_wire.py" client "$SERVER" "$PKI" --pcie --separate-kernels
```

```bash
# Server, with SERIAL and BDF from the verified disposable controller
export TOWER_SCRATCH_SERIAL="${SERIAL:?}"
OUT=$(mktemp -d)
for trial in $(python3 -B "$ROOT/ci/cycle_wire.py" order --pcie); do
    mkdir "$OUT/$trial" || exit 1
    python3 -B "$ROOT/ci/cycle_wire.py" server "$SERVER" "$PKI" "$OUT/$trial" \
        --pcie --separate-kernels --scratch-pci "${BDF:?}" || exit 1
done
python3 -B "$ROOT/ci/wire_report.py" --pcie --separate-kernels --collect "$OUT" > pcie.jsonl
python3 -B "$ROOT/ci/wire_report.py" --pcie --separate-kernels --results pcie.jsonl
```

The [test-only region selector](../tests/scratch.hpp) checks the serial and namespace size at attach. Each trial has a distinct 512 MiB region in namespace 1. Slot one starts 512 MiB into the drive, slot eight ends at 4.5 GiB. Initialization checks **every page** of the selected region for zeros. It refuses to erase or reuse a region. The [isolation test](../tests/scratch_nvme.py) runs against an SPDK file target with guard pages, without PCIe access. Each region holds four contiguous 128 MiB shards. The normal server has no region selector.

Each trial preloads 58,000 mixed records, then runs 20 persistent connections for 60 seconds at 16,000 commands per second. The mix is 85% GET and 15% durable SET with 100 ms expiry on one in sixteen SETs. Keys are 8, 64 or 256 bytes with 1, 4 or 8 KiB values. Value caching is disabled. Compare persistent connections alone and 100 additional authenticated sessions per second, each with inline and dedicated handshake processing. Repeat in reverse order. A successful latency trial needs GET p99 below 250 µs from scheduled arrival and no refusals. Keep all trials, including misses.

After each trial kill the process, reopen its region without initialization and compare all expected values and expirations against a separate replay. Keep the per-owner counts. The elapsed reopen interval includes process startup, controller attachment, recovery, connection establishment and the first status checks. It excludes the full value comparison. This tests process loss with storage still attached. Power cuts and physical endurance require independent tests.
