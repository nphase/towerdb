# Remote TLS on a disposable PCIe SSD

The `pcie` schedule repeats the [handshake worker experiment](remote-tls.md) with a bigger working set and a guest PCIe controller. Two things change at once, so a difference between the two experiments cannot be attributed to storage alone. Compare worker and inline trials **within** a schedule. The timings include client backlog, network round trips and reply validation.

## Failed recovery on direct reattachment

**Do not reconnect SPDK directly to a UIO controller after process loss.** Fence every writer and every namespace sharing the controller. Have the operator reset the whole controller and reestablish exclusive ownership before verification. Disable automatic restarts that skip this step. Recovery on the test host returned the controller to Linux `nvme`, waited for device discovery, rechecked identity and assignment, then rebound it to `uio_pci_generic`. This procedure requires a dedicated, unmounted controller. A reset cannot repair data already overwritten.

On December 18, 2026 the [initial run](results/gce-pcie-failure.json) used [285ffda](https://github.com/nphase/towerdb/commit/285ffdac296f2c5dae0accdbcbee21bfe7494749), SPDK v25.05, Ubuntu 24.04 with Linux `7.0.0-1021-gcp` and an N2 virtual NVMe controller in `us-central1-a`. The server and client used 16 and 8 vCPUs. Inline TLS with persistent connections completed 960,000 scheduled operations, including 144,000 durable SETs with zero refusals. Scheduled GET p99 was 47.25 ms. After SIGKILL and direct reattachment, startup stopped with `invalid record`. Treat the run as **failed**. The first schedule stopped at this point.

Of 816,000 GETs, **762,359 (93.43%)** reached or exceeded 250 µs. Every one-second window missed the target. For 693,712 reads, the round trip alone reached or exceeded the budget while dispatch stayed below it. The long tail also included waiting for prior replies. Dispatch p99 was 46.53 ms and round-trip p99 was 935.94 µs. Each percentile ranks requests separately. Adding them would misstate end-to-end latency. The trial used persistent connections throughout, so new TLS sessions cannot account for the stalls.

After the error, a read-only capture of the first 512 MiB test region showed copies of each affected shard's newest 4 KiB descriptor in data pages. There were 0, 7, 13 and 11 exact copies respectively, excluding the two descriptor slots. Both descriptor slots were identical on each affected shard. The result file includes the capture digest, per-owner descriptor digests, duplicate page offsets and client measurements. The version digest is the client's expectation. **No recovered data was credited.**

Each [control](results/gce-uio-controls.txt) used a fresh region, four owners, 4,096 serial durable writes of 8 KiB and no cleaning pressure. All four initial commit generations contribute to the total of 4,100. Each scan line gives slot, owner, the two generations, count of data pages beginning with slice magic and first and last matching page numbers. Some tests read back all 4,096 values before stopping. A read pass changes the in-flight and recent request history.

| Slot | Reads before stop | Stop | First attachment | Outcome |
|---:|---|---|---|---|
| 2 | All | Clean | SPDK | All values matched |
| 3 | All | SIGKILL | SPDK | All values matched |
| 4 | All | SIGKILL | Linux | No misplaced descriptors in scan |
| 5 | None | Clean | SPDK | All values matched |
| 6 | None | SIGKILL | SPDK | Invalid record, 39 misplaced descriptors |
| 7 | None | SIGKILL | Linux | Clean scan, all values matched after returning to SPDK |
| 8 | None | SIGKILL | Linux | Clean scan, all values matched after returning to SPDK |

The failure depends on the restart path in these trials. This evidence does not establish which controller, driver or queue operation overwrote the pages. A successful read pass before the kill is insufficient as a mitigation.

The [Linux startup check](../src/nvme_attach.hpp) reads [PCI resource 0](https://docs.kernel.org/PCI/sysfs-pci.html) before initializing SPDK. On UIO, it checks the controller class and [NVMe registers](https://spdk.io/doc/structspdk__nvme__registers.html) for enable, ready and fatal status. The server and offline tools share this check. They fail closed on missing access or unsafe state. VFIO uses its own device isolation. The test did not cover VFIO. Prefer [SPDK's recommended VFIO setup with IOMMU](https://spdk.io/doc/system_configuration.html) where available.

On slot 8 a further 4,096 overwrites changed every value before SIGKILL. The patched offline verifier refused attachment with CC `0x460001` and CSTS `0x1`. Both registers remained unchanged. After the Linux rebind, CC was zero and CSTS was `0x8`. The four generations were 2,011, 2,011, 2,139 and 2,035. All 4,096 updated values matched. This is a startup guard. It cannot provide exclusive ownership by itself or certify the controller after a power cut.

## Procedure

Use two isolated Linux hosts and the [private mTLS setup](admission.md#separate-linux-hosts). Restrict server ports 6502 and 6590 to the client. Include the server private IP in its certificate. Set `TOWER_PASSWORD` on both hosts. Use the same revision of the repository, Linux SPDK with huge pages on the server and OpenSSL plus Python with redis-py on both. The client needs guest CPUs 0, 1 and 3. The server uses 2, 4, 6 and 8 for owners, 5 for the optional handshake worker and 9 for orchestration.

**This writes raw NVMe blocks. Use a newly provisioned, disposable, blank SSD dedicated to this test.** Check the device identity, size, mount status, partitions, signatures and holders before assigning the single test controller to SPDK. Keep the operating system on another device. Record the test controller's serial and PCI address before binding. Never use a drive with data to preserve.

Build the explicit `towerd_scratch` target in a release build with `TOWER_SPDK=ON` on the server. It is excluded from default builds. Build `latency` on the client. Run each side from its build directory with `ROOT` set to the absolute repository path, `SERVER` set to the private server IPv4 address and `PKI` set to that host's credentials directory.

Set `REBIND` to an absolute path to a trusted local executable supplied by the test operator. It receives the PCI address as its only argument after SIGKILL, with `TOWER_SCRATCH_SERIAL` in its environment. It must reclaim the controller, check all namespaces and restore the dedicated SPDK binding. A nonzero exit or a 60-second timeout stops the schedule. The server never resets hardware automatically. Validate this procedure on the specific disposable host before proceeding.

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
        --pcie --separate-kernels --scratch-pci "${BDF:?}" --scratch-rebind "${REBIND:?}" || exit 1
done
python3 -B "$ROOT/ci/wire_report.py" --pcie --separate-kernels --collect "$OUT" > pcie.jsonl
python3 -B "$ROOT/ci/wire_report.py" --pcie --separate-kernels --results pcie.jsonl
```

The [test-only region selector](../tests/scratch.hpp) checks the serial and namespace size at attach. Each trial has a distinct 512 MiB region in namespace 1. Slot one starts 512 MiB into the drive, slot eight ends at 4.5 GiB. Initialization checks **every page** of the selected region for zeros. It refuses to erase or reuse a region. The [isolation test](../tests/scratch_nvme.py) runs against an SPDK file target with guard pages, without PCIe access. Each region holds four contiguous 128 MiB shards. The normal server has no region selector.

Each trial preloads 58,000 mixed records, then runs 20 persistent connections for 60 seconds at 16,000 commands per second. The mix is 85% GET and 15% durable SET with 100 ms expiry on one in sixteen SETs. Keys are 8, 64 or 256 bytes with 1, 4 or 8 KiB values. Value caching is disabled. Compare persistent connections alone and 100 additional authenticated sessions per second, each with inline and dedicated handshake processing. Repeat in reverse order. A successful latency trial needs GET p99 below 250 µs from scheduled arrival and no refusals. Keep all trials, including misses.

After each trial kill the process, reopen its region without initialization and compare all expected values and expirations against a separate replay. Keep the per-owner counts. The elapsed reopen interval includes process startup, controller attachment, recovery, connection establishment and the first status checks. It excludes the full value comparison. This tests process loss with storage still attached. Power cuts and physical endurance require independent tests.

## Cold restore on a separate kernel

The [cold restore check](../ci/pcie_restore.py) works with the eight verified 512 MiB regions. Stop every writer and fence the test controller. Before any attachment after an abnormal exit, follow the [UIO restart procedure](#failed-recovery-on-direct-reattachment). On the source, run this from the build directory with the original scratch serial exported. The export path reads the test regions through SPDK and writes standalone backup files in a new private directory on a separate disk.

```bash
python3 -B "$ROOT/ci/pcie_restore.py" ./towerd_scratch ./towerctl_scratch \
    pcie.jsonl "$BUNDLE" --pci "$BDF"
```

Record the receipt digest from standard output. Transfer the bundle, the original schedule and the digest over authenticated channels to another Linux machine. The destination requires the normal file-backed server and verifier. Pass the original digest as EXPECTED. Never generate the expected digest from the received files.

```bash
python3 -B "$ROOT/ci/pcie_restore.py" ./towerd ./towerctl \
    pcie.jsonl "$BUNDLE" --expected "$EXPECTED" > restored.jsonl
```

The receipt binds each slot to its own backup manifest and shard generations. The destination requires a different running kernel. The [snapshot tool](../tools/snapshot.py) independently verifies each image before it can be opened. For each backup, start a new four-owner file server and compare all expected values and absences with the scheduled versions. Overwrite one key per owner with a fresh marker, require four acknowledgements, send SIGKILL and check the whole population a second time. No test mutations touch the source controller. The export and restore intervals cover the snapshot tool and verification, excluding transfer, server startup and value comparison.

This test covers moving a stopped guest PCIe database to a file-backed service on another kernel. Physical controller replacement, recovery after a building power interruption and failover under concurrent writes require separate evidence.
