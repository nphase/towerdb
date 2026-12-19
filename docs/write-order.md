# Does write latency follow address reuse or publication order?

In the [SSD traces](ssd-commands.md), almost every write taking 250 µs or more targeted two pages per owner. The database writes those pages immediately after a flush. Separate these two effects before proposing any change to the commit format.

## Design

The [probe](../tests/address_probe.cpp) uses the same SPDK queue pairs, DMA transfers and completion callbacks as the synchronous device path. Four owners on CPUs 2, 4, 6 and 8 each issue 1,000 pairs per second. The first pair on each owner starts 250 µs after the preceding owner. Each owner keeps a fixed schedule, runs late after a stall and drains every pair. Each pair consists of a 4 KiB write, a flush, another 4 KiB write and another flush. There is only one outstanding command per owner. The first write may follow an idle interval. The second follows the first flush as soon as the owner can issue it.

| Trial and mirror | First write pages | Second write pages | Second write spacing |
|---|---:|---:|---:|
| 01, 16 | 8,192 | 2 | 4 KiB |
| 02, 15 | 2 | 8,192 | 4 KiB |
| 03, 14 | 8,192 | 8,192 | 4 KiB |
| 04, 13 | 2 | 2 | 4 KiB |
| 05, 12 | 8,192 | 512 | 4 KiB |
| 06, 11 | 8,192 | 8 | 4 KiB |
| 07, 10 | 8,192 | 2 | 16 MiB |
| 08, 09 | 8,192 | 64 | 4 KiB |

Each write position cycles through its own pages in a separate 64 MiB half of the owner's slice. The second pass reverses trial order and swaps physical halves. Every trial starts on a fresh region. The [payload](../tests/address_probe.hpp) identifies the trial, owner, write position and generation in every word. A synchronous scan compares every page, including untouched pages. A second process checks the same expected contents after clean detach.

Each trial records all 480,000 commands in memory. The timer starts just before submission and stops in the SPDK callback. Each entry contains the owner-relative address (all ones for a flush), start and end on the same steady clock, maximum interval between completion checks including the endpoints, and check count. Keep the two flushes separate from the writes. This measures a controller path without client sockets, reads, TLS, maintenance, grouping or the asynchronous reactor. It cannot certify application latency or power-loss durability.

## Safety and reproduction

The default build excludes this executable. Use only a **new disposable device** with explicit permission to overwrite it. Never attach a live namespace. Follow the [PCIe isolation and serial checks](remote-ssd.md) first. Use an isolated host, a verified scratch controller, namespace 1 and a separate filesystem for traces. The executable requires an exact controller serial. Probe slots 38–53 start at 66 GiB, with 2 GiB reserved per trial. Each trial scans the entire first 512 MiB of its reservation and refuses any nonzero byte before starting any writer. This check cannot prove that a blank region is unallocated. The server and control tool reject all probe slots.

On a Linux host with SPDK and OpenSSL, build the explicit target. The optional [local test](../tests/address_tcp.py) uses a private loopback AIO fixture, four sparse files, CPUs 1, 2, 4, 6 and 8, and a one-second schedule. Run it in the isolated SPDK test container with networking disabled. It checks bounds, serial mismatch, refusal to reuse a region, exact write counts and detection of damaged readback.

```sh
cmake -S . -B build -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
cmake --build build --target address_probe
(cd build && python3 -B ../tests/address_tcp.py)
```

For the 30-second trials, set the verified controller serial, BDF and fresh trace directory outside the tested device. Stop on any failure. Collect both the trace and the verification output for each trial.

```sh
set -eu
export TOWER_SCRATCH_SERIAL
for slot in $(seq -w 1 16); do
    export TOWER_SCRATCH_SLOT="probe-$slot"
    build/address_probe pcie "trtype:PCIe traddr:$bdf" write-new "$out/probe-$slot.bin"
    build/address_probe pcie "trtype:PCIe traddr:$bdf" verify > "$out/probe-$slot.verified"
done
```
