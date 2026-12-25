# Recovering 4,194,304 keys after every log reused space

**All 144,192 durable SETs succeeded and every recovered value matched.** On each of four owners, the cleaner retired more than a full log of pages. The cost was high. For 34.08 MB of new value bytes the controllers wrote 5.92 GB, including 4.78 GB of copying and cleanup metadata. Scheduled GET p99 reached **831.521 ms**. Enough GETs were late to fail the entire minute before cleanup was even possible.

This test used RAM-backed SPDK NVMe/TCP on one shared ARM64 Linux VM. It measures traffic at the controller interface and process recovery after traffic stopped. The VM stayed powered. It gives no physical SSD wear, power-loss, remote network or sustained capacity guarantee.

## Workload and recovery

| Run | Verified keys | GETs | SETs | Late GETs | GET p99 ms | Ready s | Scan s |
|---|---:|---:|---:|---:|---:|---:|---:|
| Pilot | 65,536 | 68,040 | 11,960 | 19,764 | 803.209 | 0.231 | 3.77 |
| Control | 4,194,304 | 815,808 | 144,192 | 32,100 | 301.990 | 2.827 | 270.58 |
| Wrap | 4,194,304 | 815,808 | 144,192 | 87,331 | 831.521 | 2.432 | 248.71 |

The two full runs used the same ordinary server and client binaries, [mixed values and routing](packed-capacity.md#population-and-workload), and acknowledged version history. There were 16 mutually authenticated connections, two client polling threads, four native owner reactors, one SPDK target thread, no TowerDB value cache and 16,000 scheduled operations/s for one minute. All keys were 256 bytes. For each 128 keys, 112 held 128-byte values, 15 held 512 bytes and one held 8 KiB. All keys were persistent. SETs changed 141,860 distinct keys and 14,001 GETs saw a changed value. The pilot used the same distribution over five seconds.

The [control](packed-work.md#client-and-recovery-results) had 300,032 pages per owner. The wrap run used **263,168** and enabled `--scale-reclaim --pack-reclaim`. Both used a 95% start setting and eight-deep recovery reads. The pilot used 6,144 pages per owner with the same cleaning options as the wrap run. Local tests were also using the machine. The control included a host echo recorder, the wrap run only the guest observer. These differences and large [run-to-run variation](packed-work.md) prevent a causal estimate of the latency cost of cleaning from these two minutes.

After the last reply, the wrap fixture checked the population and waited for two identical idle snapshots at least 250 ms apart. On this run the first snapshot already matched the last. The fixture killed TowerDB and the target with SIGKILL, restarted the target on the same images, then launched TowerDB. Ready time includes the server launch and encrypted connection. Target setup and the verification scan are separate. The [stream checker](../tools/stream_check.py) regenerated the per-connection choices, checked all acknowledged versions, compared every recovered byte and required PTTL of −1 for every key. All four image hashes stayed unchanged. The target recorded zero writes during recovery and verification.

## Where the writes went

| Run | SET value bytes | SET pages | SET descriptors | Copied pages | Cleaning descriptors | Controller bytes | Bytes/value byte |
|---|---:|---:|---:|---:|---:|---:|---:|
| Pilot | 2,765,056 | 11,336 | 11,152 | 10,124 | 2,069 | 142,053,376 | 51.37× |
| Control | 34,083,840 | 144,911 | 142,634 | 0 | 0 | 1,177,784,320 | 34.56× |
| Wrap | 34,083,840 | 141,122 | 138,786 | 1,009,492 | 157,037 | 5,924,605,952 | 173.82× |

All pages are 4 KiB. The denominator counts updated value bytes only, excluding keys. For both full runs, the [independent page counter](../tests/packed_pages.cpp) assigns 956,444 pages to the preload. Adding 131,089 batch descriptors, four initial descriptors and eight guards accounts for 4,454,584,320 bytes. Subtracting those bytes from the target totals leaves the controller traffic shown above.

In the wrap run, copies and their commit descriptors accounted for **4,778,102,784 bytes**, or 80.6% of the post-load traffic. Foreground writes accounted for the other 19.4%. The cleaner copied 1,009,492 pages while retiring 1,108,994, so only 99,502 pages became available for reuse. Packing saved 39,168 pages within those cleaning operations. The amount saved measures individual merges. Changing the packing policy can also change later work.

| Owner | Preload | SET pages | SET commits | Clean commits | Retired | Copied | Saved | Final | Wraps | Replay windows |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | 239,107 | 35,001 | 34,411 | 38,765 | 273,833 | 249,241 | 9,761 | 249,516 | 1 | 7,798 |
| 1 | 239,211 | 35,521 | 34,899 | 40,252 | 284,209 | 258,993 | 9,843 | 249,516 | 2 | 7,799 |
| 2 | 239,078 | 35,288 | 34,774 | 38,974 | 275,034 | 250,184 | 9,803 | 249,516 | 1 | 7,798 |
| 3 | 239,048 | 35,312 | 34,702 | 39,046 | 275,918 | 251,074 | 9,761 | 249,516 | 2 | 7,798 |

Each owner started with 262,654 data pages after reserving 512 slots for descriptor rotation and two more pages. The trigger was 249,517 pages. All four owners finished one page below it. Sum preload, SET and copied pages, then subtract retired pages to obtain the final live log length, including any superseded records still in the log. The total pages written must also match the controller after counting one descriptor per generation and both guards. Cleaning never reached the consecutive-slice limit with a writer still blocked for space.

The two wraps on owners 1 and 3 left the committed region split across the end of the device. On 0 and 2 the head had already followed the tail across the end. The auditor allows up to two skipped pages per crossing, checks the number of 32-page reads for each physical range, and separately accounts for opening metadata, full-key probes and the GET and PTTL scans. The archived counters bound possible padding. They do not identify each skipped page.

## When the deadline was missed

| Wrap run | Arrival seconds | GETs | Allowed late | Late | Late without prior wait | Peak end backlog | Worst second p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| Before cleaning | 1–16 | 217,448 | 2,174 | 17,875 | 12,032 | 300 | 84.673 |
| Transition | 17–42 | 353,463 | 3,534 | 28,566 | 22,953 | 4 | 68.944 |
| After reuse | 43–60 | 244,897 | 2,448 | 40,890 | 20,281 | 10,573 | 1001.390 |

The client measures from scheduled arrival through verified reply. The final column shows the highest one-second GET p99 within a band. The backlog column counts requests still unfinished at a second boundary. Subtracting time spent waiting for the previous reply on the same socket leaves 55,266 late GETs over the minute. This arithmetic keeps observed service times fixed. It cannot predict the effect of changing the number of connections.

The [reporter](../ci/packed_wrap.py) uses two conservative boundaries. The middle band includes the onset of cleaning and the transition to reuse. There is no per-slice timestamp in this measurement.

1. Assign one page to every small scheduled SET and three to every 8 KiB SET, with no grouping. Through second 16 even the fullest owner could have reached only 249,104 pages. The backlog was zero at that instant. All 17,875 late GETs in this band occurred before cleanup, exceeding the **8,158** allowed for the entire minute.
2. For each owner, subtract all foreground pages saved by grouping over the whole minute from that bound, then charge every unfinished request as a three-page SET on that owner. At second 42 there was one unfinished request. Even the smallest resulting bound was 263,250 pages, above the 262,654-page span. Each owner had to have retired pages already.

Seconds 53–55 accounted for 29,750 late GETs. Backlog rose to 10,573 requests at the end of second 54 and cleared by the end of second 55. The client timings cannot distinguish a pause in the shared VM from slower service on the storage path. The [earlier read submission traces](packed-work.md#which-requests-were-affected) used larger logs and a separate workload run.

The next comparison should vary spare space while holding the cleaner, binary, offered schedule and observation method fixed. Measure bytes copied per page freed and how long owners go without serving a socket. Keep both durability barriers. The [remote 47 ms result](remote-ssd.md#what-caused-the-47-ms-tail) came from another configuration that used virtual PCIe devices.

The [append packing comparison](append-packing.md) repeats this workload in both orders, tests smaller namespaces and recovers 6,553,600 mixed records on the original wrap geometry.

## Reproduction

The [auditor](../ci/packed_wrap.py) checks the [pilot and wrap archives](results/packed-wrap) and the existing [control](results/packed-work/control.json) with its [client stream](results/packed-work/control.txt.gz). To regenerate these tables locally from the stored results, run

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target packed_pages
python3 -B ci/packed_wrap.py build/packed_pages
```

For a new measurement use the [offline SPDK image](allocator.md#reproduce) with at least 12 guest CPUs, 5 GiB of shared memory and enough RAM for the target, server and clients. The [fixture](../ci/packed_capacity_trial.py) creates temporary namespaces on shared memory inside a container with only loopback networking. Use a fresh output directory and run the three tests sequentially.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash /src/ci/packed-clock.sh
measure_wrapped_log() {
  docker run --rm --init --network none --shm-size=5g \
    -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -v "$out:/out" \
    -w /bin-test -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib \
    towerdb-allocator python3 -B /src/ci/packed_capacity_trial.py "$@" --wrap
}
measure_wrapped_log /out/pilot.json --pilot
python3 -B ci/packed_probe.py control --folder "$out" --control
measure_wrapped_log /out/wrap.json
python3 -B ci/packed_wrap.py build/packed_pages --folder "$out"
```

The reporter expects at least one wrap per owner, a full span retired on each owner in the larger run and observations both before and after reuse. Different scheduling, batch sizes or rates may violate those conditions. Keep the raw results in that case. A refused write or a failed scan disqualifies a run.
