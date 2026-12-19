# Does running the cleaner explain the SSD stalls?

Use the same two hosts, same 58,000 mixed records, same arrival order, same client and owner placement and same durable settings as the [virtual PCIe recovery test](remote-ssd.md). All trials use native TLS and 20 persistent connections. The only configured difference within a pair is the number of pages in each of four rings. Each trial starts in its own zero-checked region. The physical block addresses necessarily differ.

## What changes

A 512 MiB region has 32,768 pages per owner. With a 93% trigger the cleaner starts at 30,468 pages. Preload takes 28,871, 29,539, 28,992 and 28,614 pages. Each owner must reclaim space during the minute.

A 2 GiB region has 131,072 pages per owner and starts cleaning at 121,891 pages. The [arrival replay](../ci/pcie_space.py) charges one, two or three pages per SET and an additional page for every expiring SET. Even without packing, the maximum foreground use through the minute is 103,515, 105,432, 102,599 and 101,564 pages. This leaves enough space to avoid any cleaning. Check the actual per-owner cleaner commits, retired and relocated pages, reads and writes in both geometries. Keep the same in-memory key limit.

Run one minute on the smaller and then the larger region with instrumentation disabled. Run 16 seconds on the larger and then the smaller region with tracing. Repeat these four configurations in reverse. Each traced trial has 256,000 commands, below the recorder's 262,144-command limit. Compare durations only within matched pairs. Include the startup period and all completions after scheduled end. After a forced stop, reclaim the controller and verify all values and expected expirations just as in the original experiment.

## How to read the measurements

- The scheduled GET latency includes both dispatch delay and round trip. A connection cannot send its next command until the preceding reply is verified. For each exchange, sum the time it overlaps **all** later GETs already due on that connection. Count waiting for an earlier GET, waiting for a SET and remaining gaps separately. A stall can delay multiple future requests, so cumulative waiting time can exceed wall time.
- Match the server record to the client by connection and sequence. Recompute the operation, key owner, client p99 and total blocked time. Measure durations on each host independently. Server time runs from admission through sending the reply. The residual includes time before admission and after the server sends, including network and client work. It can be negative when the peer finishes receiving before the local send returns. Keep these observations. Each column has its own percentile.
- The owner recorder counts reads, writes and flushes in whole server-clock seconds between the first admission and last send. I/O duration runs from submission to observed completion. A long polling gap can delay completion detection. These are guest observations and cannot establish physical media latency. Per-command stages can include concurrent work. Multiple SETs can share one publication.
- Client MiB counts the keys and values of accepted SETs including preload. The numerator of the write ratio is TowerDB's cumulative 4 KiB page count through the final server snapshot, including publication and reclamation. It measures engine writes, without estimating physical NAND wear. Peak backlog is sampled at second boundaries. Rebind and reopen are separate intervals.

## Reproduce

Use the [dedicated disposable PCIe procedure](remote-ssd.md#procedure), including the external reset hook. Replace the suite option with `--pcie-space` on both hosts and use a fresh output directory. Reserve the range from 8 GiB up to 24 GiB on namespace 1 exclusively for the eight trials. Each reservation spans 2 GiB. Narrow trials use its first 512 MiB. The selector still checks all pages it will use and refuses to initialize a nonzero region. The server and offline tool use explicit test-only builds. The standard binaries have no test-region addressing.

From the build directory, after all trials have verified, run the following with the same ROOT and OUT as the server.

```bash
python3 -B "$ROOT/ci/wire_report.py" --pcie-space --separate-kernels --collect "$OUT" > space.jsonl
python3 -B "$ROOT/ci/wire_report.py" --pcie-space --separate-kernels --results space.jsonl
python3 -B "$ROOT/ci/pcie_trace.py" space.jsonl --collect "$OUT" > traces.jsonl
python3 -B "$ROOT/ci/pcie_trace.py" space.jsonl --results traces.jsonl
```

## Separating reply waits from service time

The [original 47 ms result](remote-ssd.md#what-caused-the-47-ms-tail) makes queueing on an individual connection a plausible cause of long scheduled latencies. The next comparison varies the number of sockets on both region sizes. Keep the 20 logical arrival streams. Run the existing [client connection experiment](socket-count.md) over private mutual TLS with two polling threads. The 60-socket client assigns each key to a fixed connection by key ID modulo 60. All operations on a key remain ordered. Check every socket's GET and SET counts against the scheduled key IDs and compare the final versions. More sockets also change concurrency, owner assignment for incoming connections and client polling work.

For this comparison only, use `--pcie-sockets` in the [two-host procedure](remote-ssd.md#procedure), including collection and reporting. Use a fresh directory and reserve 24 GiB through 40 GiB exclusively on the same disposable namespace. These eight trials use the streaming reporter for both socket counts. Each lasts a minute without new sessions, tracing or value caching. Run 20 then 60 on 512 MiB, 60 then 20 on 2 GiB and then reverse all four. Keep misses, refusals and worst seconds. Compare the scheduled end-to-end tail, the round trip, and the total GET delay from previous replies separately. A backlog can include many future requests waiting behind one late exchange.
