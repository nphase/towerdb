# GET progress while checking overwritten keys

In the [uncached compact-placement traces](pipeline-hosts.md#get-queue-time-during-writes) roughly 32% of cumulative GET queue time coincided with the owner checking a prior value before a SET. The write and flush stages occupied only 2.1–2.3%. We want to know whether advancing queued GETs during that check improves the client deadline and whether those reads delay the write.

## Five policies

| Name | GET policy | Change |
|---|---|---|
| queued | `--resume-gets queued` | Baseline. Already queued GETs wait during a check. New independent arrivals can still start. |
| probes | `--resume-gets probes` | Also [start independent GETs from the head of the queue](probe-queue.md) during a check. |
| scan | `--resume-gets probe-scan` | [Look past a blocked head](probe-scan.md) for an independent GET with bounded work. |
| publish | `--resume-gets probes` | Add [`--publish-during-gets`](publish-gets.md) to start a verified overwrite before unrelated GETs finish. |
| early | `--resume-gets probes` | Keep publication overlap and add [`--early-probes`](early-probes.md) to start the check during a prior read. |

Compare probes with queued, scan and publish separately with probes, and early with publish. All five modes use four native owners, eight read slots per owner, no page or overwrite cache, both flushes, a 512 MiB ring at a 93% trigger and 512 descriptor pages per owner. All use 20 serial mutual TLS connections from a separate kernel. Each one-minute trial submits 816,000 GETs and 144,000 SETs, including writes with a 100 ms expiry. Preload the same 58,000 mixed-size keys before every trial.

## Ordering on a shared key

The remote benchmark keeps requests for a particular key on one serial connection. A [separate socket test](../tests/runtime_probe_queue.py) uses four connections on a disposable SPDK NVMe/TCP RAM target. Each target read takes at least 120 ms. One client reads a 256-byte binary key. A second overwrites the key with an 8 KiB value and pipelines a GET. A third reads a different key on the same owner. The fourth reads the overwritten key after the SET was sent.

All [32 histories](results/docker-probe-early-order.txt) returned the old value to the first reader, the unchanged value to the independent reader and the new value to both dependent reads. Each of the eight processes took four updates before SIGKILL. The next process verified both values on reopen. The single-owner test ran two native processes and two Seastar processes before reopening with the native runtime. With two native owners, all four clients forwarded their commands from owner 1 to owner 0.

In all 16 histories with the early policy, the owner started the check while the prior read was outstanding. The independent GET started during the check and the overwrite reached publication with that reader still active. None of those three events occurred in the 16 queued controls. The test changes the send intervals to exercise both paths. A 20 ms sleep before the SET in an initial attempt crossed the 10 ms maintenance interval and missed early admission. The final test waits for the prior read counter and sends the independent GET after a requested 2 ms delay in the early configuration. Use this as an ordering check only.

The [deterministic test](../tests/probe_queue.cpp) also queues the independent GET before the check starts. It holds that transfer through both flushes, repeats with disconnected clients and checks both records after reopening. Run `./build/probe_queue_tests` locally. In the [disposable SPDK container](publish-gets.md), run `bash /src/ci/stall.sh runtime-probe-early`. Each output row gives the owner count, runtime, policy, elapsed nanoseconds through the prior reply, independent reply and all replies, followed by counts of GETs during verification, early checks, overlapping publications and reads resumed from the queue.

## Reproduction

Use a fresh disposable controller under the [two-host protocol](pipeline-hosts.md#run-on-disposable-hardware). Pass `--probe-policies` to **all three** invocations of [pipe_pair.py](../ci/pipe_pair.py), including the order command. This schedule occupies the same `pipe-01` through `pipe-20` reservations as the earlier pipeline experiment. Never reuse a device holding data.

The first ten trials run the table top to bottom with recording and bottom to top without it. The next ten reverse that entire sequence. Every trial uses a different storage region. After the final reply, stop the process with SIGKILL, reset the controller via the guarded rebind procedure and check the final values and expiry state against an independent version ledger. Reject the trial on any storage refusal or recovery mismatch. A timed trial can pass those correctness checks and still miss the latency target.
