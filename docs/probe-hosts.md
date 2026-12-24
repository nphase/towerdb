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

## Reproduction

Use a fresh disposable controller under the [two-host protocol](pipeline-hosts.md#run-on-disposable-hardware). Pass `--probe-policies` to **all three** invocations of [pipe_pair.py](../ci/pipe_pair.py), including the order command. This schedule occupies the same `pipe-01` through `pipe-20` reservations as the earlier pipeline experiment. Never reuse a device holding data.

The first ten trials run the table top to bottom with recording and bottom to top without it. The next ten reverse that entire sequence. Every trial uses a different storage region. After the final reply, stop the process with SIGKILL, reset the controller via the guarded rebind procedure and check the final values and expiry state against an independent version ledger. Reject the trial on any storage refusal or recovery mismatch. A timed trial can pass those correctness checks and still miss the latency target.
