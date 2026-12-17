# Proxy scheduling for encrypted requests

**One dedicated polling worker produced the lowest GET p99 in both passes.** It used a full CPU and recorded 126.3 and 121.5 µs. The four polling runs met the 250 µs target over the full minute. All four runs with normal waiting missed it. Each polling run still had slow seconds. This is a result for a virtual network on one machine.

## One and two workers

The [eight runs](results/docker-cycle-proxy.jsonl) keep the client, certificates, traffic, storage and four-owner layout from the [one-minute comparison](wire.md#one-minute-comparison). A separate client container connects through the internal bridge on the same Linux VM. Each fresh 64 MiB RAM-backed NVMe/TCP namespace starts with 7,820 mixed-width records. The two client workers schedule 16,000 commands per second for 60 seconds. Each connection rotates reads and writes. The mix is 85% GET, 15% SET with durable acknowledgments and periodic PX expirations.

The [fixture](../ci/cycle_wire.py) runs HAProxy 2.8.30. **wait** uses the usual blocking wait for I/O. **poll** enables [busy-polling](https://docs.haproxy.org/2.8/configuration.html#busy-polling), keeping the proxy worker active while it waits for socket readiness. The suffix is the worker count. One worker uses CPU 3. Two use CPUs 3 and 5, one per thread. Neither placement shares a guest CPU with the target, database owners or client workers. The [deployment configuration](../deploy/haproxy.cfg) is unchanged. Every arm requires mutual TLS 1.3 and Redis AUTH. The runner checks the private database port is unreachable from the client.

The client schedules from its own clock, verifies every reply and includes dispatch delay in GET p99. Seconds over budget counts one-second windows with GET p99 at least 250 µs. Late GETs are reads taking at least 250 µs from scheduled arrival to verified reply. The order reverses in the second pass.

The runner checks HAProxy's live worker count, polling setting and CPU affinity and reads [Linux scheduling statistics](https://docs.kernel.org/scheduler/sched-stats.html#proc-pid-schedstat) twice per worker. Proxy CPU is total worker execution time divided by the observation interval. Wait is aggregate time runnable in the guest scheduler's queue. It excludes time asleep waiting for I/O. Slices counts how many times the scheduler ran these threads. These process counters cover preload and the exchange of summaries as well as scheduled load. They cannot assign specific delays to individual commands. They also cannot establish how the hypervisor scheduled the VM.

| Mode | GET p99 µs | GET p99.9 ms | SET p99 µs | Seconds over budget | Late GETs | Proxy CPU | Wait ms | Slices | Refused |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| wait1 1 | 273.9 | 31.95 | 375.3 | 14 | 9,061 | 0.49 | 234.0 | 973,192 | 0 |
| poll1 1 | 126.3 | 19.40 | 252.7 | 5 | 4,396 | 1.00 | 0.7 | 10 | 0 |
| wait2 1 | 404.5 | 5.73 | 571.4 | 17 | 16,375 | 0.63 | 356.3 | 1,416,817 | 0 |
| poll2 1 | 153.9 | 4.46 | 294.4 | 7 | 5,082 | 2.00 | 7.9 | 26 | 0 |
| poll2 2 | 178.9 | 17.86 | 333.8 | 9 | 6,469 | 2.00 | 0.6 | 16 | 0 |
| wait2 2 | 301.6 | 19.73 | 413.7 | 15 | 10,654 | 0.62 | 636.6 | 1,420,886 | 0 |
| poll1 2 | 121.5 | 5.44 | 243.2 | 6 | 5,332 | 1.00 | 3.0 | 9 | 0 |
| wait1 2 | 284.7 | 36.18 | 387.1 | 13 | 9,282 | 0.49 | 377.0 | 969,427 | 0 |

## What changed

With one worker, busy polling reduced GET p99 from 273.9 to 126.3 µs in the first pass and from 284.7 to 121.5 µs in the second. Its guest run queue wait was 0.7 and 3.0 ms across the entire observation, compared with 234.0 and 377.0 ms with ordinary waiting. Waking up less often and spending less time on the guest run queue are plausible contributors. Neither aggregate identifies the cause of any one delay.

Across both worker counts, 21,279 of 3,264,000 polling GETs arrived late, compared with 45,372 with normal waits. Polling still missed the target in 27 of 240 individual seconds. GET p99.9 ranged from 4.46 to 19.40 ms with polling. A second polling worker consumed another core and increased GET p99 in both passes. The p99.9 results varied.

All 7,680,000 commands completed, including 1,152,000 successful writes. 12 commands finished past their run deadline. Maximum drain time was 340.9 µs. The server process was killed after each run and the RAM target survived. All 62,560 recovery checks passed.

For the next dedicated-host comparison, keep the existing profile as a control alongside the [one-worker polling option](network.md#dedicated-proxy-cpu). Both need a repeat on separate machines with realistic client CPU limits and physical storage before choosing a service default.

## Reproduce

Use the [allocator image](allocator.md#reproduce) and at least twelve guest CPUs. From the repository root, choose a fresh output directory and run the [isolated harness](../ci/cycle_wire.sh). The server and client have no external route. Retain all runs, including the slow ones.

```sh
set -e
out=$(mktemp -d)
bash ci/cycle_wire.sh "$out" cycle-proxy
python3 -B ci/wire_report.py --proxy --results "$out/cycle-proxy.jsonl"
```
