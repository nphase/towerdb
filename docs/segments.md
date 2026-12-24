# TCP segment size and uncached GET latency

In the [previous three-host test](isolated-hosts.md), the 1 KiB class passed the 250 µs GET deadline in all eight runs. The 8 KiB class missed it in all eight. Test whether changing the client socket's maximum segment size helps at the same offered load. The key widths change with value widths, so compare the same record class between paired trials.

## Protocol

Use the same [private three-host setup](isolated-hosts.md#protocol) with a fresh network supporting an 8,896-byte MTU, including the guest interfaces. Google documents [VPC MTU and TCP maximum segment size](https://docs.cloud.google.com/vpc/docs/mtu). Keep that MTU fixed throughout the comparison, including on the target path. Use one fresh target and disjoint regions for all eight minutes. A RAM target stays powered across process kills. There is no physical durability claim.

Build `latency_segments` on Linux for the client. Keep `towerd_polls` on the server. Append `--segments` to **every** invocation of `ci/isolated_hosts.py`, including `order`. The [client](../tools/latency.cpp) sets [TCP_MAXSEG](https://man7.org/linux/man-pages/man7/tcp.7.html) before connecting each of the 20 timed sockets. It leaves the preload connection alone. Keep both storage flushes, early overwrite verification, ordinary cleaning, expiry, 58,000 keys and 8,000 scheduled commands per second. Check all 58,000 expected states after each forced restart.

- Request 1,420 and 8,856 bytes in trials 1 and 2. Reverse that order in 3 and 4. Repeat both pairs in 5–8. Read the actual sender and advertised sizes at both ends of the measurement on each client socket. Check the received data segment counts to confirm the behavior changed.
- Capture full client and server timing in trials 1, 2, 7 and 8. Controls use the existing client samples exported after the timed run. The controls omit server traces and per-read probes.
- In traced runs, [peek without consuming](../tests/socket_trace.hpp) until a nonempty result and let OpenSSL perform every actual transfer. For round trips of at least 250 µs, save the largest gap between progress checks, TLS read attempt count, last incomplete read attempt, final attempt and a Linux software timestamp when available. Keep only counts and timing. Require the peeked byte count to match all encrypted bytes consumed for that response before using its timestamp for the whole response.

Treat the receive timestamp as a software observation inside the Linux network stack. It cannot prove NIC arrival, socket readiness or the instant that userspace could run. A TLS read that returns without completing the reply can have made partial progress. The probes themselves add work. Compare both uninstrumented server pairs before recommending a deployment change.
