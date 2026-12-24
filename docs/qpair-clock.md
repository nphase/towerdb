# When did the NVMe queue last return zero completions?

The [uncached GET comparison](probe-hosts.md#why-the-uncached-reads-still-miss) found more than 11,000 late GETs per minute that had arrived on free connections and spent at least 250 µs in the read, even after excluding reads concurrent with SET execution on that owner. A read interval includes polling. We need to distinguish a caller that stopped checking from one that kept checking and saw no completion.

## Recording

Build `towerd_polls` on the Linux SPDK fixture. Only this diagnostic binary adds eight unsigned 64-bit fields to the existing per-request trace. All clocks come from the server. The [owner](../src/reactor.hpp) attaches the stable request row while submitting a GET. The [NVMe driver](../src/nvme.cpp) uses the queue's own poll state, including calls made while advancing writes. The recorder saves the following measurements.

- Time when the driver armed the operation, before submission.
- Start and return of the latest poll that returned zero completions for this queue after the read was armed. Both fields stay zero if there was no such poll.
- Start of the poll that delivered this read and the driver's callback timestamp.
- Count of calls through that poll, count of calls returning zero before it, and longest interval between poll starts, including time from arming to the first poll.

A poll that handles only a different command does not count as empty. Multiple reads can share a poll. Shared reads, cached page hits and retries cannot be treated as independent transfers. The schedule uses no read sharing or page cache and the diagnostic rejects a second submission on the same request. The ordinary binary and its 19-field trace stay unchanged.

The split after process exit keeps the 19 fields in `requests.bin` and eight in `polls.bin`, in the same order. A GET that issued no asynchronous read and every SET must have eight zeros. Use the start of the last empty poll as a conservative observation point. A thread can pause inside a poll, including after checking the queue. Neither a zero return nor a callback reveals when the controller finished the media operation.

## Reproduction

Use the [disposable SPDK test container](publish-gets.md) with `towerd_polls` and `latency_scratch` built. Run `python3 -B /src/ci/qpair_calibrate.py /out/calibration INDEX` from the build directory for indices 0, 1, 6 and 7. Each invocation creates private sparse files and its own NVMe/TCP target. Indices 1 and 7 add 400 µs to target reads. These checks exercise timing and cold recovery with a short 4,000/s workload.

For separate hosts follow the [guarded PCIe protocol](pipeline-hosts.md#run-on-disposable-hardware) on a fresh dedicated scratch controller. Build `towerd_polls` in place of `towerd_scratch`, including in the process check before resetting. Pass `--read-polls` to the order, server and client invocations of `ci/pipe_pair.py`. Never reuse the pipe reservations. The eight runs use the queued and early policies from the [five-policy comparison](probe-hosts.md), preserving their reservation numbers. Keep `verified` and `client` for every trial and all three binary files, including `observers.bin`, for each traced trial. The untraced controls use the same diagnostic binary with recording disabled.
