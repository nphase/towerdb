# SPDX-License-Identifier: BUSL-1.1
"""Bound time after the last empty completion poll using server-local marks."""
import struct
from durable_report import check
from pcie_trace import REQUEST

POLL = struct.Struct("<8Q")


def split(data):
    """Separate the extended rows after process exit. Preserve admission order."""
    n,rem = divmod(len(data),REQUEST.size+POLL.size)
    check(n and not rem,"partial queue recording")
    requests = bytearray(n*REQUEST.size)
    windows = bytearray(n*POLL.size)
    view = memoryview(data)
    for i in range(n):
        a,b = i*REQUEST.size,i*POLL.size
        j = a+b+REQUEST.size
        requests[a:a+REQUEST.size] = view[a+b:j]
        windows[b:b+POLL.size] = view[j:j+POLL.size]
    return requests,windows


def timing(s,p):
    """Split the interval from submission to owner consumption, in nanoseconds."""
    if s[2] != 1 or not s[7]:
        check(not any(p),"unexpected GET poll record")
        return None
    issue,last,returned,begin,callback,checks,zeros,gap = p
    check(s[6] <= issue <= s[7] <= begin <= callback <= s[8] and
          0 <= zeros < checks and gap <= begin-issue <= checks*gap,"invalid completion poll")
    if zeros:
        check(s[7] <= last <= returned <= begin,"invalid empty poll")
    else:
        check(not last and not returned,"unexpected empty poll")
        last = returned = s[7]
    return (last-s[7],returned-last,begin-returned,callback-begin,s[8]-callback)
