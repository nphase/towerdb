# SPDX-License-Identifier: BUSL-1.1
"""Shared little-endian page fields for offline fixture checks."""
import struct

PAGE = 4096
HEADER = struct.Struct("<4sHHQ")
DESCRIPTOR = struct.Struct("<8s8Q")


def entry(v):
    for _ in range(8):
        v = (v >> 1) ^ (0x82f63b78 if v & 1 else 0)
    return v


TABLE = tuple(map(entry, range(256)))


def crc32c(raw):
    c = 0xffffffff
    for byte in raw:
        c = TABLE[(c ^ byte) & 255] ^ (c >> 8)
    return c ^ 0xffffffff
