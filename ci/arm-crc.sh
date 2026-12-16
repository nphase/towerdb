#!/bin/bash
# SPDX-License-Identifier: BUSL-1.1
# Run from the repository root on Linux ARM64. Build for the ARMv8-A baseline.
set -euo pipefail
test "$(uname -s)" = Linux
test "$(uname -m)" = aarch64
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
cat > "$dir/mask.cpp" <<'CPP'
#include <sys/auxv.h>
#include <asm/hwcap.h>
extern "C" unsigned long __real_getauxval(unsigned long);
extern "C" unsigned long __wrap_getauxval(unsigned long tag) {
    auto bits = __real_getauxval(tag);
    return tag == AT_HWCAP ? bits & ~HWCAP_CRC32 : bits;
}
CPP
compiler=${CXX:-c++}
"$compiler" --version | head -1
flags=(-std=c++23 -O3 -march=armv8-a -Isrc tests/checksum.cpp)
"$compiler" "${flags[@]}" -o "$dir/native"
"$compiler" "${flags[@]}" "$dir/mask.cpp" -Wl,--wrap=getauxval -o "$dir/masked"
"$dir/native" bench | tee "$dir/native.log"
"$dir/masked" bench | tee "$dir/masked.log"
if grep -qw crc32 /proc/cpuinfo; then grep -qx hardware_crc32c=1 "$dir/native.log"; fi
grep -qx hardware_crc32c=0 "$dir/masked.log"
