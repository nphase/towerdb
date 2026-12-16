#!/bin/bash
# SPDX-License-Identifier: BUSL-1.1
set -euo pipefail
mkdir -p corpus
printf '*2\r\n$3\r\nGET\r\n$1\r\nk\r\n' > corpus/get
printf '*0\r\n' > corpus/empty
printf '*1\r\n$99999999999\r\n' > corpus/over
clang++ -std=c++23 -g -O1 -fno-omit-frame-pointer -fsanitize=fuzzer,address,undefined -Isrc tests/fuzz.cpp src/{resp,store,engine,io}.cpp -o fuzz
./fuzz corpus -seed=42 -max_len=16384 -runs="${RUNS:-100000}" -timeout=5
