#!/bin/bash
# SPDX-License-Identifier: BUSL-1.1
set -euo pipefail
cmake -S /src -B . -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build . -j4
bash /src/ci/latency.sh
