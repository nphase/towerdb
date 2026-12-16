#!/bin/bash
# SPDX-License-Identifier: BUSL-1.1
set -euo pipefail
# First network-capable server release. The original Store simulator has no disk format.
dir="${1:-build-upgrade}"
mkdir -p "$dir/previous"
git archive bd71503 -- src tools CMakeLists.txt tests | tar -xf - -C "$dir/previous"
cmake -S "$dir/previous" -B "$dir/old" -DCMAKE_BUILD_TYPE=Release
cmake -S . -B "$dir/current" -DCMAKE_BUILD_TYPE=Release
cmake --build "$dir/old" --target towerd --parallel 4
cmake --build "$dir/current" --target towerd --parallel 4
python3 -B tests/upgrade.py "$dir/old/towerd" "$dir/current/towerd"
