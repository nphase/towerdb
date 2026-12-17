#!/bin/bash
# SPDX-License-Identifier: BUSL-1.1
# Compare the two archived revisions on alternating fresh RAM targets.
set -euo pipefail
out=${1:?supply a new output directory}
mkdir "$out"
out=$(cd "$out" && pwd)
run() {
    local variant=$1
    shift
    docker run --rm --network none -v "$out/$variant-src:/src:ro" -v "$out/$variant:/out" \
        -w /out/build towerdb-allocator "$@"
}
prepare() {
    local variant=$1 sha=$2
    mkdir "$out/$variant-src" "$out/$variant"
    git archive "$sha" CMakeLists.txt src tools tests ci | tar -xf - -C "$out/$variant-src"
    run "$variant" bash -ec 'cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
                             cmake --build . -j4 --target towerd latency'
}
prepare base 637a7a84d208b0aa1ab6e2eb2374c3c91a6dcd48
prepare ttl a87b749124e91955df3b6a9426026f45e2e5d4c2
for arm in single-1 packed-1 packed-2 single-2; do
    if [[ $arm == *-1 ]]; then variants=(base ttl); else variants=(ttl base); fi
    for variant in "${variants[@]}"; do
        prefix=cycle
        if [[ $variant == ttl ]]; then prefix=cycle-ttl; fi
        run "$variant" timeout 110 bash /src/ci/stall.sh "$prefix-7780-$arm"
    done
done
