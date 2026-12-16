#!/bin/bash
# SPDX-License-Identifier: BUSL-1.1
# From the repository root, after building the linux target of ci/Dockerfile.
set -euo pipefail
name=towerdb-tls-$$-$RANDOM
docker network create --internal "$name" >/dev/null
cleanup() {
  docker rm -f "$name" >/dev/null 2>&1 || true
  docker volume rm "$name" >/dev/null
  docker network rm "$name" >/dev/null
}
trap cleanup EXIT
docker volume create "$name" >/dev/null
docker run -d --name "$name" --network "$name" --network-alias tower-test \
  -v "$PWD:/src:ro" -v "$name:/exchange" towerdb-linux bash -ec '
    cmake -S /src -B . -G Ninja -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j4 --target towerd
    python3 -B /src/tests/tls.py ./towerd --peer' >/dev/null
docker run --rm --network "$name" -v "$PWD:/src:ro" -v "$name:/exchange:ro" \
  towerdb-linux python3 -B /src/tests/tls.py --client || { docker logs "$name"; exit 1; }
