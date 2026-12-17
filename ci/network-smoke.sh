#!/bin/bash
# SPDX-License-Identifier: BUSL-1.1
# Run with a fresh linux target from ci/Dockerfile. No published ports.
set -euo pipefail
name=towerdb-net-$$-$RANDOM
image=${TOWER_LINUX_IMAGE:-towerdb-linux}
docker network create --internal "$name" >/dev/null
cleanup() {
  docker rm -f "$name" >/dev/null 2>&1 || true
  docker volume rm "$name" >/dev/null
  docker network rm "$name" >/dev/null
}
trap cleanup EXIT
docker volume create "$name" >/dev/null
docker run -d --name "$name" --network "$name" --network-alias tower-test \
  -v "$PWD:/src:ro" -v "$name:/exchange" "$image" bash -ec '
    cmake -S /src -B . -G Ninja -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j4 --target towerd latency
    export TOWER_PASSWORD=$(openssl rand -hex 24)
    mkdir /tmp/pki
    PYTHONPATH=/src/tests python3 -B -c "from tls import certificates, Path; certificates(Path(\"/tmp/pki\"))"
    cp /tmp/pki/{client.crt,client.key,server-ca.crt} /exchange/
    cp latency /exchange/
    echo "$TOWER_PASSWORD" > /exchange/password
    touch /exchange/ready
    python3 -B /src/ci/network_trial.py server tower-test /tmp/pki --smoke /tmp --client-cpus 0 --proxy-cpu 1 --server-cpus 0
  ' >/dev/null
docker run --rm --network "$name" -v "$PWD:/src:ro" -v "$name:/exchange:ro" "$image" bash -ec '
    cd /exchange
    for _ in {1..120}; do if [[ -f ready ]]; then break; fi; sleep 1; done
    export TOWER_PASSWORD=$(cat password)
    timeout 45 python3 -B /src/ci/network_trial.py client tower-test /exchange --smoke /tmp --client-cpus 1
  ' || { docker logs "$name"; exit 1; }
code=$(docker wait "$name")
docker logs "$name"
test "$code" = 0
