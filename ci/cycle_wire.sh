#!/bin/bash
# SPDX-License-Identifier: BUSL-1.1
# Run from the repository root. No host ports, physical media or external route.
set -euo pipefail
out=$1
suite=${2:-cycle-wire}
[[ $suite == cycle-wire || $suite == cycle-minute || $suite == cycle-gaps || $suite == cycle-proxy || $suite == cycle-clock || $suite == cycle-stream || $suite == cycle-pulse || $suite == cycle-native || $suite == cycle-nativecheck || $suite == cycle-multidrive || $suite == cycle-ownerwatch || $suite == cycle-targetwatch || $suite == cycle-reportcpu || $suite == cycle-admission || $suite == cycle-turnover || $suite == cycle-handoff || $suite == cycle-burst || $suite == controls || $suite == controls-poll ]] || exit 2
image=towerdb-allocator
if [[ $suite == cycle-clock ]]; then image=towerdb-proxy; fi
mkdir -p "$out"
out=$(cd "$out" && pwd)
name=towerdb-wire-$$-$RANDOM
docker network create --internal "$name" >/dev/null
cleanup() {
  docker rm -f "$name" "$name-client" >/dev/null 2>&1 || true
  docker volume rm "$name" >/dev/null 2>&1 || true
  docker network rm "$name" >/dev/null
}
trap cleanup EXIT
docker volume create "$name" >/dev/null
docker run -d --name "$name" -e TOWER_SUITE="$suite" --network "$name" --network-alias tower-test \
  -v "$PWD:/src:ro" -v "$out:/out" -v "$name:/exchange" -w /out/build "$image" bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j4 --target towerd latency
    if [[ $TOWER_SUITE == cycle-clock ]]; then
        mkdir -m 700 /tmp/towerdb-profile
        cc -std=c11 -O2 -Wall -Wextra -Werror -fPIC -shared /src/ci/proxy_clock.c -llua5.4 -o /tmp/towerdb-profile/proxy_clock.so
    fi
    umask 077
    mkdir /tmp/pki
    PYTHONPATH=/src/tests python3 -B -c "from tls import certificates, Path; certificates(Path(\"/tmp/pki\"))"
    cp /tmp/pki/{client.crt,client.key,server-ca.crt} /exchange/
    cp latency /exchange/
    export TOWER_PASSWORD=$(openssl rand -hex 24)
    echo "$TOWER_PASSWORD" > /exchange/password
    touch /exchange/ready
    if [[ $TOWER_SUITE == controls* ]]; then
        options=(--controls --compare-clients)
        if [[ $TOWER_SUITE == controls-poll ]]; then options+=(--poll-proxy); fi
        timeout 300 python3 -B /src/ci/peer_trial.py server tower-test /tmp/pki "${options[@]}"
    else
        timeout 900 bash /src/ci/stall.sh "$TOWER_SUITE"
    fi
  ' >/dev/null
docker run -d --name "$name-client" -e TOWER_SUITE="$suite" --network "$name" -v "$PWD:/src:ro" \
  -v "$name:/exchange:ro" -w /exchange towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    for _ in {1..180}; do if [[ -f ready ]]; then break; fi; sleep 1; done
    test -f ready
    export TOWER_PASSWORD=$(cat password)
    if [[ $TOWER_SUITE == controls* ]]; then
        options=(--controls --compare-clients)
        if [[ $TOWER_SUITE == controls-poll ]]; then options+=(--poll-proxy); fi
        timeout 300 python3 -B /src/ci/peer_trial.py client tower-test /exchange "${options[@]}"
    else
        args=()
        if [[ $TOWER_SUITE != cycle-wire ]]; then args+=("--${TOWER_SUITE#cycle-}"); fi
        timeout 900 python3 -B /src/ci/cycle_wire.py client tower-test /exchange "${args[@]}"
    fi
  ' >/dev/null
# Abort promptly when either side fails, including before the first handshake.
while :; do
    server=$(docker inspect -f '{{.State.Status}} {{.State.ExitCode}}' "$name")
    client=$(docker inspect -f '{{.State.Status}} {{.State.ExitCode}}' "$name-client")
    if [[ $server == "exited 0" && $client == "exited 0" ]]; then break; fi
    if [[ $server != "running 0" && $server != "exited 0" ||
          $client != "running 0" && $client != "exited 0" ]]; then
        docker logs "$name" >&2
        docker logs "$name-client" >&2
        exit 1
    fi
    sleep 3
done
docker logs "$name" > "$out/$suite-server.log"
docker logs "$name-client" > "$out/$suite-client.log"
if [[ $suite == controls* ]]; then
    set -- --compare-clients
    if [[ $suite == controls-poll ]]; then set -- "$@" --poll-proxy; fi
    python3 -B ci/control_report.py "$@" "$out/$suite-server.log" "$out/$suite-client.log" \
        --save "$out/$suite.jsonl"
else
    set --
    if [[ $suite != cycle-wire ]]; then set -- "--${suite#cycle-}"; fi
    python3 -B ci/wire_report.py "$@" --collect "$out" > "$out/$suite.jsonl"
    python3 -B ci/wire_report.py "$@" --results "$out/$suite.jsonl"
fi
