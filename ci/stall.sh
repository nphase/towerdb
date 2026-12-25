#!/bin/bash
# SPDX-License-Identifier: BUSL-1.1
# Isolated SPDK RAM target. Do not mount any host device in the test container.
set -euo pipefail
export PATH="/opt/spdk/scripts:$PATH"
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
cmake --build . -j5 --target towerd latency
if [[ ${1:-} == expiry-interrupt ]]; then export TOWER_EXPIRY_WATCH=1; fi
if [[ ${TOWER_EXPIRY_WATCH:-} == 1 ]]; then
    cmake --build . -j4 --target towerd_expiry latency_scratch
fi
case "${1:-}" in
    expiry-interrupt|group-probes|publish-gets*|early-*|independent-gets|overwrite-*|probe-queue*|runtime-probe-queue|runtime-probe-scan)
        cmake --build . -j3 --target towerctl ;;
esac
case "${1:-}" in
    expiry-interrupt) ;;
    prefix-burst*|prefix-width*|prefix-reads*|runtime*|expiry*|progress*|replace-*|ring-recovery|flow-recovery|fuse-recovery|queue-recovery|queue-paced-recovery|queue-trigger|queued-recovery)
        cmake -S /src -B . -DTOWER_SEASTAR=ON
        cmake --build . -j3 --target towerd_seastar ;;
esac
independent_host=
if [[ ${1:-} == cycle-turnover || ${1:-} == cycle-handoff ]]; then
    independent_host=${2:-}
fi
nqn=nqn.2025-01.io.towerdb:stall
transport="trtype:TCP adrfam:IPv4 traddr:127.0.0.1 trsvcid:4420 subnqn:$nqn"
trial() (
    local label=$1 rate=$2 dist=$3
    shift 3
    local output="/out/$label"
    if [[ $label != runtime-sets && $label != runtime-reclaim && $label != owners-* && $label != export-* && $label != runtime-overwrite && $label != runtime-signals && $label != runtime-order && $label != runtime-copy && $label != runtime-probe && $label != runtime-mget ]]; then
        mkdir "$output"
    fi
    echo "RUN $label $rate $dist"
    local memory=1024
    if [[ $label == live-set-* || $label == cycle-multidrive-* ]]; then memory=5120; fi
    if [[ $label == plain-group-* ]]; then memory=1536; fi
    if [[ $label == progress-*-room-* ]]; then memory=3072; fi
    local -a target_cmd=(/opt/spdk/build/bin/nvmf_tgt --no-pci --no-huge -s "$memory" -m 0x2)
    if [[ $label == cycle-native*arraywatch-* || $label == progress-cal-targetwatch || $label == cycle-multidrive-*-packed-[34] ]]; then
        # Link a test-only target against the same SPDK modules. The Docker
        # layer is discarded at exit. No change to a host installation.
        (cd /opt/spdk/app/nvmf_tgt && cp /src/ci/target_watch.c . &&
            make APP=tower_target C_SRCS=target_watch.c -j2)
        target_cmd=(/opt/spdk/app/nvmf_tgt/tower_target "$memory")
    fi
    "${target_cmd[@]}" > /tmp/target.log 2>&1 &
    pid=$!
    trap 'kill "$pid" 2>/dev/null || true; wait "$pid" || true' EXIT
    finish_target_watch() {
        kill -TERM "$pid"
        wait "$pid"
        trap - EXIT
        python3 -B /src/ci/target_watch.py "$output"
    }
    for _ in {1..100}; do
        kill -0 "$pid"
        if rpc.py rpc_get_methods > /dev/null 2>&1; then break; fi
        sleep .1
    done
    rpc.py -t 10 nvmf_create_transport -t TCP
    # Specific layouts take priority over workload tags like "-clean-".
    local size=512 capacity=8192
    case "$label" in
        # Exactly 4,155 4 KiB blocks, including the two commit blocks.
        replay-fill-*) size=16.23046875 ;;
        export-interrupt-*) size=4 ;;
        set-banks|set-ring|set-disconnect) size=32 ;;
        live-set-*|cycle-multidrive-*) size=1024 ;;
        export-replace-ring-*) size=$((9 * $1)) ;;
        export-replace-banks-*) size=$((16 * $1)) ;;
        prefix-burst-*|prefix-width-*|prefix-reads-*) size=16 ;;
        alloc-*|footprint-*|prefix-*|cycle-*|owners-slots) size=64 ;;
        progress-cal-*|poll-alloc) size=32 ;;
        progress-*-tight-*) size=224 ;;
        progress-*-room-*) size=2304 ;;
        expirehold-*) size=32 ;;
        expiry-*|expiry100-*|expiryio-*|expirywait-*) size=224 ;;
        plain-group-*) size=704 ;;
        density-*-compact-*|headroom-*|pace-*|path-*|front-*|resume-*|pending-*|hold-*|spread-*|admit-*|issued-*|margin-*|dispatch-*|drivers-*|steady-*|ramp-*|watch-*) size=64 ;;
        density-*|export-dense-banks-*) size=128 ;;
        export-*|fill-*|step-*|scan-*|mark-*|dest-*|ring-*|peak-*|size-*-64m-*) size=64 ;;
        size-*-32m-*|gate-*|flow-*|span-*|tick-*|fuse-*|pair-*) size=32 ;;
        runtime-overload-*|schedule-*|*-clean-*) size=192 ;;
    esac
    if [[ $label == plain-clean-bank-* ]]; then capacity=1000000; fi
    local sector=4096
    if [[ $label == sectors512-* || $label == runtime-sectors || $label == runtime-array-sectors ||
          $label == cycle-nativeasyncarraypages-* || $label == cycle-nativeasyncarraysectors-* ||
          $label == cycle-sectors-* || $label == cycle-pages-* ]]; then
        sector=512
    fi
    rpc.py bdev_malloc_create -b scratch "$size" "$sector"
    rpc.py nvmf_create_subsystem "$nqn" -a -s TOWER0001
    local target=scratch
    if [[ $label == progress-cal-* ]]; then
        rpc.py bdev_delay_create -b scratch -d delayed -r 100000 -t 100000 -w 0 -n 0
        target=delayed
    fi
    if [[ $label == expirehold-* || $label == owners-loans || $label == owners-loans-early || $label == owners-mget || $label == poll-alloc ]]; then
        rpc.py bdev_delay_create -b scratch -d delayed -r 50000 -t 50000 -w 0 -n 0
        target=delayed
    fi
    if [[ $label == runtime-overwrite ]]; then
        rpc.py bdev_delay_create -b scratch -d delayed -r 20000 -t 20000 -w 0 -n 0
        target=delayed
    fi
    if [[ $label == runtime-probe || $label == runtime-mget || $label == runtime-shared || $label == runtime-sectors ]]; then
        rpc.py bdev_delay_create -b scratch -d delayed -r 250000 -t 250000 -w 0 -n 0
        target=delayed
    fi
    if [[ $label == sectors*-*-120-* || $label == shared-*-120-* || $label == cycle-nativedrainwritedelay-* || $label == cycle-nativepublishdelay-* ||
          $label == cycle-nativepostcheckdelay-* || $label == cycle-nativeduringcheckdelay-* ||
          $label == cycle-nativehotkeydelay-* || $label == cycle-nativediskkeydelay-* ||
          $label == cycle-nativeearlydelay-* || $label == cycle-nativedraindelay-* ]]; then
        rpc.py bdev_delay_create -b scratch -d delayed -r 120 -t 120 -w 0 -n 0
        target=delayed
    fi
    if [[ $label == owners-probe-queue || $label == owners-publish ]]; then
        rpc.py bdev_delay_create -b scratch -d delayed -r 120000 -t 120000 -w 0 -n 0
        target=delayed
    fi
    if [[ $label == runtime-reclaim ]]; then
        rpc.py bdev_delay_create -b scratch -d delayed -r 45000 -t 45000 -w 30000 -n 30000
        target=delayed
    fi
    if [[ $label == owners-independent || $label == owners-scan-cut ]]; then
        rpc.py bdev_delay_create -b scratch -d delayed -r 120000 -t 120000 -w 200000 -n 200000
        target=delayed
    fi
    if [[ $label == nested-* || $label == runtime-sets ]]; then
        rpc.py bdev_delay_create -b scratch -d delayed -r 0 -t 0 -w 100000 -n 100000
        target=delayed
    fi
    if [[ $label == writes-*-2000 ]]; then
        rpc.py bdev_delay_create -b scratch -d delayed -r 0 -t 0 -w 2000 -n 2000
        target=delayed
    fi
    if [[ $label == runtime-copy ]]; then
        rpc.py bdev_delay_create -b scratch -d delayed -r 1000 -t 1000 -w 0 -n 0
        target=delayed
    fi
    if [[ $label == runtime-order || $label == owners-order || $label == stop-* ]]; then
        rpc.py bdev_delay_create -b scratch -d delayed -r 0 -t 0 -w 300000 -n 300000
        target=delayed
    fi
    rpc.py nvmf_subsystem_add_ns "$nqn" "$target"
    rpc.py nvmf_subsystem_add_listener "$nqn" -t tcp -a 127.0.0.1 -s 4420
    case "$label" in
        nested-*) python3 -B /src/tests/descriptor_reads_trial.py "$output"; return ;;
        writes-*) python3 -B /src/tests/write_progress_trial.py "$output"; return ;;
        runtime-sets)
            if [[ ${1:-} == mset ]]; then
                timeout 120 python3 -B /src/tests/runtime_mset.py
            else
                timeout 60 python3 -B /src/tests/runtime_sets.py
            fi
            return ;;
        runtime-reclaim) python3 -B /src/tests/runtime_reclaim.py "$@"; return ;;
        runtime-sectors) python3 -B /src/tests/runtime_shared.py --sector-gets; return ;;
        runtime-array-sectors) python3 -B /src/tests/runtime_array_sectors.py; return ;;
        runtime-shared) python3 -B /src/tests/runtime_shared.py; return ;;
        shared-*|sectors512-*|sectors4096-*) python3 -B /src/ci/shared_get_trial.py "$output"; return ;;
        set-disconnect)
            rpc.py bdev_malloc_create -b backing "$size" 4096
            rpc.py bdev_delay_create -b backing -d delayed -r 0 -t 0 -w 300000 -n 300000
            python3 -B /src/tests/set_disconnect.py "$output"
            return ;;
        set-banks|set-ring)
            python3 -B /src/tests/nvme_set.py "$output" "${label#set-}"
            return ;;
        live-capacity-*|live-set-*|cycle-multidrive-*)
            if [[ $label != live-capacity-* ]]; then
                for i in 2 3 4; do
                    rpc.py bdev_malloc_create -b "disk$i" "$size" 4096
                    rpc.py nvmf_create_subsystem "$nqn.$i" -a -s "TOWER000$i"
                    rpc.py nvmf_subsystem_add_ns "$nqn.$i" "disk$i"
                    rpc.py nvmf_subsystem_add_listener "$nqn.$i" -t tcp -a 127.0.0.1 -s 4420
                done
            fi
            if [[ $label == cycle-multidrive-* ]]; then
                python3 -B /src/ci/cycle_wire.py server tower-test /tmp/pki "$output"
                if [[ $label == *-packed-[34] ]]; then finish_target_watch; fi
            else
                python3 -B /src/ci/live_trial.py "$output"
            fi
            return ;;
        replay-fill-*)
            taskset -c 2 ./replay_fill "${label#replay-fill-}" | tee "$output/result"
            return ;;
        cycle-native*arrayplain-*|cycle-native*arraywatch-*|cycle-native*arraypaired-*|cycle-nativeasyncarraypages-*|cycle-nativeasyncarraysectors-*)
            python3 -B /src/ci/mget_trial.py "$output" "$@"
            if [[ $label == *arraywatch-* ]]; then finish_target_watch; fi
            return ;;
        cycle-nativedrainwrite*|cycle-nativepublish*|cycle-nativepostcheck*|cycle-nativeduringcheck*|cycle-nativehotkey-*|cycle-nativediskkey-*|cycle-nativehotkeydelay-*|cycle-nativediskkeydelay-*|cycle-nativeearly-*|cycle-nativedrain-*|cycle-nativeearlydelay-*|cycle-nativedraindelay-*|cycle-nativeparallel-*|cycle-nativeserial-*|cycle-nativefifo-*|cycle-nativeindependent-*)
            python3 -B /src/ci/group_probe_trial.py "$output" "$@"
            return ;;
        cycle-wire-*|cycle-minute-*|cycle-gaps-*|cycle-wait[12]-*|cycle-poll[12]-*|cycle-clock*|cycle-stream*|cycle-pulse*|cycle-native*|cycle-turn*)
            if [[ -n ${independent_host:-} ]]; then
                python3 -B /src/ci/cycle_wire.py server "$independent_host" /tmp/pki "$output" --separate-kernels
            else
                python3 -B /src/ci/cycle_wire.py server tower-test /tmp/pki "$output"
            fi
            return ;;
        cycle-*)
            python3 -B /src/ci/cycle_trial.py "$output"
            return ;;
        prefix-reads-*)
            python3 -B /src/ci/independent_trial.py "$output"
            return ;;
        prefix-burst-*|prefix-width-*)
            python3 -B /src/ci/prefix_burst.py "$output"
            return ;;
        alloc-*|footprint-*|prefix-*)
            python3 -B /src/ci/allocator_trial.py "$output"
            return ;;
        poll-alloc)
            python3 -B /src/tests/poll_alloc.py "$output"
            return ;;
        progress-cal-targetwatch)
            python3 -B /src/tests/target_delay.py "$output" "$pid"
            finish_target_watch
            return ;;
        progress-cal-ownerwatch)
            python3 -B /src/tests/owner_delay.py
            return ;;
        progress-*)
            python3 -B /src/tests/progress_trial.py "$output" "$pid"
            return ;;
        expirehold-*)
            python3 -B /src/tests/expiry_delay.py "$output"
            return ;;
        expiry-*|expiry100-*|expiryio-*|expirywait-*)
            python3 -B /src/tests/expiry_churn.py "$output"
            return ;;
        wide-*|wake-*|density-*|headroom-*|pace-*|path-*|front-*|resume-*|pending-*|hold-*|spread-*|admit-*|issued-*|margin-*|dispatch-*|drivers-*|steady-*|ramp-*|watch-*)
            python3 -B /src/ci/wide_trial.py "$output" "$pid"
            return ;;
    esac
    if [[ $label == stop-* ]]; then
        python3 -B /src/ci/contended_shutdown.py "$output"
        return
    fi
    if [[ $label == route-* || $label == accept-* || $label == pause-* || $label == work-* || $label == sync-* || $label == probe-* || $label == contend-* ]]; then
        python3 -B /src/ci/route_trial.py "$output"
        return
    fi
    if [[ $label == fill-* || $label == step-* || $label == scan-* || $label == mark-* || $label == dest-* || $label == ring-* || $label == peak-* || $label == size-* || $label == gate-* || $label == flow-* || $label == span-* || $label == tick-* || $label == fuse-* || $label == pair-* ]]; then
        python3 -B /src/ci/fill_trial.py "$output"
        return
    fi
    if [[ $label == export-interrupt-* ]]; then
        python3 -B /src/tests/replace_interrupt.py "$@"
        return
    fi
    if [[ $label == export-replace-* ]]; then
        local replacement="${nqn}.replacement"
        rpc.py bdev_malloc_create -b replacement "$size" 4096
        rpc.py nvmf_create_subsystem "$replacement" -a -s TOWER0002
        rpc.py nvmf_subsystem_add_ns "$replacement" replacement
        rpc.py nvmf_subsystem_add_listener "$replacement" -t tcp -a 127.0.0.1 -s 4420
        python3 -B /src/tests/replace_nvme.py "$@"
        return
    fi
    if [[ $label == export-* ]]; then
        python3 -B /src/tests/spdk_export.py "$@"
        return
    fi
    if [[ $label == owners-publish ]]; then
        if [[ $1 == gate ]]; then
            shift
            python3 -B /src/tests/runtime_gate.py "$@"
            return
        fi
        python3 -B /src/tests/runtime_publish.py "$@"
        return
    fi
    if [[ $label == owners-probe-queue ]]; then
        python3 -B /src/tests/runtime_probe_queue.py "$@"
        return
    fi
    if [[ $label == owners-scan-cut ]]; then
        python3 -B /src/tests/runtime_probe_scan.py "$@"
        return
    fi
    if [[ $label == owners-independent ]]; then
        python3 -B /src/tests/runtime_independent.py "$@"
        return
    fi
    if [[ $label == owners-mget ]]; then
        python3 -B /src/tests/owner_mget.py
        return
    fi
    if [[ $label == owners-loans || $label == owners-loans-early ]]; then
        # Ensure cleanup even if the disconnection test exits while the target is stopped.
        trap 'kill -CONT "$pid" 2>/dev/null || true; kill "$pid" 2>/dev/null || true; wait "$pid" || true' EXIT
        python3 -B /src/tests/reply_loans.py "$pid" "$@"
        return
    fi
    if [[ $label == owners-slots ]]; then
        python3 -B /src/ci/slot_trial.py "$@"
        return
    fi
    if [[ $label == owners-* ]]; then
        python3 -B /src/tests/spdk_group.py "${label#owners-}" "$@"
        return
    fi
    if [[ $label == runtime-overwrite || $label == runtime-signals || $label == runtime-order || $label == runtime-copy || $label == runtime-probe || $label == runtime-mget ]]; then
        python3 -B "/src/tests/runtime_${label#runtime-}.py" "$@"
        return
    fi
    if [[ $label == pressure-* || $label == copy-* || $label == mirror-* || $label == sparse-* ]]; then
        python3 -B /src/ci/pressure.py "$output"
        return
    fi
    if [[ $label == runtime-* || $label == schedule-* ]]; then
        python3 -B /src/ci/runtime_trial.py "$output"
        return
    fi
    if [[ $label == peer-test || $label == peer-poll || $label == peer-busy ]]; then
        local peer_opts=()
        if [[ $label != peer-test ]]; then peer_opts+=(--poll-workers 2); fi
        if [[ $label == peer-busy ]]; then peer_opts+=(--poll-proxy); fi
        local certs
        certs=$(mktemp -d)
        export TOWER_PASSWORD=$(openssl rand -hex 24)
        PYTHONPATH=/src/tests python3 -B -c "from tls import certificates, Path; certificates(Path('$certs'))"
        python3 -B /src/ci/peer_trial.py server 127.0.0.1 "$certs" --ram-test "${peer_opts[@]}" > "$output/server" &
        server=$!
        trap 'kill "$server" "$pid" 2>/dev/null || true' EXIT
        timeout 90 python3 -B /src/ci/peer_trial.py client 127.0.0.1 "$certs" --ram-test "${peer_opts[@]}" > "$output/client"
        wait "$server"
        trap 'kill "$pid" 2>/dev/null || true; wait "$pid" || true' EXIT
        grep -qx 'PEER_COMPLETE server' "$output/server"
        grep -qx 'PEER_COMPLETE client' "$output/client"
        return
    fi
    if [[ $label == *-proxy-* || $label == *-tls-* || $label == *-direct-* ]]; then
        python3 -B /src/ci/proxy_trial.py "$output"
        return
    fi
    local trace=(--trace-requests) mix=() spin=()
    if [[ $dist == hot ]]; then mix=(128 90); fi
    if [[ $label == plain* ]]; then trace=(); fi
    if [[ $label == *-early-* ]]; then spin=(--spin-us 300); fi
    taskset -c 0-3 ./towerd --nvme-tcp "$transport" --keys "$capacity" --initialize \
        --reactor --durability durable --read-depth 8 --cache-mib 4 --overlap-reads \
        --async-writes "${trace[@]}" "$@" > "$output/server" &
    server=$!
    trap 'kill "$server" "$pid" 2>/dev/null || true' EXIT
    for _ in {1..200}; do
        kill -0 "$server"
        if [[ $(redis-cli -p 6380 PING 2>/dev/null) == PONG ]]; then break; fi
        sleep .05
    done
    test "$(redis-cli -p 6380 PING)" = PONG
    local start before elapsed cpu
    start=$(date +%s%N)
    before=$(awk '{print $14 + $15}' "/proc/$server/stat")
    taskset -c 6-7 timeout 90 ./latency "${trace[@]}" "${spin[@]}" 6380 16 "$rate" 8 4096 8192 "${mix[@]}" > "$output/client"
    elapsed=$(( $(date +%s%N) - start ))
    cpu=$(( $(awk '{print $14 + $15}' "/proc/$server/stat") - before ))
    redis-cli -p 6380 INFO | tr -d '\r' > "$output/info"
    echo "server_millicpu:$(( cpu * 1000000000000 / $(getconf CLK_TCK) / elapsed ))" >> "$output/info"
    grep -qx 'rejected_commands:0' "$output/info"
    grep -qx 'keys:4096' "$output/info"
    kill -TERM "$server"
    wait "$server"
    trap 'kill "$pid" 2>/dev/null || true; wait "$pid" || true' EXIT
    grep -E '^(GET |LOAD |DISPATCH )' "$output/client"
)
case "${1:-sweep}" in
    nvme-set-faults) trial set-disconnect 0 recovery ;;
    nvme-set)
        cmake --build . -j3 --target towerctl replacement_tests
        ./replacement_tests
        trial set-banks 0 recovery
        trial set-ring 0 recovery ;;
    live-set)
        cmake --build . -j3 --target route_counts
        trial live-set-low 0 capacity
        trial live-set-high 0 capacity ;;
    live-capacity)
        cmake --build . -j3 --target route_counts
        trial live-capacity-low 0 capacity
        trial live-capacity-high 0 capacity ;;
    sweep)
        for rate in 1000 3000 4500; do
            trial "uniform-$rate" "$rate" uniform
            trial "hot-$rate" "$rate" hot
        done ;;
    pacing)
        for rate in 1000 4500; do
            trial "$rate-base-1" "$rate" uniform
            trial "$rate-early-1" "$rate" uniform
            trial "$rate-early-2" "$rate" uniform
            trial "$rate-base-2" "$rate" uniform
        done ;;
    fairness)
        for group in plain trace; do
            for dist in uniform hot; do
                trial "$group-$dist-base-1" 4500 "$dist"
                trial "$group-$dist-yield-1" 4500 "$dist" --yield-reads
                trial "$group-$dist-yield-2" 4500 "$dist" --yield-reads
                trial "$group-$dist-base-2" 4500 "$dist"
            done
        done ;;
    group)
        for setting in uniform-4500 uniform-12000 hot-12000; do
            dist=${setting%-*}
            rate=${setting#*-}
            trial "plain-group-$setting-single-1" "$rate" "$dist"
            trial "plain-group-$setting-eight-1" "$rate" "$dist" --group-sets 8
            trial "plain-group-$setting-eight-2" "$rate" "$dist" --group-sets 8
            trial "plain-group-$setting-single-2" "$rate" "$dist"
        done ;;
    reserve)
        trial "plain-clean-bank-default-1" 4500 uniform
        trial "plain-clean-bank-reserved-1" 4500 uniform --reserve-checkpoint
        trial "plain-clean-bank-reserved-2" 4500 uniform --reserve-checkpoint
        trial "plain-clean-bank-default-2" 4500 uniform ;;
    cleaning)
        trial "plain-clean-base-1" 4500 uniform
        trial "plain-clean-yield-1" 4500 uniform --yield-reads
        trial "plain-clean-yield-2" 4500 uniform --yield-reads
        trial "plain-clean-base-2" 4500 uniform ;;
    sparse)
        for setting in cost steady; do
            rate=32000
            if [[ $setting == steady ]]; then rate=4500; fi
            for dist in uniform hot; do
                for choice in scan-1 skip-1 skip-2 scan-2; do
                    trial "sparse-$setting-$dist-clean-$choice" "$rate" "$dist"
                done
            done
        done ;;
    mirrors)
        for setting in cost steady long; do
            rate=32000
            if [[ $setting == steady ]]; then rate=4500; fi
            for dist in uniform hot; do
                for choice in async-1 defer-1 defer-2 async-2; do
                    trial "mirror-$setting-$dist-clean-$choice" "$rate" "$dist"
                done
            done
        done ;;
    copy-cost)
        for dist in uniform hot; do
            for choice in sync-1 async-1 async-2 sync-2; do
                trial "copy-cost-$dist-clean-$choice" 32000 "$dist"
            done
        done ;;
    copy-load)
        for setting in steady long; do
            rate=4500
            if [[ $setting == long ]]; then rate=32000; fi
            for dist in uniform hot; do
                for choice in sync-1 async-1 async-2 sync-2; do
                    trial "copy-$setting-$dist-clean-$choice" "$rate" "$dist"
                done
            done
        done ;;
    copy)
        for tracing in plain trace; do
            for dist in uniform hot; do
                for size in clean roomy; do
                    for choice in sync-1 async-1 async-2 sync-2; do
                        trial "copy-$tracing-$dist-$size-$choice" 32000 "$dist"
                    done
                done
            done
        done ;;
    pressure)
        for tracing in plain trace; do
            for dist in uniform hot; do
                for choice in roomy-1 clean-1 clean-2 roomy-2; do
                    trial "pressure-$tracing-$dist-$choice" 32000 "$dist"
                done
            done
        done ;;
    schedule)
        for dist in overload skewed uniform hot; do
            rate=4500
            if [[ $dist == overload || $dist == skewed ]]; then rate=32000; fi
            for choice in inline-1 yield-1 budget-1 budget-2 yield-2 inline-2; do
                trial "schedule-$dist-$choice" "$rate" "$dist"
            done
        done ;;
    steady|ramp|watch)
        # Use the same order as the report, including both reversed passes.
        cases=$(PYTHONPATH=/src/ci python3 -B -c 'from wide_report import order; import sys; print(*order(sys.argv[1]))' "$1")
        for label in $cases; do
            IFS=- read -r suite width dist mode rep <<< "$label"
            rate=32000
            if [[ $suite == ramp ]]; then rate=$(("${mode%k}" * 1000)); fi
            trial "$label" "$rate" "$dist"
        done ;;
    dispatch|drivers)
        for dist in uniform hot; do
            for setting in threads-1 poll-1 poll-2 threads-2; do
                trial "$1-4-$dist-$setting" 32000 "$dist"
            done
        done ;;
    margin)
        for dist in uniform hot; do
            for setting in 60us-1 90us-1 90us-2 60us-2; do
                trial "margin-4-$dist-$setting" 32000 "$dist"
            done
        done ;;
    admit|issued)
        for dist in uniform hot; do
            for setting in commit-1 queued-1 queued-2 commit-2; do
                trial "$1-4-$dist-$setting" 32000 "$dist"
            done
        done ;;
    spread)
        for dist in uniform hot; do
            for setting in two-1 eight-1 eight-2 two-2; do
                trial "spread-4-$dist-$setting" 32000 "$dist"
            done
        done ;;
    pending|hold)
        for dist in uniform hot; do
            for setting in clean-1 commit-1 commit-2 clean-2; do
                trial "$1-4-$dist-$setting" 32000 "$dist"
            done
        done ;;
    front|resume)
        for dist in uniform hot; do
            for setting in wait-1 read-1 read-2 wait-2; do
                trial "$1-4-$dist-$setting" 32000 "$dist"
            done
        done ;;
    path)
        for dist in uniform hot; do
            for setting in plain-1 trace-1 trace-2 plain-2; do
                trial "path-4-$dist-$setting" 32000 "$dist"
            done
        done ;;
    pace)
        for dist in uniform hot; do
            for setting in normal-1 paced-1 paced-2 normal-2; do
                trial "pace-4-$dist-$setting" 32000 "$dist"
            done
        done ;;
    headroom)
        for dist in uniform hot; do
            for setting in compact-1 compact-2; do
                trial "headroom-4-$dist-$setting" 32000 "$dist"
            done
        done ;;
    density)
        for dist in uniform hot; do
            for setting in banks-1 ring-1 compact-1 compact-2 ring-2 banks-2; do
                trial "density-4-$dist-$setting" 32000 "$dist"
            done
        done ;;
    wake)
        for dist in uniform hot; do
            for setting in pipe-1 adaptive-1 adaptive-2 pipe-2; do
                trial "wake-4-$dist-$setting" 32000 "$dist"
            done
        done ;;
    wide)
        for dist in uniform hot; do
            for setting in sleep-1 spin-1 spin-2 sleep-2; do
                trial "wide-4-$dist-$setting" 32000 "$dist"
            done
        done ;;
    contend-stop)
        for setting in alone shared; do
            trial "stop-$setting" 0 recovery
        done ;;
    contend-pairs)
        for setting in clients-1 both-1 both-2 clients-2; do
            trial "contend-4-uniform-plain-$setting" 32000 uniform
        done ;;
    contend)
        for setting in alone-1 target-1 first-1 shared-1 shared-2 first-2 target-2 alone-2; do
            trial "contend-4-uniform-plain-$setting" 32000 uniform
        done ;;
    fuse|pair)
        for dist in uniform hot; do
            for setting in split-1 join-1 join-2 split-2; do
                trial "$1-2304-$dist-$setting" 16000 "$dist"
            done
        done ;;
    tick)
        for dist in uniform hot; do
            for setting in wall-1 cpu-1 cpu-2 wall-2; do
                trial "tick-2304-$dist-$setting" 16000 "$dist"
            done
        done ;;
    span)
        for dist in uniform hot; do
            for setting in plain-1 trace-1 trace-2 plain-2; do
                trial "span-2304-$dist-$setting" 16000 "$dist"
            done
        done ;;
    flow)
        for dist in uniform hot; do
            for setting in sync-1 async-1 async-2 sync-2; do
                trial "flow-2304-$dist-$setting" 16000 "$dist"
            done
        done ;;
    gate)
        for dist in uniform hot; do
            for setting in 75-1 94-1 94-2 75-2; do
                trial "gate-2304-$dist-$setting" 16000 "$dist"
            done
        done ;;
    size)
        for dist in uniform hot; do
            for setting in 64m-1 32m-1 32m-2 64m-2; do
                trial "size-2304-$dist-$setting" 16000 "$dist"
            done
        done ;;
    ring|peak)
        rate=16000
        if [[ $1 == peak ]]; then rate=32000; fi
        for dist in uniform hot; do
            for setting in bank-1 fifo-1 fifo-2 bank-2; do
                trial "$1-2304-$dist-$setting" "$rate" "$dist"
            done
        done ;;
    dest)
        for dist in uniform hot; do
            for setting in sync-1 async-1 async-2 sync-2; do
                trial "dest-2304-$dist-$setting" 16000 "$dist"
            done
        done ;;
    scan|mark)
        for dist in uniform hot; do
            for setting in window-1 skip-1 skip-2 window-2; do
                trial "$1-2304-$dist-$setting" 16000 "$dist"
            done
        done ;;
    step)
        for dist in uniform hot; do
            for setting in 50-1 25-1 10-1 10-2 25-2 50-2; do
                trial "step-2304-$dist-$setting" 16000 "$dist"
            done
        done ;;
    fill)
        for live in 1536 2304; do
            for dist in uniform hot; do
                for setting in full-1 defer-1 defer-2 full-2; do
                    trial "fill-$live-$dist-$setting" 16000 "$dist"
                done
            done
        done ;;
    probes)
        for n in 2 4; do
            for dist in uniform hot; do
                for setting in sync-plain-1 probe-plain-1 probe-plain-2 sync-plain-2 sync-trace-1 probe-trace-1; do
                    local_mode=${setting#*-}
                    trial "${setting%%-*}-$n-$dist-${local_mode%-*}-rotate-${setting##*-}" 32000 "$dist"
                done
            done
        done ;;
    work)
        for n in 2 4; do
            for dist in uniform hot; do
                for setting in plain-rotate-1 trace-rotate-1 trace-rotate-2 plain-rotate-2; do
                    trial "work-$n-$dist-$setting" 32000 "$dist"
                done
            done
        done ;;
    pause)
        for dist in uniform hot; do
            for mode in plain trace; do
                for setting in redis-1 rotate-1 rotate-2 redis-2; do
                    n=4
                    if [[ $setting == redis-* ]]; then n=1; fi
                    trial "pause-$n-$dist-$mode-$setting" 32000 "$dist"
                done
            done
        done ;;
    accept)
        for n in 2 4; do
            for dist in uniform hot; do
                for mode in plain trace; do
                    for policy in shared-1 rotate-1 rotate-2 shared-2; do
                        trial "accept-$n-$dist-$mode-$policy" 32000 "$dist"
                    done
                done
            done
        done ;;
    routes)
        for n in 2 4; do
            for dist in uniform hot; do
                for case in trace-2-1 plain-4-1 trace-4-1 plain-2-1 plain-2-2 trace-4-2 plain-4-2 trace-2-2; do
                    trial "route-$n-$dist-$case" 32000 "$dist"
                done
            done
        done ;;
    route-test) trial route-2-uniform-trace-2-0 32000 uniform ;;
    owners)
        for dist in uniform hot; do
            for pair in 1-1 2-1 4-1 4-2 2-2 1-2; do
                trial owners-compare 32000 "$dist" "${pair%-*}" "$dist" "${pair#*-}"
            done
        done ;;
    burst)
        cmake --build . -j4 --target towerctl
        for mode in scan-1 skip-1 skip-2 scan-2; do
            trial "export-$mode" 0 recovery 1 "$mode"
        done ;;
    witness-appends)
        cmake --build . -j4 --target towerctl
        for n in 1 2 4; do
            trial "export-appends-$n" 0 recovery "$n" appends
        done ;;
    witness)
        cmake --build . -j4 --target towerctl
        for n in 1 2 4; do
            trial "export-witness-$n" 0 recovery "$n" witness
        done ;;
    expiry-native-[14]-[018]-[12]|expiry-native-4-32-[12]|expiry-seastar-1-[08]-1|\
    expiry100-native-[14]-[018]-[12]|expiry100-native-4-32-[12]|expiry100-seastar-1-[08]-1)
        trial "$1" 0 expiry ;;
    expiryio-*-*-*-*|expirywait-*-*-*-*)
        trial "$1" 0 expiry ;;
    prefix)
        for mix in uniform skew; do
            for choice in fixed-1 scaled-1 scaled-2 fixed-2; do
                trial "prefix-$mix-$choice" 16000 "$mix"
            done
        done ;;
    cycle)
        for count in 6600 7780; do
            for choice in single-1 packed-1 packed-2 single-2; do
                trial "cycle-ttl-$count-$choice" 16000 churn
            done
        done ;;
    replay-fill)
        cmake --build . -j3 --target replay_fill
        for arm in sync-single sync-packed async-packed async-single; do
            trial "replay-fill-$arm" 0 replay
        done ;;
    cycle-trace)
        for option in base-1 probe-1 space-1 both-1 both-2 space-2 probe-2 base-2; do
            trial "cycle-trace-${option%-*}-7780-single-${option#*-}" 16000 churn
        done ;;
    cycle-wire|cycle-minute|cycle-gaps|cycle-proxy|cycle-clock|cycle-stream|cycle-pulse|cycle-native|cycle-nativecheck|cycle-multidrive|cycle-ownerwatch|cycle-targetwatch|cycle-reportcpu|cycle-admission|cycle-turnover|cycle-handoff|cycle-burst)
        opts=()
        if [[ $1 != cycle-wire ]]; then opts+=("--${1#cycle-}"); fi
        labels=$(python3 -B /src/ci/cycle_wire.py order "${opts[@]}")
        for label in $labels; do
            rate=${label#cycle-*-}
            trial "$label" "${rate%%-*}" churn
        done ;;
    descriptor-timeline)
        cmake --build . -j3 --target towerd_pulse latency_scratch towerctl
        labels=$(cd /src/ci && python3 -B -c 'from cycle_report import timeline_order; print(*timeline_order())')
        for label in $labels; do
            trial "$label" 16000 churn
        done ;;
    descriptor-classes)
        cmake --build . -j3 --target towerd_pulse latency_scratch towerctl
        labels=$(cd /src/ci && python3 -B -c 'from cycle_report import class_order; print(*class_order())')
        for label in $labels; do
            trial "$label" 16000 churn
        done ;;
    descriptor-width|descriptor-reuse)
        cmake --build . -j3 --target towerd_pulse latency_scratch
        labels=$(cd /src/ci && python3 -B -c 'from cycle_report import width_order, reuse_order; import sys; print(*(width_order if sys.argv[1] == "descriptor-width" else reuse_order)())' "$1")
        for label in $labels; do
            trial "$label" 16000 churn
        done ;;
    descriptor-pulses|descriptor-pairs)
        cmake --build . -j3 --target towerd_pulse latency_scratch
        labels=$(cd /src/ci && python3 -B -c 'from cycle_report import pulse_order; import sys; print(*pulse_order(paired=sys.argv[1] == "descriptor-pairs"))' "$1")
        for label in $labels; do
            trial "$label" 16000 churn
        done ;;
    sector-cycle)
        labels=$(cd /src/ci && python3 -B -c 'from cycle_report import sector_order; print(*sector_order())')
        for label in $labels; do
            trial "$label" 16000 churn
        done ;;
    socket-pass|socket-mild)
        labels=$(cd /src/ci && python3 -B -c 'from reply_pass import pass_order; import sys; print(*pass_order(sys.argv[1] == "socket-mild"))' "$1")
        rate=16000
        if [[ $1 == socket-mild ]]; then rate=4000; fi
        for label in $labels; do
            trial "$label" "$rate" churn
        done ;;
    socket-light)
        for arm in 0-1 1-1 1-2 0-2; do
            trial "cycle-light${arm%-*}-7820-packed-${arm#*-}" 4000 churn
        done ;;
    socket-replies)
        for arm in 0-1 1-1 1-2 0-2; do
            trial "cycle-send${arm%-*}-7820-packed-${arm#*-}" 16000 churn
        done ;;
    cycle-live)
        for arm in single-1 packed-1 packed-2 single-2; do
            trial "cycle-live-7820-$arm" 16000 churn
        done ;;
    cycle-compare)
        for arm in 7780-single-1 7780-packed-1 7820-packed-1 7820-single-1 \
                   7820-single-2 7820-packed-2 7780-packed-2 7780-single-2; do
            trial "cycle-trace-compare-$arm" 16000 churn
        done ;;
    cycle-ttl-*-*-*|cycle-live-7820-*-[12]|cycle-trace-*-7780-single-[12]|cycle-trace-compare-*-*-[12]) trial "$1" 16000 churn ;;
    prefix-reads-middle|prefix-width-middle|prefix-reads-pack|prefix-width-pack)
        choices=(mid-1 lead-1 lead-2 mid-2)
        if [[ $1 == *-pack ]]; then
            choices=(single-1 packed-1 packed-2 single-2)
        fi
        for runtime in native seastar; do
            for choice in "${choices[@]}"; do
                if [[ $1 == prefix-reads-* ]]; then
                    trial "prefix-reads-$runtime-${choice%-*}-16000-${choice##*-}" 16000 independent
                else
                    trial "prefix-width-$runtime-$choice" 0 burst
                fi
            done
        done ;;
    prefix-reads-4000|prefix-reads-16000)
        rate=${1##*-}
        for runtime in native seastar; do
            for choice in fixed-1 scaled-1 both-1 low-1 low-2 both-2 scaled-2 fixed-2; do
                trial "prefix-reads-$runtime-${choice%-*}-$rate-${choice##*-}" "$rate" independent
            done
        done ;;
    prefix-reads-*-*-*-*) trial "$1" "$(cut -d- -f5 <<< "$1")" independent ;;
    prefix-burst|prefix-width)
        choices=(fixed-1 scaled-1 scaled-2 fixed-2)
        if [[ $1 == prefix-width ]]; then
            choices=(fixed-1 scaled-1 both-1 low-1 low-2 both-2 scaled-2 fixed-2)
        fi
        for runtime in native seastar; do
            for choice in "${choices[@]}"; do
                trial "$1-$runtime-$choice" 0 burst
            done
        done ;;
    prefix-burst-*|prefix-width-*) trial "$1" 0 burst ;;
    prefix-*-*-*)
        dist=${1#prefix-}
        trial "$1" 16000 "${dist%%-*}" ;;
    alloc-poll)
        for mix in uniform skew; do
            for choice in base-poll1 reuse-poll1 reuse-poll2 base-poll2; do
                trial "alloc-$mix-glibc-$choice" 16000 "$mix"
            done
        done ;;
    alloc-test|alloc-timed|alloc-meter|footprint)
        cmake --build . -j4 --target towerd_meter
        if [[ $1 == footprint ]]; then
            for mem in glibc mimalloc; do
                for cap in 2048 2500000 25000000; do
                    trial "footprint-$mem-$cap" 0 idle
                done
            done
        else
            for mix in uniform skew; do
                if [[ $1 != alloc-meter ]]; then
                    for choice in glibc-base-1 glibc-reuse-1 mimalloc-reuse-1 mimalloc-base-1 mimalloc-base-2 mimalloc-reuse-2 glibc-reuse-2 glibc-base-2; do
                        trial "alloc-$mix-$choice" 16000 "$mix"
                    done
                fi
                if [[ $1 != alloc-timed ]]; then
                    for choice in glibc-base glibc-reuse mimalloc-reuse mimalloc-base; do
                        trial "alloc-$mix-$choice-meter" 16000 "$mix"
                    done
                fi
            done
        fi ;;
    alloc-*-*-*-*)
        if [[ $1 == *-meter ]]; then cmake --build . -j4 --target towerd_meter; fi
        dist=${1#alloc-}
        trial "$1" 16000 "${dist%%-*}" ;;
    footprint-*-*) trial "$1" 0 idle ;;
    target-cal) trial progress-cal-targetwatch 0 calibration ;;
    owner-cal) trial progress-cal-ownerwatch 0 calibration ;;
    progress-cal)
        for runtime in native seastar; do
            trial "progress-cal-$runtime" 0 calibration
        done ;;
    progress-native-[14]-*-*|progress-seastar-1-*-*)
        trial "$1" 16000 uniform ;;
    progress)
        for variant in native-1 seastar-1 native-4; do
            for layout in tight-1 room-1 room-2 tight-2; do
                trial "progress-$variant-$layout" 16000 uniform
            done
        done ;;
    expiry-delay)
        for runtime in native seastar; do
            for mode in wait-1 io-1 io-2 wait-2; do
                trial "expirehold-$runtime-$mode" 0 expiry
            done
        done ;;
    expiry-pairs)
        for variant in native-4-8 native-4-1 native-1-8 seastar-1-8; do
            trial "expirywait-$variant-1" 0 expiry
            trial "expiryio-$variant-1" 0 expiry
            trial "expiryio-$variant-2" 0 expiry
            trial "expirywait-$variant-2" 0 expiry
        done ;;
    expiry|expiry100)
        for rep in 1 2; do
            budgets=(0 1 8 32)
            if [[ $rep == 2 ]]; then budgets=(32 8 1 0); fi
            for budget in "${budgets[@]}"; do
                trial "$1-native-4-$budget-$rep" 0 expiry
            done
        done
        for runtime in native seastar; do
            for budget in 0 8; do
                trial "$1-$runtime-1-$budget-1" 0 expiry
            done
        done ;;
    expiry-restore)
        cmake --build . -j4 --target route_counts towerctl
        for mode in routing-async routing-async-spare routing-async-spare routing-async; do
            trial "export-$mode" 0 recovery 4 "$mode"
        done ;;
    route-recovery)
        cmake --build . -j4 --target route_counts towerctl
        for mode in routing routing-spare routing-spare routing; do
            trial "export-$mode" 0 recovery 4 "$mode"
        done ;;
    queue-trigger)
        cmake --build . -j4 --target towerctl
        for runtime in native-4 native-1 seastar-1; do
            for policy in clean-paced-94 clean-paced-90 commit-paced-90 commit-paced-94; do
                trial "export-queue-$runtime-$policy" 0 recovery "${runtime#*-}" "queue-${runtime%-*}-$policy"
            done
        done ;;
    queue-recovery|queue-paced-recovery|queued-recovery)
        cmake --build . -j4 --target towerctl
        policies=(clean commit)
        if [[ $1 == queue-paced-recovery ]]; then policies=(commit-paced clean-paced); fi
        if [[ $1 == queued-recovery ]]; then policies=(queued queued-paced); fi
        for runtime in native-4 native-1 seastar-1; do
            for policy in "${policies[@]}"; do
                trial "export-queue-$runtime-$policy" 0 recovery "${runtime#*-}" "queue-${runtime%-*}-$policy"
            done
        done ;;
    paced-recovery)
        cmake --build . -j4 --target towerctl
        for layout in ring paced paced ring; do
            trial "export-dense-$layout-4" 0 recovery 4 "dense-$layout"
        done ;;
    dense-recovery)
        cmake --build . -j4 --target towerctl
        for layout in banks ring; do
            trial "export-dense-$layout-4" 0 recovery 4 "dense-$layout"
        done ;;
    ring-recovery|flow-recovery|fuse-recovery)
        cmake --build . -j4 --target towerctl
        layout=${1%-recovery}
        for n in 1 2 4; do
            trial "export-$layout-$n" 0 recovery "$n" "$layout"
        done ;;
    replace-interrupt)
        cmake --build . -j4 --target replacement_tests
        ./replacement_tests
        for after in 0 1 2 3; do
            trial "export-interrupt-$after" 0 recovery "$after"
        done ;;
    replace-test)
        cmake --build . -j4 --target towerctl
        for layout in banks ring; do
            for n in 1 2 4; do
                trial "export-replace-$layout-$n" 0 recovery "$n" "$layout"
            done
        done ;;
    export-test)
        cmake --build . -j4 --target towerctl
        for n in 1 2 4; do
            trial "export-$n" 0 recovery "$n"
        done ;;
    owners-sparse)
        trial owners-sparse 32000 uniform 2
        trial owners-sparse 32000 uniform 4 ;;
    poll-alloc)
        cmake --build . -j4 --target towerd_meter
        trial poll-alloc 0 delayed ;;
    reply-slots)
        cmake --build . -j3 --target towerd_meter
        mkdir /out/reply-slots
        n=0
        for phase in meter timed; do
            for arm in promise slot slot promise; do
                n=$((n+1))
                trial owners-slots 0 recovery "/out/reply-slots/$n" "$phase" "$arm"
            done
        done ;;
    reply-slots-next)
        mkdir /out/reply-slots-next
        n=0
        for arm in promise slot slot promise; do
            n=$((n+1))
            trial owners-slots 0 recovery "/out/reply-slots-next/$n" next "$arm"
        done ;;
    reply-pass-disconnect)
        for mode in control scan collect send; do
            trial owners-loans 0 recovery --trace-reply-pass "$mode"
            trial owners-loans 0 recovery --trace-reply-pass "$mode" --reply-slots
        done ;;
    reply-loans)
        trial owners-loans 0 recovery
        trial owners-loans-early 0 recovery --early-replies
        trial owners-loans 0 recovery --reply-slots
        trial owners-loans-early 0 recovery --early-replies --reply-slots ;;
    owners-ttl)
        trial owners-ttl 0 recovery ;;
    owners-test)
        trial owners-ttl 0 recovery
        trial owners-loans 0 recovery
        trial owners-order 0 ordering
        trial owners-relaxed 0 idle
        trial owners-mixed 0 recovery 2
        trial owners-mixed 0 recovery 4 ;;
    runtime-sets) trial runtime-sets 0 ordering ;;
    runtime-mset) trial runtime-sets 0 ordering mset ;;
    runtime-test)
        timeout 40 python3 -B /src/tests/runtime_files.py ./towerd_seastar
        timeout 40 python3 -B /src/tests/runtime_ring_cache.py ./towerd ./towerd_seastar
        timeout 30 python3 -B /src/tests/redis_compat.py ./towerd_seastar --reactor
        timeout 60 python3 -B /src/tests/tls.py ./towerd_seastar ./latency --reactor
        timeout 40 python3 -B /src/tests/request_trace.py ./towerd_seastar ./latency
        trial runtime-signals 0 shutdown
        trial runtime-order 0 ordering
        trial runtime-sets 0 ordering ;;
    runtime-appends)
        trial runtime-copy 0 recovery --defer-mirrors --async-probes --async-appends
        trial owners-appends 32000 uniform 2
        trial owners-appends 32000 uniform 4 ;;
    array-sectors)
        labels=$(cd /src/ci && python3 -B -c 'from cycle_report import array_sector_order; print(*array_sector_order())')
        for label in $labels; do
            trial "$label" 16000 uniform
        done ;;
    mget-paired|mget-paired-trace)
        trace_args=()
        if [[ $1 == mget-paired-trace ]]; then trace_args+=(--trace-client); fi
        labels=$(cd /src/ci && python3 -B -c 'from cycle_report import paired_mget_order; print(*paired_mget_order())')
        for label in $labels; do
            trial "$label" 16000 uniform "${trace_args[@]}"
        done ;;
    mget-load|mget-load-repeat)
        labels=$(cd /src/ci && python3 -B -c 'from cycle_report import matched_mget_order; print(*matched_mget_order())')
        for label in $labels; do
            if [[ $1 == mget-load-repeat && $label == *-1 ]]; then continue; fi
            trial "$label" 16000 uniform
        done ;;
    independent-gets)
        labels=$(cd /src/ci && python3 -B -c 'from cycle_report import independent_order; print(*independent_order())')
        for label in $labels; do
            trial "$label" 16000 uniform
        done ;;
    runtime-publish-gate)
        trial owners-publish 0 ordering gate "${@:2}" ;;
    runtime-publish)
        trial owners-publish 0 ordering 1
        trial owners-publish 0 ordering 2 ;;
    publish-gets|publish-gets-delay)
        labels=$(cd /src/ci && python3 -B -c 'from cycle_report import publish_order; import sys; print(*publish_order(sys.argv[1] == "publish-gets-delay"))' "$1")
        for label in $labels; do
            trial "$label" 16000 uniform
        done ;;
    runtime-nested)
        for arm in native-off native-read seastar-read seastar-off four-off four-read; do
            trial "nested-$arm" 0 progress
        done ;;
    runtime-writes)
        for setting in native-0 native-2000 seastar-2000 seastar-0 four-0 four-2000; do
            trial "writes-$setting" 0 progress
        done ;;
    runtime-sectors) trial runtime-sectors 0 ordering ;;
    runtime-array-sectors) trial runtime-array-sectors 0 ordering ;;
    runtime-shared) trial runtime-shared 0 ordering ;;
    runtime-ranges)
        for label in "${@:2}"; do
            trial "sectors$label" 16000 comparison
        done ;;
    runtime-share)
        # One fresh namespace per arm, same physical size and key schedule.
        for label in "${@:2}"; do
            trial "shared-$label" 16000 comparison
        done ;;
    runtime-scan-cut)
        trial owners-scan-cut 0 ordering 1
        trial owners-scan-cut 0 ordering 2 ;;
    runtime-probe-scan)
        trial owners-probe-queue 0 ordering 1 --scan
        trial owners-probe-queue 0 ordering 2 --scan ;;
    runtime-probe-early)
        trial owners-probe-queue 0 ordering 1 --early
        trial owners-probe-queue 0 ordering 2 --early ;;
    runtime-probe-queue)
        trial owners-probe-queue 0 ordering 1
        trial owners-probe-queue 0 ordering 2 ;;
    expiry-interrupt)
        trial cycle-nativepostcheckdelay-16000-mtls-7820-packed-1 16000 uniform --interrupt ;;
    probe-queue|probe-queue-delay)
        labels=$(cd /src/ci && python3 -B -c 'from cycle_report import probe_queue_order; import sys; print(*probe_queue_order(sys.argv[1] == "probe-queue-delay"))' "$1")
        for label in $labels; do
            trial "$label" 16000 uniform
        done ;;
    overwrite-cache|overwrite-delay)
        labels=$(cd /src/ci && python3 -B -c 'from cycle_report import overwrite_order; import sys; print(*overwrite_order(sys.argv[1] == "overwrite-delay"))' "$1")
        for label in $labels; do
            trial "$label" 16000 uniform
        done ;;
    early-probes|early-delay)
        labels=$(cd /src/ci && python3 -B -c 'from cycle_report import early_probe_order; import sys; print(*early_probe_order(sys.argv[1] == "early-delay"))' "$1")
        for label in $labels; do
            trial "$label" 16000 uniform
        done ;;
    group-probes)
        for setting in serial:1 parallel:1 parallel:2 serial:2; do
            trial "cycle-native${setting%:*}-16000-mtls-7820-packed-${setting#*:}" 16000 uniform
        done ;;
    mget-owners)
        trial owners-mget 0 recovery ;;
    runtime-maintenance)
        trial owners-independent 0 ordering 1 maintenance
        trial owners-independent 0 ordering 2 maintenance ;;
    runtime-independent)
        trial owners-independent 0 ordering 1
        trial owners-independent 0 ordering 2 ;;
    runtime-mget)
        trial runtime-mget 0 ordering
        trial owners-mget 0 recovery ;;
    runtime-overwrite) trial runtime-overwrite 0 ordering ;;
    runtime-reclaim)
        for overlap in 0 1 1 0; do
            for runtime in native seastar; do
                trial runtime-reclaim 0 ordering "$runtime" "$overlap"
            done
        done ;;
    runtime-early) trial runtime-probe 0 ordering ;;
    runtime-probes)
        trial runtime-probe 0 ordering
        trial runtime-copy 0 recovery --defer-mirrors --async-probes
        trial owners-probes 32000 uniform 2
        trial owners-probes 32000 uniform 4 ;;
    runtime-copy) trial runtime-copy 0 recovery ;;
    runtime-mirrors) trial runtime-copy 0 recovery --defer-mirrors ;;
    runtime-sparse) trial runtime-copy 0 recovery --defer-mirrors --skip-empty ;;
    runtime-signals) trial runtime-signals 0 shutdown ;;
    runtime-smoke) trial runtime-smoke-seastar-1 1000 smoke ;;
    runtime)
        for dist in ping cache uniform hot clean overload; do
            rate=4500
            if [[ $dist == overload ]]; then rate=32000; fi
            for choice in native-1 seastar-1 seastar-2 native-2; do
                trial "runtime-$dist-$choice" "$rate" "$dist"
            done
        done ;;
    peer-test|peer-poll|peer-busy) trial "$1" 1000 uniform ;;
    loopback)
        for dist in uniform hot; do
            for route in direct-1 proxy-1 tls-1 tls-2 proxy-2 direct-2; do
                trial "trace-$dist-$route" 4500 "$dist"
            done
        done ;;
    transport)
        for dist in uniform hot; do
            for route in direct-1 proxy-1 tls-1 tls-2 proxy-2 direct-2; do
                trial "plain-$dist-$route" 4500 "$dist"
            done
            for route in direct-1 proxy-1 tls-1; do
                trial "trace-$dist-$route" 4500 "$dist"
            done
        done ;;
    *) exit 2 ;;
esac
