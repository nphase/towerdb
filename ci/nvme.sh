#!/bin/bash
set -euo pipefail
export PATH="/opt/spdk/scripts:$PATH"
nqn=nqn.2025-01.io.towerdb:test
/opt/spdk/build/bin/nvmf_tgt --no-pci --no-huge -s 1024 -m 0x2 > /tmp/target.log 2>&1 &
pid=$!
trap 'kill "$pid" 2>/dev/null || true; tail -10 /tmp/target.log' EXIT
for _ in {1..100}; do if rpc.py rpc_get_methods > /dev/null 2>&1; then break; fi; sleep .1; done
rpc.py -t 10 nvmf_create_transport -t TCP
rpc.py bdev_malloc_create -b scratch 128 4096
rpc.py nvmf_create_subsystem "$nqn" -a -s TOWER0001
rpc.py nvmf_subsystem_add_ns "$nqn" scratch
rpc.py nvmf_subsystem_add_listener "$nqn" -t tcp -a 127.0.0.1 -s 4420
./disk_bench tcp "trtype:TCP adrfam:IPv4 traddr:127.0.0.1 trsvcid:4420 subnqn:$nqn"
python3 -B /src/tests/nvme.py ./towerd "trtype:TCP adrfam:IPv4 traddr:127.0.0.1 trsvcid:4420 subnqn:$nqn"
