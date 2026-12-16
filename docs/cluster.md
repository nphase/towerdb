# Experimental replicated service

The optional Linux tower_cluster executable serves one fixed group of three voters. Each process owns its own persistent Raft directory. The leader proposes commands using libraft 0.22 with libuv TCP transport. The command carries the leader's timestamp so expiry decisions replay consistently. An acknowledged mutation has passed quorum replication and state-machine application. Reads are also logged, trading cost for a simple quorum check. ROLE is local and can lag an election. Treat TRYAGAIN or a timeout as an unknown outcome. Never blindly replay a non-idempotent increment.

This is a fault-testing implementation. All voters store the full data set. They do not split storage capacity across independent consensus groups. There is no membership change protocol, TLS, authenticated peer transport, client redirection or rolling reconfiguration. Use isolated networks only. Client sockets bind exclusively to loopback. Keep the same IDs, directory and peer tuples after a restart. Never bootstrap replacement voters from empty directories for an existing cluster.

## Run locally

Ubuntu 24.04 dependencies include build-essential, CMake, pkg-config, libraft-dev and libuv1-dev. The [Linux test image](../ci/Dockerfile) includes them. From the repository root:

```sh
docker build --target linux -t towerdb-linux - < ci/Dockerfile
docker run --rm -v "$PWD:/src:ro" towerdb-linux bash -ec '
  cmake -S /src -B . -G Ninja -DTOWER_RAFT=ON -DCMAKE_BUILD_TYPE=Release
  cmake --build . -j4
  ctest --output-on-failure'
python3 -B tests/isolation.py
```

The second test creates an isolated Docker network on 172.30.237.0/24 and three disposable containers. It disconnects only test members, keeps their client loopbacks reachable, then reconnects the old leader. The test removes the containers and network on exit. Use a host where this private subnet is free.

For a manual experiment on Linux, run each command in its own terminal using an empty working directory and a build with TOWER_RAFT enabled.

```sh
./build/tower_cluster 1 19000 ./voter1
./build/tower_cluster 2 19000 ./voter2
./build/tower_cluster 3 19000 ./voter3
```

Choose six free listener ports outside the Linux ephemeral port range shown in `/proc/sys/net/ipv4/ip_local_port_range`. A stopped voter temporarily releases its ports and another outgoing connection can claim them before it restarts. Peer ports are BASE + ID. Local RESP2 client ports are BASE + 10 + ID. Query each with redis-cli -p 19011 ROLE, changing the port to 19012 and 19013. Send commands to the leader. For distinct isolated hosts pass all three private IPv4 addresses after the directory in the same order to every node. The server does not publish an authenticated public listener.

## Migration and recovery

TOWER.OWNER key returns the current local shard, 0 or 1. TOWER.MOVE key target proposes migration of all keys sharing the top 16 hash bits. The ordered state machine copies records, including expiry, to the destination and tombstones the sources before changing ownership. This is a synchronous move between storage shards on each replica. Large moves can stall the entire group. Snapshot tests verify ownership after failover.

Two ephemeral file-backed engines per voter hold the materialized state. Each is capped at 8192 indexed records. The authoritative Raft journal and snapshots live in the voter directory. Snapshot format TWRRAFT1 includes the 65,536-byte routing table, length-delimited records, absolute expiry times and an integrity hash. Snapshots materialize all records in memory. An expired record is hidden on read but still consumes cluster capacity until removed or overwritten. A future sweep needs a replicated time decision.

The [process test](../tests/cluster.py) checks follower refusal, committed moves, suspended leader, recovery, lagging follower catch-up after 145 increments, minority write refusal and restart of all voters. The [isolation test](../tests/isolation.py) checks a live minority, progress on the other two nodes and healing. These finite scenarios do not prove consensus correctness under all faults.

Each voter records its ID, base port and all peer addresses in tower.identity and verifies them on subsequent starts. A mismatched configuration refuses startup. This file is a local consistency check, not peer authentication. Keep the full voter directory together. Directories from the first experimental build acquire this identity on the first new-version open, so verify their configuration manually before upgrading.
