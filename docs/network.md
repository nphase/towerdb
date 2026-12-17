# Private Redis access with mutual TLS

TowerDB binds its plaintext TCP socket to 127.0.0.1. The optional [HAProxy configuration](../deploy/haproxy.cfg) runs alongside one single-node server. It accepts TLS 1.3, requires a certificate issued by the configured client CA and forwards RESP over loopback. The server sees a local connection and still checks its own AUTH password. See the [HAProxy bind options](https://docs.haproxy.org/2.8/configuration.html#5.1-verify).

## Isolated test

From the repository root with Docker running, build the test image and start two containers on a private internal network.

```sh
docker build --target linux -t towerdb-linux - < ci/Dockerfile
bash ci/private-network.sh
```

The test publishes no host ports. It creates temporary server and client certificates and puts only the client fixtures, server CA and test connection details on the shared volume. The second container checks that it cannot reach the plaintext port. It then tests missing and untrusted client certificates, missing AUTH, a valid redis-py login, and a binary SET/GET/DEL/GET pipeline with a 256-byte key and 8 KiB value. The script removes the containers, network and volume on exit. The local CI variant runs `python3 -B tests/tls.py ./build/towerd` with HAProxy, OpenSSL and redis-py installed.

## Private host example

Use a dedicated host or network namespace. Restrict ingress to trusted clients. Supply real certificates from your private PKI and a dedicated client CA. The server PEM must contain its certificate chain and matching private key, readable only by the service account. Use a DNS name in the server certificate that clients verify. Keep CA private keys off the service host. Use a separate unprivileged process for HAProxy, with access only to the material it needs.

Start [towerd](server.md) on port 6380 with a nonempty `TOWER_PASSWORD` injected by the service manager. In the proxy process environment, replace the example IP with the host's private interface address. Check the configuration before starting the proxy.

```sh
export TOWER_TLS_LISTEN=10.10.0.12:6381
export TOWER_LOCAL_PORT=6380
export TOWER_SERVER_PEM=/etc/towerdb/server.pem
export TOWER_CLIENT_CA=/etc/towerdb/clients-ca.crt
haproxy -c -f deploy/haproxy.cfg && haproxy -db -f deploy/haproxy.cfg
```

On a client with the correct CA and its own certificate and key, supply the matching password via a protected environment. This example uses redis-py with hostname checking enabled.

```python
import os
import redis

db = redis.Redis(host="towerdb.internal.example", port=6381,
                 ssl=True, ssl_check_hostname=True, ssl_cert_reqs="required",
                 ssl_ca_certs="servers-ca.crt", ssl_certfile="client.crt",
                 ssl_keyfile="client.key", password=os.environ["TOWER_PASSWORD"],
                 socket_connect_timeout=3, socket_timeout=5)
assert db.ping()
```

## Boundaries

Any trusted client certificate plus the shared password grants the same command access. The proxy does not implement Redis ACLs, tenant isolation or certificate revocation management. Local processes can reach the plaintext socket. The example uses a 60-second inactivity timeout, a 480-connection proxy limit and no automatic write retries. An interrupted write can have an ambiguous outcome. Keep this experimental service private. The Raft transport is separate and outside this configuration. Measure proxy overhead on your own network before using any of the [loopback latency results](performance.md).

## Authenticated latency client

Use only a disposable test fixture. The [load generator](../tools/latency.cpp) preloads and overwrites `bench:*` keys. Set `TOWER_PASSWORD` in the process environment on both ends. Configure the [proxy](../deploy/haproxy.cfg) first for TLS. The existing positional CLI still connects to plaintext loopback. `--auth` authenticates on loopback. `--tls` takes a DNS name or IPv4 address, trusted CA file, client certificate chain and client key before the normal positional parameters.

```bash
./build/latency --auth 6380 16 4500 8 4096 8192
./build/latency --tls tower-test server-ca.crt client.crt client.key 6381 16 4500 8 4096 8192
```

CMake enables the remote path when OpenSSL 1.1.1 or later is available. The [client](../tools/latency_connection.hpp) requires TLS 1.3, verifies the server certificate chain and checks the requested DNS name or IP against the certificate. It sends AUTH after verification. The [integration test](../tests/tls.py) includes an untrusted client certificate, incorrect CA, wrong server name, incorrect password and missing password. Connections, authentication and preload precede the timed schedule. A request failure ends the trial without printing latency distributions.

Every connection sends one request at a time. The `DISPATCH` row splits GET dispatch delay into time occupied by the previous reply (`blocked_ns`) and the remaining time before the client calls send (`other_ns`). These two sums must equal `GET_SUM dispatch_ns`. The counters `after_get` and `after_set` count GETs already due when the preceding reply on that connection was verified. The remaining delay can include client scheduling and request construction. It cannot identify either cause on its own.

From the repository root, build the Linux image as described above and run `bash ci/network-smoke.sh`. This [test](../ci/network-smoke.sh) uses a private Docker network, a temporary password and test certificates. It checks direct, local TLS and cross-container TLS workloads with file-backed storage. No host ports are published.
