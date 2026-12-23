# SPDX-License-Identifier: BUSL-1.1
"""HAProxy and redis-py with ephemeral credentials. No host ports required."""
from contextlib import ExitStack
import json
import os
from pathlib import Path
import secrets
import socket
import sys
import shutil
import ssl
import subprocess
import tempfile
import time

from network import free_port, reply, serve

config = Path(__file__).resolve().parents[1] / "deploy/haproxy.cfg"


def certificates(root):
    def openssl(*args):
        subprocess.run(["openssl", *args], cwd=root, check=True, stdout=subprocess.DEVNULL)

    for name in ("server", "client", "untrusted"):
        ca = name + "-ca"
        openssl("req", "-x509", "-nodes", "-newkey", "ec", "-pkeyopt",
                "ec_paramgen_curve:prime256v1", "-days", "1", "-subj", "/CN=" + ca,
                "-keyout", ca + ".key", "-out", ca + ".crt",
                "-addext", "basicConstraints=critical,CA:TRUE",
                "-addext", "keyUsage=critical,keyCertSign,cRLSign",
                "-addext", "subjectKeyIdentifier=hash")
        openssl("req", "-new", "-nodes", "-newkey", "ec", "-pkeyopt",
                "ec_paramgen_curve:prime256v1", "-subj", "/CN=" + name,
                "-keyout", name + ".key", "-out", name + ".csr")
        usages = "serverAuth\nsubjectAltName=IP:127.0.0.1,DNS:tower-test" if name == "server" else "clientAuth"
        (root / "extensions").write_text("basicConstraints=critical,CA:FALSE\n"
                                         "authorityKeyIdentifier=keyid:always\n"
                                         "subjectKeyIdentifier=hash\n"
                                         "keyUsage=critical,digitalSignature\n"
                                         "extendedKeyUsage=" + usages + "\n")
        openssl("x509", "-req", "-days", "1", "-in", name + ".csr", "-CA", ca + ".crt",
                "-CAkey", ca + ".key", "-CAcreateserial", "-out", name + ".crt",
                "-extfile", "extensions")
    (root / "server.pem").write_bytes((root / "server.crt").read_bytes() +
                                      (root / "server.key").read_bytes())


def check(root, port, password, host="127.0.0.1"):
    import redis

    for name in (None, "untrusted"):
        context = ssl.create_default_context(cafile=root / "server-ca.crt")
        if name:
            context.load_cert_chain(root / (name + ".crt"), root / (name + ".key"))
        with socket.create_connection((host, port), timeout=3) as raw:
            try:
                with context.wrap_socket(raw, server_hostname=host) as conn:
                    conn.sendall(b"*1\r\n$4\r\nPING\r\n")
                    assert not conn.recv(64), "unauthorized TLS connection received a reply"
            except (ssl.SSLError, ConnectionResetError, BrokenPipeError):
                # The peer can close after rejecting the certificate
                # before the first application write reaches the socket.
                pass
    options = dict(host=host, port=port, ssl=True, ssl_check_hostname=True,
                   ssl_ca_certs=str(root / "server-ca.crt"), ssl_certfile=str(root / "client.crt"),
                   ssl_keyfile=str(root / "client.key"), socket_timeout=5)
    try:
        redis.Redis(**options).ping()
    except redis.AuthenticationError:
        pass
    else:
        raise AssertionError("AUTH was bypassed")
    client = redis.Redis(password=password, **options)
    key, data = bytes(range(256)), bytes(range(256)) * 32
    assert client.ping()
    with client.pipeline(transaction=False) as pipe:
        assert pipe.set(key, data).get(key).delete(key).get(key).execute() == [True, data, 1, None]
    if host == "127.0.0.1":
        # A non-divisible batch near 100B tests high-order ID bytes over TLS.
        script = Path(__file__).resolve().parents[1] / "tools/live_capacity.py"
        first, count = 100_000_000_000 - 53, 53
        for action in ("load", "verify"):
            opts = ["--first", str(first), "--count", str(count)] if action == "load" else []
            out = subprocess.check_output([sys.executable, "-B", script, action, root / "capacity.json",
                                          host, str(port), root, *opts], timeout=15,
                                          env=dict(os.environ, TOWER_PASSWORD=password))
            report = json.loads(out)
            assert (report["action"], report["first"], report["count"]) == (action, first, count)
        with client.pipeline(transaction=False) as pipe:
            for i in range(first, first + count):
                pipe.delete(i.to_bytes(8, "little"))
            assert pipe.execute() == [1] * count
        print("verified high ID range over mutual TLS")
    client.close()
    print("mutual TLS, AUTH and binary pipeline passed")


def polling_progress(binary, root, password):
    # A single worker has to send lane two's request while waiting for
    # lane one. A blocking SSL_read here would stall both lanes.
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_3
    ctx.load_cert_chain(root / "server.pem")
    ctx.load_verify_locations(root / "client-ca.crt")
    ctx.verify_mode = ssl.CERT_REQUIRED
    for finish in ("fragmented", "wrong", "truncated"):
        with socket.create_server(("127.0.0.1", 0)) as listener, ExitStack() as stack:
            listener.settimeout(8)
            cmd = [binary, "--probe", "ping", "--poll-workers", "1", "--tls", "127.0.0.1",
                   root / "server-ca.crt", root / "client.crt", root / "client.key",
                   str(listener.getsockname()[1]), "2", "2", "1"]
            proc = stack.enter_context(subprocess.Popen(cmd, stdout=subprocess.PIPE,
                                       stderr=subprocess.PIPE, env=dict(os.environ, TOWER_PASSWORD=password)))
            peers = []
            for _ in range(3):  # preload, lane one, lane two
                raw = stack.enter_context(listener.accept()[0])
                raw.settimeout(4)
                sock = stack.enter_context(ctx.wrap_socket(raw, server_side=True))
                stream = stack.enter_context(sock.makefile("rb"))
                assert reply(stream) == [b"AUTH", password.encode()]
                sock.sendall(b"+OK\r\n")
                peers.append((sock, stream))
            first, second = peers[1:]
            assert reply(first[1]) == [b"PING"]
            first[0].sendall(b"+PO")
            assert reply(second[1]) == [b"PING"]
            second[0].sendall(b"+PONG\r\n")
            if finish == "truncated":
                first[0].shutdown(socket.SHUT_RDWR)
            else:
                first[0].sendall(b"NG\r\n" if finish == "fragmented" else b"NX\r\n")
            out, err = proc.communicate(timeout=8)
            assert password.encode() not in out + err
            if finish == "fragmented":
                assert proc.returncode == 0 and b"PING samples=2 " in out, err
            else:
                assert proc.returncode == 1 and b"lane=1 seq=0 PING" in err and b"LOAD " not in out
    print("TLS polling made independent progress and rejected corrupt and truncated records")


def benchmark(binary, root, port, password, host):
    def run(name, ca, client, secret, success=False, poll=False):
        flags = ["--poll-workers", "1"] if poll else []
        result = subprocess.run([binary, *flags, "--tls", name, root / (ca + ".crt"),
                                 root / (client + ".crt"), root / (client + ".key"),
                                 str(port), "2", "100", "1", "16", "8192", "4", "90"],
                                env=dict(os.environ, TOWER_PASSWORD=secret),
                                capture_output=True, timeout=15, text=True)
        assert (result.returncode == 0) == success, result.stderr
        assert ("LOAD completed=100 " in result.stdout) == success
        assert password not in result.stdout + result.stderr
    run(host, "server-ca", "untrusted", password)
    run(host, "server-ca", "client", "wrong")
    run(host, "server-ca", "client", "")
    if host == "127.0.0.1":
        run("localhost", "server-ca", "client", password)  # Valid CA, wrong identity.
        run(host, "client-ca", "client", password)
    run(host, "server-ca", "client", password, True)
    run(host, "server-ca", "untrusted", password, poll=True)
    run(host, "server-ca", "client", "wrong", poll=True)
    if host == "127.0.0.1":
        run("localhost", "server-ca", "client", password, poll=True)
    run(host, "server-ca", "client", password, True, poll=True)
    churn = subprocess.check_output(
        [binary, "--churn-ms", "100", "--windows", "--poll-workers", "2", "--tls", host,
         root / "server-ca.crt", root / "client.crt", root / "client.key",
         str(port), "20", "400", "1", "40"],
        env=dict(os.environ, TOWER_PASSWORD=password), timeout=15, text=True)
    assert "LOAD completed=400 " in churn and "GET samples=340 " in churn and "SET samples=60 " in churn
    assert " ttl_writes=6 " in churn and " blocked_ns=" in churn and "LOOPBACK_START" not in churn
    assert password not in churn and "CLIENT " not in churn
    arrivals = subprocess.check_output(
        [binary, "--trace-arrivals", "--churn-ms", "100", "--windows-gaps", "--poll-workers", "2",
         "--tls", host, root / "server-ca.crt", root / "client.crt", root / "client.key",
         str(port), "20", "400", "1", "40"],
        env=dict(os.environ, TOWER_PASSWORD=password), timeout=15, text=True)
    assert not any(token in arrivals for token in ("LOOPBACK_START", "SCHEDULE_NS", password))
    samples = [line.split() for line in arrivals.splitlines() if line.startswith("CLIENT ")]
    assert len(samples) == 400
    for j, (_, lane, seq, kind, *stamps) in enumerate(samples):
        due, sent, finish, stop, gap = map(int, stamps)
        assert kind in ("GET", "SET") and (int(lane), int(seq), due) == (j%20+1, j//20, j*2500000)
        assert due <= sent <= stop-gap < stop <= finish
    if host == "127.0.0.1":
        log = root / "stream.log"
        env = dict(os.environ, TOWER_PASSWORD=password)
        with log.open("x") as f:
            subprocess.run([binary, "--churn-ms", "100", "--windows-stream", "--poll-workers", "2",
                            "--tls", host, root / "server-ca.crt", root / "client.crt", root / "client.key",
                            str(port), "20", "400", "1", "40"], stdout=f, check=True, env=env, timeout=15)
        witness = Path(__file__).resolve().parents[1] / "tools/powercheck.py"
        report = subprocess.check_output([sys.executable, "-B", witness, "verify-stream", log, host,
                                          str(port), root], env=env, timeout=15, text=True)
        assert json.loads(report)["checked"] == 40 and password not in report + log.read_text()
        # A persistent value with a spurious future deadline has the
        # expected bytes today and would disappear after verification.
        import redis
        sys.path.insert(0, str(witness.parents[1] / "ci"))
        from cycle_ledger import key as stream_key
        with redis.Redis(host=host, port=port, password=password, ssl=True, ssl_check_hostname=True,
                         ssl_ca_certs=str(root/"server-ca.crt"), ssl_certfile=str(root/"client.crt"),
                         ssl_keyfile=str(root/"client.key"), socket_timeout=5) as client:
            for i in range(40):
                k = stream_key(i)
                data = client.get(k)
                if data is not None:
                    assert client.set(k, data, px=60000)
                    break
            else:
                raise AssertionError("missing persistent stream key")
            bad = subprocess.run([sys.executable, "-B", witness, "verify-stream", log, host,
                                  str(port), root], env=env, timeout=15, text=True, capture_output=True)
            assert bad.returncode and "unexpected expiry" in bad.stderr
            assert client.set(k, data)
        print("verified streaming ledger and rejected unexpected expiry over mutual TLS")
    print("verified blocking and polling TLS clients, timed writes, identity and credential failures")


def main():
    shared = Path("/exchange")
    if sys.argv[1:2] == ["--client"]:
        for _ in range(600):
            if (shared / "ready").exists():
                break
            time.sleep(.1)
        backend, port, password = (shared / "ready").read_text().split()
        with socket.socket() as sock:
            sock.settimeout(3)
            assert sock.connect_ex(("tower-test", int(backend))) != 0, "plaintext exposed"
        check(shared, int(port), password, "tower-test")
        if len(sys.argv) > 2:
            benchmark(sys.argv[2], shared, int(port), password, "tower-test")
        return
    peer = sys.argv[2:] == ["--peer"]
    host = socket.gethostbyname("tower-test") if peer else "127.0.0.1"
    password = secrets.token_hex(24)
    group = "--reactor-group" in sys.argv
    if group and hasattr(os, "sched_getaffinity") and len(os.sched_getaffinity(0)) < 2:
        print("two allowed CPUs required for group comparison")
        return
    with tempfile.TemporaryDirectory() as d, serve(d + "/db", password=password,
                                                   shards=2 if group else 1,
                                                   reactor=group or "--reactor" in sys.argv) as (backend, _):
        root = Path(d)
        certificates(root)
        port = free_port()
        env = dict(os.environ, TOWER_TLS_LISTEN=f"{host}:{port}", TOWER_LOCAL_PORT=str(backend),
                   TOWER_CLIENT_CA=d + "/client-ca.crt", TOWER_SERVER_PEM=d + "/server.pem")
        profile = ["-f", config.with_name("haproxy-poll.cfg")] if "--poll-proxy" in sys.argv else []
        proxy = subprocess.Popen(["haproxy", "-db", *profile, "-f", config], env=env)
        try:
            for _ in range(100):
                assert proxy.poll() is None
                try:
                    socket.create_connection((host, port), timeout=1).close()
                    break
                except ConnectionRefusedError:
                    time.sleep(.025)
            if peer:
                for name in ("server-ca.crt", "client.crt", "client.key",
                             "untrusted.crt", "untrusted.key"):
                    shutil.copy(root / name, shared / name)
                (shared / "pending").write_text(f"{backend} {port} {password}")
                (shared / "pending").rename(shared / "ready")
                proxy.wait(90)
            else:
                check(root, port, password)
                witness = Path(__file__).resolve().parents[1] / "tools/powercheck.py"
                for action in ("write", "verify"):
                    subprocess.run([sys.executable, "-B", witness, action, root / "witness.db",
                                    host, str(port), root, "--keys", "8", "--writes", "16"],
                                   env=dict(os.environ, TOWER_PASSWORD=password), check=True, timeout=15)
                if len(sys.argv) > 2:
                    benchmark(sys.argv[2], root, port, password, host)
                    if not group:
                        polling_progress(sys.argv[2], root, password)
        finally:
            proxy.terminate()
            proxy.wait(10)


if __name__ == "__main__":
    main()
