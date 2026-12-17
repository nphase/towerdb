# SPDX-License-Identifier: BUSL-1.1
"""HAProxy and redis-py with ephemeral credentials. No host ports required."""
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

import redis
from network import free_port, serve

config = Path(__file__).resolve().parents[1] / "deploy/haproxy.cfg"


def certificates(root):
    def openssl(*args):
        subprocess.run(["openssl", *args], cwd=root, check=True, stdout=subprocess.DEVNULL)

    for name in ("server", "client", "untrusted"):
        ca = name + "-ca"
        openssl("req", "-x509", "-nodes", "-newkey", "ec", "-pkeyopt",
                "ec_paramgen_curve:prime256v1", "-days", "1", "-subj", "/CN=" + ca,
                "-keyout", ca + ".key", "-out", ca + ".crt",
                "-addext", "basicConstraints=critical,CA:TRUE")
        openssl("req", "-new", "-nodes", "-newkey", "ec", "-pkeyopt",
                "ec_paramgen_curve:prime256v1", "-subj", "/CN=" + name,
                "-keyout", name + ".key", "-out", name + ".csr")
        usages = "serverAuth\nsubjectAltName=IP:127.0.0.1,DNS:tower-test" if name == "server" else "clientAuth"
        (root / "extensions").write_text("extendedKeyUsage=" + usages + "\n")
        openssl("x509", "-req", "-days", "1", "-in", name + ".csr", "-CA", ca + ".crt",
                "-CAkey", ca + ".key", "-CAcreateserial", "-out", name + ".crt",
                "-extfile", "extensions")
    (root / "server.pem").write_bytes((root / "server.crt").read_bytes() +
                                      (root / "server.key").read_bytes())


def check(root, port, password, host="127.0.0.1"):
    for name in (None, "untrusted"):
        context = ssl.create_default_context(cafile=root / "server-ca.crt")
        if name:
            context.load_cert_chain(root / (name + ".crt"), root / (name + ".key"))
        with socket.create_connection((host, port), timeout=3) as raw:
            try:
                with context.wrap_socket(raw, server_hostname=host) as conn:
                    conn.sendall(b"*1\r\n$4\r\nPING\r\n")
                    assert not conn.recv(64), "unauthorized TLS connection received a reply"
            except (ssl.SSLError, ConnectionResetError):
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
    client.close()
    print("mutual TLS, AUTH and binary pipeline passed")


def benchmark(binary, root, port, password, host):
    def run(name, ca, client, secret, success=False):
        result = subprocess.run([binary, "--tls", name, root / (ca + ".crt"),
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
    print("verified latency client, wrong identity and credential failures passed")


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
        proxy = subprocess.Popen(["haproxy", "-db", "-f", config], env=env)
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
        finally:
            proxy.terminate()
            proxy.wait(10)


if __name__ == "__main__":
    main()
