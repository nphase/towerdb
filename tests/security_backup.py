#!/usr/bin/env python3
# SPDX-License-Identifier: BUSL-1.1
"""End-to-end M21 Security (Per-Namespace ACLs + Zero-Downtime TLS Hot-Reload)
and Online Backup/Restore (`towerctl backup` / `towerctl restore`) integration test.
"""
import os
import shutil
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def pick_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def encode_cmd(*parts):
    out = [f"*{len(parts)}\r\n".encode()]
    for p in parts:
        b = p.encode() if isinstance(p, str) else bytes(p)
        out.append(f"${len(b)}\r\n".encode() + b + b"\r\n")
    return b"".join(out)


class RespConn:
    def __init__(self, port, host="127.0.0.1", timeout=5.0, ssl_ctx=None):
        raw = socket.create_connection((host, port), timeout=timeout)
        raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        raw.settimeout(timeout)
        if ssl_ctx is not None:
            self.sock = ssl_ctx.wrap_socket(raw, server_hostname=host)
            self.sock.settimeout(timeout)
        else:
            self.sock = raw
        self.buf = bytearray()

    def _read_line(self):
        while True:
            idx = self.buf.find(b"\r\n")
            if idx != -1:
                line = bytes(self.buf[:idx])
                del self.buf[: idx + 2]
                return line
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("EOF")
            self.buf.extend(chunk)

    def _read_exact(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("EOF")
            self.buf.extend(chunk)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def _read_resp(self):
        line = self._read_line()
        tag = chr(line[0])
        body = line[1:].decode("utf-8", errors="replace")
        if tag in ("+", "-"):
            return tag, body
        if tag == ":":
            return ":", int(body)
        if tag == "$":
            n = int(body)
            if n < 0:
                return "$", None
            data = self._read_exact(n)
            self._read_exact(2)
            return "$", data.decode("utf-8", errors="replace")
        if tag == "*":
            n = int(body)
            if n < 0:
                return "*", None
            return "*", [self._read_resp() for _ in range(n)]
        raise RuntimeError(f"bad RESP tag: {line!r}")

    def cmd(self, *parts):
        self.sock.sendall(encode_cmd(*parts))
        return self._read_resp()

    def peer_cn(self):
        cert = self.sock.getpeercert()
        for rdn in cert.get("subject", ()):
            for k, v in rdn:
                if k == "commonName":
                    return v
        return None

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


def wait_ready(port, timeout=10.0, ssl_ctx=None):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            c = RespConn(port, timeout=1.0, ssl_ctx=ssl_ctx)
            try:
                tag, val = c.cmd("PING")
                if tag == "+" and val == "PONG":
                    return
                if tag == "-" and val.startswith("NOAUTH"):
                    return
            finally:
                c.close()
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"towerd on port {port} did not become ready")


def stop_proc(proc):
    if proc is None or proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def run_ctl(ctl_bin, *args, expect_ok=True, env=None):
    res = subprocess.run(
        [ctl_bin, *args],
        capture_output=True,
        text=True,
        timeout=20,
        env=env,
    )
    if expect_ok and res.returncode != 0:
        raise AssertionError(
            f"towerctl {args} failed (rc={res.returncode}):\n"
            f"stdout={res.stdout}\nstderr={res.stderr}"
        )
    return res


def test_acl_validation_and_enforcement(towerd_bin, root):
    # 1a. Reject malformed ACL configs with line-numbered errors.
    bad_cases = [
        ('[acl.nopass]\npermissions = ["read"]\n', "line 1:"),
        ('[acl.emptypass]\npassword = ""\n', "line 2:"),
        ('[acl.badperm]\npassword = "secret"\npermissions = ["delete_all"]\n', "line 3:"),
        ('[acl.emptyns]\npassword = "secret"\nnamespaces = []\n', "line 3:"),
    ]
    for idx, (toml_text, expected_err) in enumerate(bad_cases):
        bad_cfg = root / f"bad_acl_{idx}.toml"
        bad_cfg.write_text(toml_text)
        res = subprocess.run(
            [
                towerd_bin,
                "--file", str(root / f"bad_acl_{idx}.db"),
                "--port", str(pick_port()),
                "--pages", "2048",
                "--keys", "1024",
                "--reactor",
                "--ring",
                "--config", str(bad_cfg),
            ],
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert res.returncode != 0, f"expected bad ACL config {idx} to fail"
        assert expected_err in res.stderr, (idx, expected_err, res.stderr)

    # 1b. Live per-namespace ACL enforcement.
    cfg = root / "acl_namespaces.toml"
    cfg.write_text(
        '[namespace.profiles]\n'
        'durability = "durable"\n'
        '\n'
        '[namespace.frequency_caps]\n'
        'durability = "durable"\n'
        '\n'
        '[acl.reader]\n'
        'password = "reader-pass"\n'
        'namespaces = ["profiles"]\n'
        'permissions = ["read"]\n'
        '\n'
        '[acl.writer]\n'
        'password = "writer-pass"\n'
        'namespaces = ["frequency_caps"]\n'
        'permissions = ["read", "write"]\n'
        '\n'
        '[acl.admin]\n'
        'password = "admin-pass"\n'
        'namespaces = ["*"]\n'
        'permissions = ["*"]\n'
    )

    port = pick_port()
    proc = subprocess.Popen(
        [
            towerd_bin,
            "--file", str(root / "acl.db"),
            "--port", str(port),
            "--shards", "1",
            "--pages", "2048",
            "--keys", "1024",
            "--reactor",
            "--ring",
            "--config", str(cfg),
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    try:
        wait_ready(port)

        # Unauthenticated client: PING/HELLO work, data & admin commands return -NOAUTH.
        c = RespConn(port)
        try:
            assert c.cmd("PING") == ("+", "PONG")
            tag, _ = c.cmd("HELLO", "2")
            assert tag == "*"
            tag, msg = c.cmd("GET", "profiles:u1")
            assert tag == "-" and msg.startswith("NOAUTH"), (tag, msg)
            tag, msg = c.cmd("SET", "profiles:u1", "v1")
            assert tag == "-" and msg.startswith("NOAUTH"), (tag, msg)
            tag, msg = c.cmd("INFO")
            assert tag == "-" and msg.startswith("NOAUTH"), (tag, msg)
            # Wrong password rejected.
            tag, msg = c.cmd("AUTH", "reader", "wrong-pass")
            assert tag == "-" and msg.startswith("WRONGPASS"), (tag, msg)
            # Admin seeds keys across both namespaces.
            assert c.cmd("AUTH", "admin", "admin-pass") == ("+", "OK")
            assert c.cmd("SET", "profiles:u1", "alice") == ("+", "OK")
            assert c.cmd("SET", "frequency_caps:c1", "42") == ("+", "OK")
            assert c.cmd("GET", "profiles:u1") == ("$", "alice")
            assert c.cmd("GET", "frequency_caps:c1") == ("$", "42")
            tag, _ = c.cmd("INFO")
            assert tag == "$"
            assert c.cmd("DBSIZE") == (":", 2)
            # Non-TLS server reports tls not enabled on TOWER.TLS.RELOAD.
            tag, msg = c.cmd("TOWER.TLS.RELOAD")
            assert tag == "-" and "tls not enabled" in msg, (tag, msg)
        finally:
            c.close()

        # Reader: can GET profiles:*, denied SET profiles:*, denied GET frequency_caps:*, denied INFO.
        r = RespConn(port)
        try:
            assert r.cmd("AUTH", "reader", "reader-pass") == ("+", "OK")
            assert r.cmd("GET", "profiles:u1") == ("$", "alice")
            assert r.cmd("MGET", "profiles:u1") == ("*", [("$", "alice")])
            tag, msg = r.cmd("SET", "profiles:u1", "bob")
            assert tag == "-" and msg.startswith("NOPERM"), (tag, msg)
            tag, msg = r.cmd("GET", "frequency_caps:c1")
            assert tag == "-" and msg.startswith("NOPERM"), (tag, msg)
            tag, msg = r.cmd("MGET", "profiles:u1", "frequency_caps:c1")
            assert tag == "-" and msg.startswith("NOPERM"), (tag, msg)
            tag, msg = r.cmd("GET", "unprefixed_key")
            assert tag == "-" and msg.startswith("NOPERM"), (tag, msg)
            tag, msg = r.cmd("INFO")
            assert tag == "-" and msg.startswith("NOPERM"), (tag, msg)
            tag, msg = r.cmd("TOWER.BACKUP.EXPORT")
            assert tag == "-" and msg.startswith("NOPERM"), (tag, msg)
        finally:
            r.close()

        # Writer: can SET/GET frequency_caps:*, denied profiles:* and INFO.
        w = RespConn(port)
        try:
            assert w.cmd("AUTH", "writer", "writer-pass") == ("+", "OK")
            assert w.cmd("SET", "frequency_caps:c2", "99") == ("+", "OK")
            assert w.cmd("GET", "frequency_caps:c2") == ("$", "99")
            assert w.cmd("INCRBY", "frequency_caps:c1", "8") == (":", 50)
            tag, msg = w.cmd("GET", "profiles:u1")
            assert tag == "-" and msg.startswith("NOPERM"), (tag, msg)
            tag, msg = w.cmd("SET", "profiles:u2", "eve")
            assert tag == "-" and msg.startswith("NOPERM"), (tag, msg)
            tag, msg = w.cmd("INFO")
            assert tag == "-" and msg.startswith("NOPERM"), (tag, msg)
        finally:
            w.close()

        print("1. Per-namespace ACLs verified (NOAUTH, reader, writer, admin, strict validation)", flush=True)
    finally:
        stop_proc(proc)


def test_online_backup_and_restore(towerd_bin, towerctl_bin, root):
    port1 = pick_port()
    db1 = root / "backup_src.db"
    bak_file = root / "cluster.twrbak"
    corrupt_file = root / "cluster_corrupt.twrbak"

    # Use 2 shards with --reactor --ring to exercise multi-shard backup/restore too!
    proc1 = subprocess.Popen(
        [
            towerd_bin,
            "--file", str(db1),
            "--port", str(port1),
            "--shards", "2",
            "--pages", "4096",
            "--keys", "2048",
            "--reactor",
            "--ring",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    expected_persistent = {}
    expected_ttl = {}
    try:
        wait_ready(port1)
        c = RespConn(port1)
        try:
            for i in range(40):
                k = f"profiles:user:{i}"
                v = f"profile-payload-{i}-" + ("x" * (i % 64))
                assert c.cmd("SET", k, v) == ("+", "OK")
                expected_persistent[k] = v
            for i in range(20):
                k = f"frequency_caps:cap:{i}"
                v = f"count-{i}"
                assert c.cmd("SET", k, v, "PX", "60000") == ("+", "OK")
                expected_ttl[k] = v
            assert c.cmd("DBSIZE") == (":", 60)
        finally:
            c.close()

        # Run online towerctl backup while live.
        res = run_ctl(towerctl_bin, "backup", "127.0.0.1", str(port1), str(bak_file))
        assert "backup ok frames=" in res.stdout and f"file={bak_file}" in res.stdout, res.stdout
        raw = bak_file.read_bytes()
        assert raw.startswith(b"TWRBAK01"), raw[:16]
    finally:
        stop_proc(proc1)

    # Also verify TOWER.BACKUP.EXPORT works in --read-only mode!
    port_ro = pick_port()
    ro_bak_file = root / "cluster_ro.twrbak"
    proc_ro = subprocess.Popen(
        [
            towerd_bin,
            "--file", str(db1),
            "--port", str(port_ro),
            "--shards", "2",
            "--pages", "4096",
            "--keys", "2048",
            "--reactor",
            "--ring",
            "--read-only",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    try:
        wait_ready(port_ro)
        res_ro = run_ctl(towerctl_bin, "backup", "127.0.0.1", str(port_ro), str(ro_bak_file))
        assert "backup ok frames=" in res_ro.stdout, res_ro.stdout
        # Verify restore is rejected on --read-only server.
        bad_ro = run_ctl(
            towerctl_bin, "restore", "127.0.0.1", str(port_ro), str(bak_file), expect_ok=False
        )
        assert bad_ro.returncode != 0
    finally:
        stop_proc(proc_ro)

    # Start a brand-new empty towerd on a fresh DB file.
    port2 = pick_port()
    db2 = root / "backup_dst.db"
    proc2 = subprocess.Popen(
        [
            towerd_bin,
            "--file", str(db2),
            "--port", str(port2),
            "--shards", "2",
            "--pages", "4096",
            "--keys", "2048",
            "--reactor",
            "--ring",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    try:
        wait_ready(port2)

        # Flip 1 byte in the payload of the backup file and confirm rejection with non-zero exit.
        corrupt = bytearray(bak_file.read_bytes())
        corrupt[-15] ^= 0x01
        corrupt_file.write_bytes(bytes(corrupt))
        bad = run_ctl(
            towerctl_bin, "restore", "127.0.0.1", str(port2), str(corrupt_file), expect_ok=False
        )
        assert bad.returncode != 0, "expected corrupted backup to be rejected"

        c = RespConn(port2)
        try:
            assert c.cmd("DBSIZE") == (":", 0), "corrupt restore must not write any keys"
        finally:
            c.close()

        # Restore intact backup.
        res = run_ctl(towerctl_bin, "restore", "127.0.0.1", str(port2), str(bak_file))
        assert "restore ok frames=" in res.stdout and "records=60" in res.stdout, res.stdout

        # Verify 100% of keys, values, and TTLs match.
        c = RespConn(port2)
        try:
            assert c.cmd("DBSIZE") == (":", 60)
            for k, v in expected_persistent.items():
                assert c.cmd("GET", k) == ("$", v), k
                assert c.cmd("PTTL", k) == (":", -1), k
            for k, v in expected_ttl.items():
                assert c.cmd("GET", k) == ("$", v), k
                tag, pttl = c.cmd("PTTL", k)
                assert tag == ":" and 1000 < pttl <= 60000, (k, pttl)
        finally:
            c.close()

        print("2. Online towerctl backup/restore verified (keys, values, TTLs, read-only export, 1-byte corruption rejection)", flush=True)
    finally:
        stop_proc(proc2)


def gen_pki_and_certs(root):
    """Generate CA, client cert, and three server certs (v1, v2, v3) with distinct CNs."""
    server_ext = root / "server.ext"
    server_ext.write_text(
        "basicConstraints=critical,CA:FALSE\n"
        "authorityKeyIdentifier=keyid:always\n"
        "subjectKeyIdentifier=hash\n"
        "keyUsage=critical,digitalSignature\n"
        "extendedKeyUsage=serverAuth\n"
        "subjectAltName=IP:127.0.0.1\n"
    )
    client_ext = root / "client.ext"
    client_ext.write_text(
        "basicConstraints=critical,CA:FALSE\n"
        "authorityKeyIdentifier=keyid:always\n"
        "subjectKeyIdentifier=hash\n"
        "keyUsage=critical,digitalSignature\n"
        "extendedKeyUsage=clientAuth\n"
    )

    # Root CA (used for both server and client verification in test).
    subprocess.run(
        [
            "openssl", "req", "-x509", "-newkey", "ec",
            "-pkeyopt", "ec_paramgen_curve:prime256v1",
            "-nodes", "-days", "2",
            "-subj", "/CN=tower-test-ca",
            "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,keyCertSign,cRLSign",
            "-addext", "subjectKeyIdentifier=hash",
            "-keyout", str(root / "ca.key"),
            "-out", str(root / "ca.crt"),
        ],
        check=True,
        capture_output=True,
    )

    # Client cert signed by CA.
    subprocess.run(
        [
            "openssl", "req", "-newkey", "ec",
            "-pkeyopt", "ec_paramgen_curve:prime256v1",
            "-nodes", "-subj", "/CN=tower-client",
            "-keyout", str(root / "client.key"),
            "-out", str(root / "client.csr"),
        ],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        [
            "openssl", "x509", "-req", "-days", "2",
            "-in", str(root / "client.csr"),
            "-CA", str(root / "ca.crt"),
            "-CAkey", str(root / "ca.key"),
            "-CAcreateserial",
            "-extfile", str(client_ext),
            "-out", str(root / "client.crt"),
        ],
        check=True,
        capture_output=True,
    )

    # Server certs v1, v2, v3 with distinct CNs.
    pems = {}
    for ver in ("v1", "v2", "v3"):
        key_p = root / f"server-{ver}.key"
        csr_p = root / f"server-{ver}.csr"
        crt_p = root / f"server-{ver}.crt"
        pem_p = root / f"server-{ver}.pem"
        subprocess.run(
            [
                "openssl", "req", "-newkey", "ec",
                "-pkeyopt", "ec_paramgen_curve:prime256v1",
                "-nodes", "-subj", f"/CN=tower-{ver}",
                "-keyout", str(key_p),
                "-out", str(csr_p),
            ],
            check=True,
            capture_output=True,
        )
        subprocess.run(
            [
                "openssl", "x509", "-req", "-days", "2",
                "-in", str(csr_p),
                "-CA", str(root / "ca.crt"),
                "-CAkey", str(root / "ca.key"),
                "-CAcreateserial",
                "-extfile", str(server_ext),
                "-out", str(crt_p),
            ],
            check=True,
            capture_output=True,
        )
        pem_p.write_bytes(crt_p.read_bytes() + key_p.read_bytes())
        pems[ver] = pem_p
    return pems


def atomic_replace(src_path, dst_path):
    tmp = dst_path.with_suffix(".tmp")
    shutil.copyfile(src_path, tmp)
    os.replace(tmp, dst_path)


def test_tls_hot_reload(towerd_bin, root):
    if shutil.which("openssl") is None:
        print("3. Skipping TLS hot-reload test (openssl CLI not found)", flush=True)
        return

    pki = root / "pki"
    pki.mkdir()
    pems = gen_pki_and_certs(pki)
    live_pem = pki / "server-live.pem"
    atomic_replace(pems["v1"], live_pem)

    password = "tls-reload-secret-pass"
    env = dict(
        os.environ,
        TOWER_PASSWORD=password,
        TOWER_SERVER_PEM=str(live_pem),
        TOWER_CLIENT_CA=str(pki / "ca.crt"),
    )

    port = pick_port()
    proc = subprocess.Popen(
        [
            towerd_bin,
            "--file", str(root / "tls.db"),
            "--mtls-bind", "127.0.0.1",
            "--port", str(port),
            "--shards", "1",
            "--pages", "2048",
            "--keys", "1024",
            "--reactor",
            "--ring",
        ],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        # Check if towerd was compiled without TOWER_SERVER_TLS.
        time.sleep(0.15)
        if proc.poll() is not None:
            err = proc.stderr.read().decode("utf-8", errors="replace")
            if "OpenSSL" in err or "TLS" in err or "mtls" in err.lower():
                print(f"3. Skipping TLS hot-reload test (towerd built without TOWER_SERVER_TLS: {err.strip()})", flush=True)
                return
            raise AssertionError(f"towerd --mtls-bind exited early: {err}")

        ssl_ctx = ssl.create_default_context(cafile=str(pki / "ca.crt"))
        ssl_ctx.minimum_version = ssl.TLSVersion.TLSv1_3
        ssl_ctx.load_cert_chain(str(pki / "client.crt"), str(pki / "client.key"))

        wait_ready(port, ssl_ctx=ssl_ctx)

        # Open conn1 with cert v1.
        conn1 = RespConn(port, ssl_ctx=ssl_ctx)
        conn2 = None
        conn3 = None
        try:
            assert conn1.peer_cn() == "tower-v1", conn1.peer_cn()
            assert conn1.cmd("AUTH", password) == ("+", "OK")
            assert conn1.cmd("SET", "tls:k1", "before-reload") == ("+", "OK")

            # Corrupt live_pem and verify TOWER.TLS.RELOAD fails cleanly without breaking live ctx.
            bad_tmp = pki / "bad.pem"
            bad_tmp.write_text("NOT A VALID PEM\n")
            atomic_replace(bad_tmp, live_pem)
            tag, msg = conn1.cmd("TOWER.TLS.RELOAD")
            assert tag == "-" and "tls reload failed" in msg, (tag, msg)
            assert conn1.cmd("GET", "tls:k1") == ("$", "before-reload")
            probe = RespConn(port, ssl_ctx=ssl_ctx)
            try:
                assert probe.peer_cn() == "tower-v1", probe.peer_cn()
            finally:
                probe.close()

            # Swap to v2 and reload via TOWER.TLS.RELOAD.
            atomic_replace(pems["v2"], live_pem)
            assert conn1.cmd("TOWER.TLS.RELOAD") == ("+", "OK")

            # Existing conn1 stays alive without dropping!
            assert conn1.cmd("GET", "tls:k1") == ("$", "before-reload")
            assert conn1.cmd("SET", "tls:k2", "after-v2") == ("+", "OK")

            # New conn2 observes cert v2.
            conn2 = RespConn(port, ssl_ctx=ssl_ctx)
            assert conn2.peer_cn() == "tower-v2", conn2.peer_cn()
            assert conn2.cmd("AUTH", password) == ("+", "OK")
            assert conn2.cmd("GET", "tls:k2") == ("$", "after-v2")

            # Swap to v3 and reload via SIGHUP!
            atomic_replace(pems["v3"], live_pem)
            proc.send_signal(signal.SIGHUP)

            deadline = time.monotonic() + 5.0
            seen_v3 = False
            while time.monotonic() < deadline:
                c = RespConn(port, ssl_ctx=ssl_ctx)
                cn = c.peer_cn()
                if cn == "tower-v3":
                    conn3 = c
                    seen_v3 = True
                    break
                c.close()
                time.sleep(0.05)
            assert seen_v3, "SIGHUP did not reload TLS certificate to tower-v3"

            # Both older connections stay alive across SIGHUP reload!
            assert conn1.cmd("PING") == ("+", "PONG")
            assert conn2.cmd("PING") == ("+", "PONG")
            assert conn3.cmd("AUTH", password) == ("+", "OK")
            assert conn3.cmd("GET", "tls:k2") == ("$", "after-v2")
            print("3. Zero-downtime TLS cert hot-reload verified (TOWER.TLS.RELOAD, bad-cert rollback, SIGHUP)", flush=True)
        finally:
            conn1.close()
            if conn2:
                conn2.close()
            if conn3:
                conn3.close()
    finally:
        stop_proc(proc)


def main():
    if len(sys.argv) != 3:
        sys.stderr.write(f"usage: {sys.argv[0]} <towerd> <towerctl>\n")
        sys.exit(2)
    towerd_bin, towerctl_bin = sys.argv[1], sys.argv[2]
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        test_acl_validation_and_enforcement(towerd_bin, root)
        test_online_backup_and_restore(towerd_bin, towerctl_bin, root)
        test_tls_hot_reload(towerd_bin, root)
    print("PASS: security_backup integration test succeeded", flush=True)


if __name__ == "__main__":
    main()
