#!/usr/bin/env python3
# SPDX-License-Identifier: BUSL-1.1
"""Validate TowerDB M21 deployment, packaging, and monitoring artifacts.

Uses Python 3 stdlib only (and optionally PyYAML if installed for full YAML AST
verification). Never fails if PyYAML is absent.
"""
import ast
import configparser
import json
import re
import sys
from pathlib import Path
from typing import Any, Dict, List, Set

try:
    import yaml  # type: ignore
except ImportError:
    yaml = None


REPO_ROOT = Path(__file__).resolve().parent.parent


def load_exporter_metrics(path: Path) -> Set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    for node in tree.body:
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            if node.target.id == "METRIC_SPECS" and node.value is not None:
                specs = ast.literal_eval(node.value)
                return {entry[0] for entry in specs}
        elif isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "METRIC_SPECS":
                    specs = ast.literal_eval(node.value)
                    return {entry[0] for entry in specs}
    raise AssertionError(f"METRIC_SPECS not found in {path}")


def check_yaml_syntax_stdlib(text: str, label: str) -> List[str]:
    """Basic structural YAML sanity checks using stdlib only."""
    for lineno, line in enumerate(text.splitlines(), 1):
        if "\t" in line:
            raise AssertionError(f"{label}:{lineno}: tab character forbidden in YAML")
    docs: List[str] = []
    cur: List[str] = []
    for line in text.splitlines():
        if line.strip() == "---":
            if any(l.strip() and not l.strip().startswith("#") for l in cur):
                docs.append("\n".join(cur))
            cur = []
        else:
            cur.append(line)
    if any(l.strip() and not l.strip().startswith("#") for l in cur):
        docs.append("\n".join(cur))
    if not docs:
        raise AssertionError(f"{label}: no YAML documents found")
    return docs


def validate_grafana_dashboard(exported_metrics: Set[str]) -> None:
    dash_path = REPO_ROOT / "deploy" / "grafana-dashboard.json"
    assert dash_path.is_file(), f"missing {dash_path}"
    data = json.loads(dash_path.read_text(encoding="utf-8"))
    assert isinstance(data, dict), "dashboard root must be a JSON object"
    panels = data.get("panels")
    assert isinstance(panels, list) and len(panels) >= 8, "dashboard must define panels"

    metric_re = re.compile(r"\btowerdb_[a-z0-9_]+\b")
    referenced: Set[str] = set()
    for panel in panels:
        assert "title" in panel and "targets" in panel, f"panel missing title/targets: {panel}"
        for target in panel["targets"]:
            expr = target.get("expr", "")
            assert expr, f"empty expr in panel {panel['title']}"
            referenced.update(metric_re.findall(expr))

    unknown = referenced - exported_metrics
    assert not unknown, f"dashboard references unknown metrics not in metrics_exporter.py: {sorted(unknown)}"
    missing = exported_metrics - referenced
    assert not missing, f"dashboard is missing exported metrics: {sorted(missing)}"
    print(f"[ok] deploy/grafana-dashboard.json ({len(panels)} panels, {len(referenced)}/{len(exported_metrics)} metrics)")


def validate_dockerfile() -> None:
    df_path = REPO_ROOT / "Dockerfile"
    di_path = REPO_ROOT / ".dockerignore"
    assert df_path.is_file(), "missing Dockerfile"
    assert di_path.is_file(), "missing .dockerignore"

    df = df_path.read_text(encoding="utf-8")
    assert re.search(r"(?m)^FROM\s+ubuntu:24\.04\s+AS\s+builder\b", df), "missing ubuntu:24.04 builder stage"
    assert re.search(r"(?m)^FROM\s+ubuntu:24\.04\s+AS\s+runtime\b", df), "missing ubuntu:24.04 runtime stage"

    for pkg in ("build-essential", "cmake", "pkg-config", "libssl-dev", "libuv1-dev", "liburing-dev"):
        assert pkg in df, f"Dockerfile builder missing {pkg}"
    assert "libraft-dev" not in df, "Dockerfile builder must build hardened cowsql/raft via install_raft.sh, not Ubuntu libraft-dev"
    assert "install_raft.sh" in df, "Dockerfile builder must invoke tools/install_raft.sh"
    for flag in (
        "-DCMAKE_BUILD_TYPE=Release",
        "-DTOWER_RAFT=ON",
    ):
        assert flag in df, f"Dockerfile missing cmake flag {flag}"
    for target in ("towerd", "towerctl"):
        assert target in df, f"Dockerfile missing target {target}"
    for binary in (
        "/usr/local/bin/towerd",
        "/usr/local/bin/towerctl",
        "/usr/local/bin/tower",
        "/usr/local/bin/metrics_exporter.py",
    ):
        assert binary in df, f"Dockerfile missing runtime binary {binary}"
    for runtime_pkg in ("libssl3", "libuv1", "python3", "ca-certificates"):
        assert runtime_pkg in df, f"Dockerfile runtime missing {runtime_pkg}"
    assert "libraft.so" in df and "ldconfig" in df, (
        "Dockerfile runtime must copy hardened libraft.so from builder and run ldconfig"
    )
    assert re.search(r"(?m)^USER\s+towerdb\b", df), "Dockerfile must switch to non-root USER towerdb"

    expose_lines = re.findall(r"(?m)^EXPOSE\s+(.+)$", df)
    exposed_ports: Set[str] = set()
    for line in expose_lines:
        exposed_ports.update(line.split())
    for port in ("6380", "16380", "17001", "9121", "8080"):
        assert port in exposed_ports, f"Dockerfile missing EXPOSE {port}"

    assert re.search(r"(?m)^HEALTHCHECK\b", df), "Dockerfile missing HEALTHCHECK"
    assert "PING" in df and "python3" in df, "Dockerfile HEALTHCHECK should check PING via python3"

    di = di_path.read_text(encoding="utf-8")
    assert ".git" in di and "build" in di, ".dockerignore should ignore .git and build artifacts"
    print("[ok] Dockerfile & .dockerignore")


def validate_systemd_service() -> None:
    svc_path = REPO_ROOT / "deploy" / "towerd.service"
    assert svc_path.is_file(), "missing deploy/towerd.service"
    cp = configparser.ConfigParser(interpolation=None)
    cp.optionxform = str  # preserve case
    cp.read(svc_path, encoding="utf-8")

    for section in ("Unit", "Service", "Install"):
        assert cp.has_section(section), f"towerd.service missing [{section}]"

    svc = cp["Service"]
    expected = {
        "User": "towerdb",
        "LimitNOFILE": "1048576",
        "Restart": "on-failure",
        "TimeoutStopSec": "15",
        "KillSignal": "SIGTERM",
        "ExecReload": "/bin/kill -HUP $MAINPID",
        "EnvironmentFile": "-/etc/towerdb/towerd.env",
    }
    for key, val in expected.items():
        actual = svc.get(key)
        assert actual == val, f"towerd.service {key}={actual!r}, expected {val!r}"
    assert "ExecStart" in svc and "/usr/local/bin/towerd" in svc["ExecStart"]
    print("[ok] deploy/towerd.service")


def validate_prometheus_yml() -> None:
    prom_path = REPO_ROOT / "deploy" / "prometheus.yml"
    assert prom_path.is_file(), "missing deploy/prometheus.yml"
    text = prom_path.read_text(encoding="utf-8")
    check_yaml_syntax_stdlib(text, "deploy/prometheus.yml")

    if yaml is not None:
        doc = yaml.safe_load(text)
        assert isinstance(doc, dict), "prometheus.yml must be a mapping"
        assert "scrape_configs" in doc and isinstance(doc["scrape_configs"], list)
        targets: List[str] = []
        for job in doc["scrape_configs"]:
            for sc in job.get("static_configs", []):
                targets.extend(sc.get("targets", []))
        assert "towerdb-exporter:9121" in targets, f"prometheus.yml missing towerdb-exporter:9121 in {targets}"
    else:
        assert "scrape_configs:" in text, "prometheus.yml missing scrape_configs"
        assert "towerdb-exporter:9121" in text, "prometheus.yml missing towerdb-exporter:9121"
    print("[ok] deploy/prometheus.yml")


def validate_docker_compose() -> None:
    dc_path = REPO_ROOT / "deploy" / "docker-compose.cluster.yml"
    assert dc_path.is_file(), "missing deploy/docker-compose.cluster.yml"
    text = dc_path.read_text(encoding="utf-8")
    check_yaml_syntax_stdlib(text, "deploy/docker-compose.cluster.yml")

    required_services = (
        "towerdb-1",
        "towerdb-2",
        "towerdb-3",
        "towerdb-4",
        "towerdb-exporter",
        "towerdb-studio",
        "prometheus",
        "grafana",
    )

    if yaml is not None:
        doc = yaml.safe_load(text)
        assert isinstance(doc, dict) and isinstance(doc.get("services"), dict)
        services: Dict[str, Any] = doc["services"]
        for name in required_services:
            assert name in services, f"docker-compose missing service {name}"

        for idx in (1, 2, 3):
            cmd = " ".join(str(x) for x in services[f"towerdb-{idx}"].get("command", []))
            assert "--cluster-mode" in cmd, f"towerdb-{idx} missing --cluster-mode"
            assert f"--g0-voter-id {idx}" in cmd, f"towerdb-{idx} missing --g0-voter-id {idx}"
            assert "--g0-raft-peers" in cmd, f"towerdb-{idx} missing --g0-raft-peers"

        cmd4 = " ".join(str(x) for x in services["towerdb-4"].get("command", []))
        assert "--cluster-mode" in cmd4, "towerdb-4 missing --cluster-mode"
        assert "--repl-node-id 4" in cmd4, "towerdb-4 missing --repl-node-id 4"
        assert "--g0-voter-id" not in cmd4, "towerdb-4 should be data-only (no --g0-voter-id)"

        exp_ep = " ".join(str(x) for x in services["towerdb-exporter"].get("entrypoint", []))
        exp_cmd = " ".join(str(x) for x in services["towerdb-exporter"].get("command", []))
        assert "metrics_exporter.py" in exp_ep or "metrics_exporter.py" in exp_cmd
        assert "--targets" in exp_cmd and "towerdb-4:6380" in exp_cmd

        prom_vols = " ".join(str(x) for x in services["prometheus"].get("volumes", []))
        assert "prometheus.yml" in prom_vols
        graf_vols = " ".join(str(x) for x in services["grafana"].get("volumes", []))
        assert "grafana-dashboard.json" in graf_vols
        graf_ep = " ".join(str(x) for x in services["grafana"].get("entrypoint", []))
        assert "uid: Prometheus" in graf_ep, "grafana provisioned datasource missing uid: Prometheus"
    else:
        assert "services:" in text
        for name in required_services:
            assert re.search(rf"(?m)^  {re.escape(name)}:\s*$", text), f"missing service {name}"
        for token in (
            "--cluster-mode",
            "--g0-raft-peers",
            "--repl-node-id",
            "metrics_exporter.py",
            "prometheus.yml",
            "grafana-dashboard.json",
            "uid: Prometheus",
        ):
            assert token in text, f"docker-compose missing {token}"
    print("[ok] deploy/docker-compose.cluster.yml")


def validate_k8s_statefulset() -> None:
    k8s_path = REPO_ROOT / "deploy" / "k8s-statefulset.yaml"
    assert k8s_path.is_file(), "missing deploy/k8s-statefulset.yaml"
    text = k8s_path.read_text(encoding="utf-8")
    raw_docs = check_yaml_syntax_stdlib(text, "deploy/k8s-statefulset.yaml")
    assert len(raw_docs) >= 4, f"expected >= 4 Kubernetes manifests, got {len(raw_docs)}"

    if yaml is not None:
        docs = [d for d in yaml.safe_load_all(text) if d is not None]
        by_kind = {d.get("kind"): d for d in docs}
        for kind in ("Namespace", "ConfigMap", "Service", "StatefulSet"):
            assert kind in by_kind, f"k8s-statefulset.yaml missing kind {kind}"

        cm = by_kind["ConfigMap"]
        assert "namespaces.toml" in cm.get("data", {}), "ConfigMap missing namespaces.toml"

        svc = by_kind["Service"]
        assert svc.get("spec", {}).get("clusterIP") == "None", "Service must be headless (clusterIP: None)"

        sts = by_kind["StatefulSet"]
        spec = sts.get("spec", {})
        assert spec.get("replicas") == 3, f"StatefulSet replicas must be 3, got {spec.get('replicas')}"
        assert spec.get("volumeClaimTemplates"), "StatefulSet missing volumeClaimTemplates"
        pod_spec = spec["template"]["spec"]
        assert pod_spec.get("terminationGracePeriodSeconds") == 30, (
            "StatefulSet terminationGracePeriodSeconds must be 30"
        )
        containers = {c["name"]: c for c in pod_spec.get("containers", [])}
        assert "towerd" in containers, "StatefulSet missing towerd container"
        assert "readinessProbe" in containers["towerd"], "towerd container missing readinessProbe"
        assert "livenessProbe" in containers["towerd"], "towerd container missing livenessProbe"

        sidecar_found = False
        for c in pod_spec.get("containers", []):
            cmd = " ".join(str(x) for x in c.get("command", [])) + " " + " ".join(
                str(x) for x in c.get("args", [])
            )
            ports = [p.get("containerPort") for p in c.get("ports", [])]
            if "metrics_exporter.py" in cmd and 9121 in ports:
                sidecar_found = True
        assert sidecar_found, "StatefulSet missing metrics_exporter.py sidecar on port 9121"
    else:
        for token in (
            "kind: Namespace",
            "kind: ConfigMap",
            "namespaces.toml:",
            "kind: Service",
            "clusterIP: None",
            "kind: StatefulSet",
            "replicas: 3",
            "terminationGracePeriodSeconds: 30",
            "volumeClaimTemplates:",
            "readinessProbe:",
            "livenessProbe:",
            "metrics_exporter.py",
            "9121",
        ):
            assert token in text, f"k8s-statefulset.yaml missing {token}"
    print("[ok] deploy/k8s-statefulset.yaml")


def validate_install_raft_script() -> None:
    script_path = REPO_ROOT / "tools" / "install_raft.sh"
    assert script_path.is_file(), "missing tools/install_raft.sh"
    assert script_path.stat().st_mode & 0o111, "tools/install_raft.sh must be executable"
    text = script_path.read_text(encoding="utf-8")
    assert text.startswith("#!/usr/bin/env bash"), "tools/install_raft.sh must use #!/usr/bin/env bash"
    for token in ("cowsql/raft", "v0.22.1", "pkg-config", "ldconfig", "--enable-uv"):
        assert token in text, f"tools/install_raft.sh missing {token}"
    print("[ok] tools/install_raft.sh")


def validate_readme() -> None:
    readme_path = REPO_ROOT / "deploy" / "README.md"
    assert readme_path.is_file(), "missing deploy/README.md"
    text = readme_path.read_text(encoding="utf-8")
    for topic in ("Docker Compose", "systemd", "Kubernetes"):
        assert topic in text, f"deploy/README.md missing {topic} section"
    print("[ok] deploy/README.md")


def main() -> int:
    exporter_path = REPO_ROOT / "tools" / "metrics_exporter.py"
    exported_metrics = load_exporter_metrics(exporter_path)
    assert len(exported_metrics) == 14, f"expected 14 metrics in exporter, got {len(exported_metrics)}"

    validate_grafana_dashboard(exported_metrics)
    validate_dockerfile()
    validate_install_raft_script()
    validate_systemd_service()
    validate_prometheus_yml()
    validate_docker_compose()
    validate_k8s_statefulset()
    validate_readme()

    mode = "PyYAML" if yaml is not None else "stdlib"
    print(f"ALL DEPLOY VALIDATION CHECKS PASSED (yaml={mode})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
