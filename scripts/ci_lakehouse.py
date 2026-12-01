#!/usr/bin/env python3
"""Run the three Lakehouse metadata contracts against isolated Docker services."""

from __future__ import annotations

import json
import os
import secrets
import subprocess
import sys
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
VERSIONS = json.loads((ROOT / "it-versions.json").read_text())


def docker(env: dict[str, str], *args: str) -> str:
    return subprocess.run(
        ["docker", *args], env=env, check=True, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, text=True, timeout=120,
    ).stdout.strip()


def post(base: str, path: str, payload: dict, password: str) -> None:
    request = urllib.request.Request(
        base + path, data=json.dumps(payload).encode(), method="POST",
        headers={"Content-Type": "application/json", "Accept": "application/vnd.gravitino.v1+json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            result = json.load(response)
    except urllib.error.HTTPError as error:
        detail = error.read().decode(errors="replace").replace(password, "[redacted]")
        raise RuntimeError(f"{path}: HTTP {error.code}: {detail[:1000]}") from error
    if result.get("code", 0):
        raise RuntimeError(f"{path}: server returned code {result['code']}")
    print(f"Prepared {path}", flush=True)


def cleanup(env: dict[str, str], containers: tuple[str, ...], network: str,
            password: str, has_primary_error: bool) -> None:
    errors = []
    commands = [["docker", "rm", "-f", "-v", name] for name in containers]
    commands.append(["docker", "network", "rm", network])
    for command in commands:
        try:
            result = subprocess.run(command, env=env, stdout=subprocess.DEVNULL,
                                    stderr=subprocess.PIPE, text=True, check=False)
            if result.returncode:
                errors.append(f"{' '.join(command)}: {result.stderr.strip()}")
        except OSError as error:
            errors.append(f"{' '.join(command)}: {error}")
    if errors:
        detail = "\n".join(errors).replace(password, "[redacted]")
        print(f"Lakehouse cleanup failed:\n{detail}", file=sys.stderr, flush=True)
        if not has_primary_error:
            raise RuntimeError("Lakehouse cleanup failed")


def run_go_tests(env: dict[str, str], log_dir: Path, password: str) -> None:
    result = subprocess.run(["go", "test", "-mod=readonly", "-tags=integration", "-count=1", "-json",
                             "-run", "^TestIT_LakehouseMetadata$", "."], cwd=ROOT / "go", env=env,
                            check=False, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    (log_dir / "go.json").write_text(result.stdout.replace(password, "[redacted]"))
    (log_dir / "go-stderr.log").write_text(result.stderr.replace(password, "[redacted]"))
    if result.stderr:
        print(result.stderr.replace(password, "[redacted]"), file=sys.stderr, flush=True)
    if result.returncode:
        print(result.stdout.replace(password, "[redacted]"), file=sys.stderr, flush=True)
        raise RuntimeError("Go Lakehouse tests failed")
    events = [json.loads(line) for line in result.stdout.splitlines()]
    passed = {event.get("Test") for event in events if event.get("Action") == "pass"}
    if not {"TestIT_LakehouseMetadata/generic-lance", "TestIT_LakehouseMetadata/iceberg"}.issubset(passed):
        raise RuntimeError("Go Lakehouse tests did not both run")


def run() -> None:
    suffix = secrets.token_hex(6)
    network = f"uq-lakehouse-{suffix}"
    postgres = f"uq-lakehouse-pg-{suffix}"
    gravitino = f"uq-lakehouse-gv-{suffix}"
    password = secrets.token_urlsafe(24)
    env = os.environ.copy()
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        env.pop(name, None)
    env["POSTGRES_PASSWORD"] = password
    image = env.get("UQ_LAKEHOUSE_GRAVITINO_IMAGE", VERSIONS["gravitino"]["image"])
    gravitino_home = env.get("UQ_LAKEHOUSE_GRAVITINO_HOME", "/opt/gravitino")
    jar = Path(env.get(
        "UQ_LAKEHOUSE_POSTGRES_JDBC",
        str(Path.home() / ".m2/repository/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar"),
    )).resolve()
    if not jar.is_file():
        raise RuntimeError(f"PostgreSQL JDBC driver not found: {jar}")

    try:
        docker(env, "network", "create", network)
        docker(env, "run", "--pull=never", "-d", "--name", postgres, "--network", network,
               "-e", "POSTGRES_PASSWORD", "-e", "POSTGRES_USER=uqtest", "-e", "POSTGRES_DB=iceberg",
               VERSIONS["postgresql"]["image"])
        docker(env, "run", "--pull=never", "-d", "--name", gravitino, "--network", network,
               "-p", "127.0.0.1::8090", "-v", f"{jar}:{gravitino_home}/catalogs/lakehouse-iceberg/libs/postgresql-test.jar:ro",
               image)
        port = docker(env, "port", gravitino, "8090/tcp").rsplit(":", 1)[-1]
        base = f"http://127.0.0.1:{port}"
        deadline = time.monotonic() + 120
        while True:
            try:
                with urllib.request.urlopen(base + "/api/metalakes", timeout=3) as response:
                    if response.status == 200:
                        break
            except (OSError, urllib.error.URLError):
                pass
            if time.monotonic() >= deadline:
                raise RuntimeError("Gravitino readiness timed out")
            time.sleep(1)
        deadline = time.monotonic() + 60
        while subprocess.run(
            ["docker", "exec", postgres, "pg_isready", "-U", "uqtest", "-d", "iceberg"],
            env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False,
        ).returncode:
            if time.monotonic() >= deadline:
                raise RuntimeError("PostgreSQL readiness timed out")
            time.sleep(1)

        post(base, "/api/metalakes", {"name": "test_lake", "comment": "Isolated integration test"}, password)
        root = "/api/metalakes/test_lake/catalogs"
        post(base, root, {"name": "generic_test", "type": "RELATIONAL", "provider": "lakehouse-generic",
                          "comment": "Integration test", "properties": {"location": "/tmp/uq_lance"}}, password)
        post(base, root, {"name": "iceberg_test", "type": "RELATIONAL", "provider": "lakehouse-iceberg",
                          "comment": "Integration test", "properties": {
                              "catalog-backend": "jdbc", "uri": f"jdbc:postgresql://{postgres}:5432/iceberg",
                              "warehouse": "file:/tmp/uq_iceberg", "jdbc-user": "uqtest", "jdbc-password": password,
                              "jdbc-driver": "org.postgresql.Driver", "jdbc-initialize": "true",
                          }}, password)
        for catalog in ("generic_test", "iceberg_test"):
            schemas = f"{root}/{catalog}/schemas"
            post(base, schemas, {"name": "test_schema", "comment": "Integration test", "properties": {}}, password)
            post(base, f"{schemas}/test_schema/tables", {
                "name": "test_table", "comment": "Integration test",
                "columns": [{"name": "id", "type": "integer", "comment": "Test identifier", "nullable": True}],
                "properties": {"format": "lance"} if catalog == "generic_test" else {},
            }, password)

        env.update({
            "GRAVITINO_URI": base, "GRAVITINO_METALAKE": "test_lake",
            "GRAVITINO_USERNAME": "", "GRAVITINO_PASSWORD": "",
            "GRAVITINO_LAKEHOUSE_GENERIC_CATALOG": "generic_test",
            "GRAVITINO_LAKEHOUSE_GENERIC_SCHEMA": "test_schema",
            "GRAVITINO_LAKEHOUSE_GENERIC_TABLE": "test_table",
            "GRAVITINO_LAKEHOUSE_ICEBERG_CATALOG": "iceberg_test",
            "GRAVITINO_LAKEHOUSE_ICEBERG_SCHEMA": "test_schema",
            "GRAVITINO_LAKEHOUSE_ICEBERG_TABLE": "test_table",
        })
        env.pop("POSTGRES_PASSWORD", None)
        python = ROOT / "python/.venv/bin/python"
        log_dir = Path(env.get("UQ_IT_LOG_DIR", "/tmp/unified-query-ci-logs")) / "lakehouse"
        log_dir.mkdir(parents=True, exist_ok=True)
        python_report = log_dir / "python.xml"
        subprocess.run([str(python), "-m", "pytest", "-q", "-m", "external_integration",
                        "tests/integration/test_lakehouse_metadata.py", f"--junitxml={python_report}"],
                       cwd=ROOT / "python", env=env, check=True)
        suites = ET.parse(python_report).getroot().findall("testsuite")
        if sum(int(s.get("tests", "0")) for s in suites) != 2 or any(int(s.get("skipped", "0")) for s in suites):
            raise RuntimeError("Python Lakehouse tests did not both run")
        run_go_tests(env, log_dir, password)
        maven = ["mvn"]
        if env.get("UQ_LAKEHOUSE_MAVEN_OFFLINE") == "1":
            maven.append("-o")
        subprocess.run([*maven, "--batch-mode", "--no-transfer-progress", "-P!unit",
                        "-Dsuites=com.portofino.unifiedquery.metadata.LakehouseMetadataIT", "test"],
                       cwd=ROOT, env=env, check=True)
        report = ROOT / "target/surefire-reports/TEST-com.portofino.unifiedquery.metadata.LakehouseMetadataIT.xml"
        suite = ET.parse(report).getroot()
        if int(suite.get("tests", "0")) != 1 or int(suite.get("skipped", "0")):
            raise RuntimeError("JVM Lakehouse test did not run completely")
    except Exception:
        for name in (gravitino, postgres):
            result = subprocess.run(["docker", "logs", "--tail", "40", name], env=env,
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, check=False)
            print(result.stdout.replace(password, "[redacted]"), file=sys.stderr, flush=True)
        raise
    finally:
        cleanup(env, (gravitino, postgres), network, password, sys.exc_info()[0] is not None)


if __name__ == "__main__":
    run()
