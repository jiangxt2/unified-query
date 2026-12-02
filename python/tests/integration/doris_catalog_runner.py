"""Execute all three SDK contracts against one exact-version Doris environment."""

from __future__ import annotations

import json
import logging
import os
import signal
import subprocess
import sys
import time
import xml.etree.ElementTree as ET
from pathlib import Path

from .doris_catalog_environment import doris_catalog_environment
from .it_versions import IT_VERSIONS

JVM_SUITE = "com.portofino.unifiedquery.metadata.DorisNativeCatalogIT"
GO_TEST = "TestIT_DorisNativeCatalogs"


def _run(command: list[str], cwd: Path, env: dict[str, str], log: Path) -> str:
    print(f"Running {log.stem} Doris catalog tests", flush=True)
    result = subprocess.run(
        command, cwd=cwd, env=env, check=False, text=True,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=480,
    )
    output = result.stdout.replace(env["UQ_DORIS_CATALOG_IT_PASSWORD"], "[redacted]")
    log.write_text(output, encoding="utf-8")
    if result.returncode:
        raise RuntimeError(f"{log.stem} Doris catalog tests failed. See {log}\n{output[-8000:]}")
    return output


def _require_xml_pass(report: Path, start_time: int) -> None:
    if report.stat().st_mtime_ns < start_time:
        raise RuntimeError(f"Doris catalog report is stale: {report}")
    cases = ET.parse(report).findall(".//testcase")
    if len(cases) != 1 or any(cases[0].find(tag) is not None for tag in ("skipped", "failure", "error")):
        raise RuntimeError(f"The Doris catalog contract must pass once: {report}")


def _require_go_pass(output: str) -> None:
    events = (json.loads(line) for line in output.splitlines() if line.startswith("{"))
    passed = {event.get("Test") for event in events if event.get("Action") == "pass"}
    expected = {GO_TEST, f"{GO_TEST}/hive_lake", f"{GO_TEST}/iceberg_lake"}
    if not expected <= passed:
        raise RuntimeError("Go Doris catalog contracts did not all run")


def run() -> None:
    root = IT_VERSIONS.path.parent
    log_dir = Path(os.getenv("UQ_IT_LOG_DIR", "/tmp/unified-query-ci-logs")).resolve() / "doris-catalogs"
    log_dir.mkdir(parents=True, exist_ok=True)
    python_report = log_dir / "python.xml"
    jvm_report = root / "target/surefire-reports" / f"TEST-{JVM_SUITE}.xml"
    maven = ["mvn"]
    if os.getenv("UQ_DORIS_CATALOG_MAVEN_OFFLINE") == "1":
        maven.append("--offline")
    commands = (
        ("python", root / "python", [
            sys.executable, "-m", "pytest", "-q", "-s", "-m", "external_integration",
            "tests/integration/test_doris_native_catalog.py", f"--junitxml={python_report}",
        ], python_report),
        ("go", root / "go", [
            "go", "test", "-mod=readonly", "-tags=integration", "-count=1", "-timeout=90s",
            "-json", "-run", f"^{GO_TEST}$", ".",
        ], None),
        ("jvm", root, [
            *maven, "--batch-mode", "--no-transfer-progress", "-P!unit", f"-Dsuites={JVM_SUITE}", "test",
        ], jvm_report),
    )
    with doris_catalog_environment() as connection:
        env = {**os.environ, **connection}
        failures = []
        for sdk, cwd, command, report in commands:
            started = time.time_ns()
            try:
                output = _run(command, cwd, env, log_dir / f"{sdk}.log")
                if report is None:
                    _require_go_pass(output)
                else:
                    _require_xml_pass(report, started)
            except (OSError, RuntimeError, ValueError, ET.ParseError, subprocess.TimeoutExpired) as error:
                failures.append(sdk)
                print(str(error), file=sys.stderr, flush=True)
            else:
                print(f"{sdk} Doris catalog contract passed", flush=True)
        if failures:
            raise RuntimeError(f"Doris catalog contract failed for {', '.join(failures)}")


def _terminate(signum, _frame) -> None:
    raise SystemExit(128 + signum)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, _terminate)
    logging.basicConfig(level=logging.INFO)
    run()
