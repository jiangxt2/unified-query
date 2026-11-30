"""The CI fixture cleanup only touches resources owned by the current job."""

import importlib.util
import json
import os
import subprocess
from pathlib import Path

import pytest


@pytest.fixture
def fixture_script(monkeypatch, tmp_path):
    path = Path(__file__).resolve().parents[3] / "scripts/ci_prepare_clickhouse_metadata.py"
    spec = importlib.util.spec_from_file_location("uq_ci_clickhouse_fixture", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    state_file = tmp_path / "owned.json"
    monkeypatch.setenv("UQ_CLICKHOUSE_COMPAT_ISOLATED", "1")
    monkeypatch.setenv("UQ_CLICKHOUSE_COMPAT_COMPONENT", "clickhouse_legacy")
    monkeypatch.setenv("UQ_CLICKHOUSE_COMPAT_HOST", "isolated")
    monkeypatch.setenv("UQ_CLICKHOUSE_COMPAT_PORT", "9000")
    monkeypatch.setenv("UQ_CLICKHOUSE_COMPAT_STATE_FILE", str(state_file))
    return module, state_file


class FakeClickHouse:
    def __init__(self, fail_at=None, version="23.3.22.3"):
        self.fail_at = fail_at
        self.version = version
        self.statements = []

    def execute(self, sql):
        self.statements.append(sql)
        if sql == self.fail_at:
            raise RuntimeError("fixture failure")
        if sql == "SELECT version()":
            return [(self.version,)]
        return []

    def disconnect(self):
        pass


def test_cleanup_removes_only_owned_fixture_and_is_idempotent(fixture_script, monkeypatch):
    module, state_file = fixture_script
    conn = FakeClickHouse()
    monkeypatch.setattr(module, "_client", lambda: conn)
    module.prepare()
    assert json.loads(state_file.read_text())["database_created"] is True
    assert json.loads(state_file.read_text())["keyword_database_created"] is True
    assert json.loads(state_file.read_text())["user_created"] is True
    assert json.loads(state_file.read_text())["granted_user_created"] is True
    module.cleanup()
    module.cleanup()
    assert [sql for sql in conn.statements if sql.startswith("DROP ")] == [
        "DROP USER IF EXISTS uq_metadata_compat_granted",
        "DROP USER IF EXISTS uq_metadata_compat_show",
        "DROP DATABASE IF EXISTS uq_timeout_authentication SYNC",
        "DROP DATABASE IF EXISTS uq_metadata_compat_probe SYNC",
    ]
    assert not json.loads(state_file.read_text())["database_created"]
    assert not json.loads(state_file.read_text())["keyword_database_created"]
    assert not json.loads(state_file.read_text())["user_created"]
    assert not json.loads(state_file.read_text())["granted_user_created"]


@pytest.mark.parametrize(
    ("fail_at", "expected_drops"),
    [
        ("CREATE DATABASE uq_metadata_compat_probe", []),
        ("CREATE DATABASE uq_timeout_authentication", ["DROP DATABASE IF EXISTS uq_metadata_compat_probe SYNC"]),
        ("CREATE USER uq_metadata_compat_show IDENTIFIED WITH no_password",
         ["DROP DATABASE IF EXISTS uq_timeout_authentication SYNC",
          "DROP DATABASE IF EXISTS uq_metadata_compat_probe SYNC"]),
        ("CREATE USER uq_metadata_compat_granted IDENTIFIED WITH no_password",
         ["DROP USER IF EXISTS uq_metadata_compat_show", "DROP DATABASE IF EXISTS uq_timeout_authentication SYNC",
          "DROP DATABASE IF EXISTS uq_metadata_compat_probe SYNC"]),
    ],
)
def test_partial_setup_cleans_only_successfully_created_resources(fixture_script, monkeypatch, fail_at, expected_drops):
    module, _ = fixture_script
    conn = FakeClickHouse(fail_at=fail_at)
    monkeypatch.setattr(module, "_client", lambda: conn)
    with pytest.raises(RuntimeError, match="fixture failure"):
        module.prepare()
    module.cleanup()
    assert [sql for sql in conn.statements if sql.startswith("DROP ")] == expected_drops


def test_wrong_version_creates_nothing(fixture_script, monkeypatch):
    module, state_file = fixture_script
    conn = FakeClickHouse(version="26.8.1.2041")
    monkeypatch.setattr(module, "_client", lambda: conn)
    with pytest.raises(RuntimeError, match="does not match"):
        module.prepare()
    module.cleanup()
    assert not state_file.exists()
    assert conn.statements == ["SELECT version()"]


@pytest.mark.parametrize(
    ("component", "version"),
    [
        ("clickhouse_legacy", "23.3.22.3"),
        ("clickhouse_24_8", "24.8.14.39"),
        ("clickhouse", "23.3.22.3"),
        ("clickhouse_26_8", "26.8.1.2041"),
    ],
)
def test_fixture_accepts_each_pinned_version_and_cleans_up(fixture_script, monkeypatch, component, version):
    module, state_file = fixture_script
    monkeypatch.setenv("UQ_CLICKHOUSE_COMPAT_COMPONENT", component)
    conn = FakeClickHouse(version=version)
    monkeypatch.setattr(module, "_client", lambda: conn)
    assert module._settings()[:2] == (component, version)
    module.prepare()
    module.cleanup()
    state = json.loads(state_file.read_text())
    assert not any(state[key] for key in ("database_created", "keyword_database_created", "user_created", "granted_user_created"))


def test_fixture_rejects_unrelated_manifest_component(fixture_script, monkeypatch):
    module, _ = fixture_script
    monkeypatch.setenv("UQ_CLICKHOUSE_COMPAT_COMPONENT", "mysql")
    with pytest.raises(ValueError, match="configured ClickHouse version"):
        module._settings()


def test_cleanup_refuses_a_different_endpoint(fixture_script, monkeypatch):
    module, _ = fixture_script
    conn = FakeClickHouse()
    monkeypatch.setattr(module, "_client", lambda: conn)
    module.prepare()
    monkeypatch.setenv("UQ_CLICKHOUSE_COMPAT_HOST", "other-host")
    with pytest.raises(RuntimeError, match="does not match"):
        module.cleanup()
    assert not any(sql.startswith("DROP ") for sql in conn.statements)


def test_cleanup_continues_after_one_drop_fails_and_can_retry(fixture_script, monkeypatch):
    module, state_file = fixture_script
    conn = FakeClickHouse()
    monkeypatch.setattr(module, "_client", lambda: conn)
    module.prepare()
    conn.fail_at = "DROP USER IF EXISTS uq_metadata_compat_show"
    with pytest.raises(RuntimeError, match="Unable to clean up"):
        module.cleanup()
    state = json.loads(state_file.read_text())
    assert state["user_created"] and not state["database_created"] and not state["keyword_database_created"]
    conn.fail_at = None
    module.cleanup()
    assert not json.loads(state_file.read_text())["user_created"]
    assert conn.statements.count("DROP DATABASE IF EXISTS uq_metadata_compat_probe SYNC") == 1


@pytest.mark.parametrize(
    ("failed_step", "expected_status", "expected_steps"),
    [
        ("", 0, ["prepare", "go", "pytest", "mvn", "cleanup"]),
        ("go", 17, ["prepare", "go", "cleanup"]),
        ("cleanup", 1, ["prepare", "go", "pytest", "mvn", "cleanup"]),
    ],
)
@pytest.mark.parametrize(
    ("component", "expected_legacy"),
    [("clickhouse_legacy", "1"), ("clickhouse_24_8", "1"), ("clickhouse", "1"), ("clickhouse_26_8", "0")],
)
def test_ci_entry_runs_cleanup_on_success_and_failure(
    tmp_path, failed_step, expected_status, expected_steps, component, expected_legacy,
):
    root = Path(__file__).resolve().parents[3]
    trace = tmp_path / "trace"
    python_stub = tmp_path / "python"
    python_stub.write_text(
        "#!/usr/bin/env bash\n"
        "if [[ ${2:-} == --cleanup ]]; then step=cleanup; "
        "elif [[ ${1:-} == -m ]]; then step=pytest; else step=prepare; fi\n"
        "printf '%s\\n' \"$step\" >> \"$UQ_TEST_TRACE\"\n"
        "if [[ $step == \"${UQ_TEST_FAIL:-}\" ]]; then exit 19; fi\n"
    )
    for name in ("go", "mvn"):
        executable = tmp_path / name
        executable.write_text(
            "#!/usr/bin/env bash\n"
            f"printf '%s\\n' {name} >> \"$UQ_TEST_TRACE\"\n"
            f"if [[ {name} == go && ${{UQ_CLICKHOUSE_COMPAT_LEGACY:-}} != \"$UQ_TEST_EXPECTED_LEGACY\" ]]; "
            "then exit 23; fi\n"
            f"if [[ {name} == \"${{UQ_TEST_FAIL:-}}\" ]]; then exit 17; fi\n"
        )
        executable.chmod(0o755)
    python_stub.chmod(0o755)
    env = os.environ.copy()
    env.pop("CI_PROJECT_DIR", None)
    env.pop("CI_JOB_ID", None)
    env.update({
        "PATH": f"{tmp_path}:{env['PATH']}",
        "JAVA_HOME": str(tmp_path),
        "UQ_CI_PYTHON": str(python_stub),
        "UQ_TEST_TRACE": str(trace),
        "UQ_TEST_FAIL": failed_step,
        "UQ_TEST_EXPECTED_LEGACY": expected_legacy,
        "UQ_CLICKHOUSE_COMPAT_HOST": "isolated",
        "UQ_CLICKHOUSE_COMPAT_PORT": "9000",
        "UQ_CLICKHOUSE_COMPAT_COMPONENT": component,
        "UQ_CLICKHOUSE_COMPAT_ISOLATED": "1",
        "UQ_CLICKHOUSE_COMPAT_STATE_FILE": str(tmp_path / "owned.json"),
    })
    result = subprocess.run(["bash", str(root / "scripts/ci_clickhouse_metadata.sh")], env=env, check=False)
    assert result.returncode == expected_status
    assert trace.read_text().splitlines() == expected_steps
