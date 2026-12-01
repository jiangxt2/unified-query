"""Checks for the Lakehouse fixture's API error handling."""

import importlib.util
import io
import json
import subprocess
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError

import pytest

SCRIPT = Path(__file__).resolve().parents[3] / "scripts/ci_lakehouse.py"
spec = importlib.util.spec_from_file_location("ci_lakehouse", SCRIPT)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def test_server_error_redacts_database_password():
    error = HTTPError("http://localhost/api", 400, "bad request", {}, io.BytesIO(b"bad password: example-secret"))
    with patch.object(module.urllib.request, "urlopen", side_effect=error):
        with pytest.raises(RuntimeError, match=r"HTTP 400: bad password: \[redacted\]") as result:
            module.post("http://localhost", "/api", {}, "example-secret")
    assert "example-secret" not in str(result.value)


def test_nonzero_response_code_fails():
    response = io.BytesIO(b'{"code": 42}')
    with patch.object(module.urllib.request, "urlopen", return_value=response):
        with pytest.raises(RuntimeError, match="server returned code 42"):
            module.post("http://localhost", "/api", {}, "test-password")


@pytest.mark.parametrize("has_primary_error", [False, True])
def test_cleanup_reports_failure_and_attempts_every_resource(has_primary_error, capsys):
    results = [
        subprocess.CompletedProcess([], 1, stderr="could not remove test-password"),
        subprocess.CompletedProcess([], 0, stderr=""),
        subprocess.CompletedProcess([], 0, stderr=""),
    ]
    with patch.object(module.subprocess, "run", side_effect=results) as run:
        if has_primary_error:
            module.cleanup({}, ("gravitino", "postgres"), "network", "test-password", True)
        else:
            with pytest.raises(RuntimeError, match="Lakehouse cleanup failed"):
                module.cleanup({}, ("gravitino", "postgres"), "network", "test-password", False)

    assert run.call_count == 3
    stderr = capsys.readouterr().err
    assert "could not remove [redacted]" in stderr
    assert "test-password" not in stderr


def test_cleanup_failure_does_not_replace_startup_error(capsys):
    results = [
        subprocess.CompletedProcess([], 0, stdout=""),
        subprocess.CompletedProcess([], 0, stdout=""),
        subprocess.CompletedProcess([], 1, stderr="cleanup failure"),
        subprocess.CompletedProcess([], 0, stderr=""),
        subprocess.CompletedProcess([], 0, stderr=""),
    ]
    with patch.object(Path, "is_file", return_value=True), \
            patch.object(module, "docker", side_effect=RuntimeError("startup failure")), \
            patch.object(module.subprocess, "run", side_effect=results):
        with pytest.raises(RuntimeError, match="startup failure"):
            module.run()

    assert "cleanup failure" in capsys.readouterr().err


def test_go_output_ignores_download_messages_on_stderr(tmp_path, capsys):
    events = [
        {"Action": "pass", "Test": "TestIT_LakehouseMetadata/generic-lance"},
        {"Action": "pass", "Test": "TestIT_LakehouseMetadata/iceberg"},
    ]
    stdout = "\n".join(json.dumps(event) for event in events) + "\n"
    result = subprocess.CompletedProcess([], 0, stdout=stdout, stderr="go: downloading module\n")
    with patch.object(module.subprocess, "run", return_value=result):
        module.run_go_tests({}, tmp_path, "test-password")
    assert (tmp_path / "go.json").read_text() == stdout
    assert "go: downloading module" in (tmp_path / "go-stderr.log").read_text()
    assert "go: downloading module" in capsys.readouterr().err


def test_go_output_requires_both_lakehouse_tests(tmp_path):
    result = subprocess.CompletedProcess([], 0, stdout='{"Action":"pass","Test":"TestIT_LakehouseMetadata/iceberg"}\n',
                                         stderr="")
    with patch.object(module.subprocess, "run", return_value=result):
        with pytest.raises(RuntimeError, match="did not both run"):
            module.run_go_tests({}, tmp_path, "test-password")
