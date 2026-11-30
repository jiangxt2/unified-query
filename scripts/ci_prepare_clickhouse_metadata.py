"""Prepare a dedicated ClickHouse service for the metadata compatibility CI job."""

import json
import os
import sys
from pathlib import Path

import clickhouse_driver


def _settings():
    if os.environ.get("UQ_CLICKHOUSE_COMPAT_ISOLATED") != "1":
        raise RuntimeError("UQ_CLICKHOUSE_COMPAT_ISOLATED=1 is required for the dedicated test service")
    component = os.environ["UQ_CLICKHOUSE_COMPAT_COMPONENT"]
    if component not in {"clickhouse", "clickhouse_legacy", "clickhouse_24_8", "clickhouse_26_8"}:
        raise ValueError("UQ_CLICKHOUSE_COMPAT_COMPONENT must select a configured ClickHouse version")
    manifest = json.loads((Path(__file__).resolve().parents[1] / "it-versions.json").read_text())
    expected = manifest[component]["version"]
    return component, expected, Path(os.environ["UQ_CLICKHOUSE_COMPAT_STATE_FILE"])


def _client():
    return clickhouse_driver.Client(
        host=os.environ["UQ_CLICKHOUSE_COMPAT_HOST"],
        port=int(os.environ["UQ_CLICKHOUSE_COMPAT_PORT"]),
        user=os.environ.get("UQ_CLICKHOUSE_COMPAT_ADMIN_USER", "default"),
        password=os.environ.get("UQ_CLICKHOUSE_COMPAT_ADMIN_PASSWORD", ""),
        connect_timeout=5,
        send_receive_timeout=10,
    )


def _save_state(path, state):
    temporary = path.with_name(path.name + ".tmp")
    with temporary.open("x", encoding="utf-8") as state_file:
        json.dump(state, state_file)
    temporary.replace(path)


def prepare():
    component, expected, state_path = _settings()
    conn = _client()
    try:
        version = conn.execute("SELECT version()")[0][0]
        if version != expected:
            raise RuntimeError(f"ClickHouse version {version!r} does not match pinned {expected!r}")
        state = {
            "component": component,
            "host": os.environ["UQ_CLICKHOUSE_COMPAT_HOST"],
            "port": os.environ["UQ_CLICKHOUSE_COMPAT_PORT"],
            "database_created": False,
            "keyword_database_created": False,
            "user_created": False,
            "granted_user_created": False,
        }
        with state_path.open("x", encoding="utf-8") as state_file:
            json.dump(state, state_file)
        statements = [
            ("CREATE DATABASE uq_metadata_compat_probe", "database_created"),
            (
                "CREATE TABLE uq_metadata_compat_probe.events ("
                "ts DateTime COMMENT 'timestamp', id UInt64, status Nullable(String) DEFAULT 'new', tags Array(String)) "
                "ENGINE=MergeTree PRIMARY KEY toYYYYMM(ts) ORDER BY (toYYYYMM(ts), id) COMMENT 'metadata fixture'",
                None,
            ),
            (
                "CREATE VIEW uq_metadata_compat_probe.events_view AS "
                "SELECT ts, id FROM uq_metadata_compat_probe.events",
                None,
            ),
            ("CREATE DATABASE uq_timeout_authentication", "keyword_database_created"),
            ("CREATE TABLE uq_timeout_authentication.timeout_events (id UInt64) ENGINE=Memory", None),
            ("CREATE TABLE uq_timeout_authentication.authentication_events (id UInt64) ENGINE=Memory", None),
            ("CREATE USER uq_metadata_compat_show IDENTIFIED WITH no_password", "user_created"),
            ("GRANT SHOW DATABASES ON *.* TO uq_metadata_compat_show", None),
            ("GRANT SHOW TABLES, SHOW COLUMNS ON uq_metadata_compat_probe.* TO uq_metadata_compat_show", None),
            ("GRANT SHOW TABLES, SHOW COLUMNS ON uq_timeout_authentication.* TO uq_metadata_compat_show", None),
            ("CREATE USER uq_metadata_compat_granted IDENTIFIED WITH no_password", "granted_user_created"),
            ("GRANT SHOW DATABASES ON *.* TO uq_metadata_compat_granted", None),
            ("GRANT SELECT, CREATE TABLE ON uq_metadata_compat_probe.* TO uq_metadata_compat_granted", None),
        ]
        for statement, ownership in statements:
            conn.execute(statement)
            if ownership:
                state[ownership] = True
                try:
                    _save_state(state_path, state)
                except Exception:
                    rollback = {
                        "database_created": "DROP DATABASE IF EXISTS uq_metadata_compat_probe SYNC",
                        "keyword_database_created": "DROP DATABASE IF EXISTS uq_timeout_authentication SYNC",
                        "user_created": "DROP USER IF EXISTS uq_metadata_compat_show",
                        "granted_user_created": "DROP USER IF EXISTS uq_metadata_compat_granted",
                    }
                    conn.execute(rollback[ownership])
                    raise
    finally:
        conn.disconnect()


def cleanup():
    component, _, state_path = _settings()
    if not state_path.exists():
        return
    state = json.loads(state_path.read_text(encoding="utf-8"))
    if (state.get("component"), state.get("host"), state.get("port")) != (
        component, os.environ["UQ_CLICKHOUSE_COMPAT_HOST"], os.environ["UQ_CLICKHOUSE_COMPAT_PORT"]
    ):
        raise RuntimeError("ClickHouse cleanup state does not match the configured service")
    keys = ("database_created", "keyword_database_created", "user_created", "granted_user_created")
    if any(type(state.get(key)) is not bool for key in keys):
        raise RuntimeError("ClickHouse cleanup state has invalid ownership flags")
    if not any(state[key] for key in keys):
        return
    conn = _client()
    failures = []
    try:
        for key, statement in (
            ("granted_user_created", "DROP USER IF EXISTS uq_metadata_compat_granted"),
            ("user_created", "DROP USER IF EXISTS uq_metadata_compat_show"),
            ("keyword_database_created", "DROP DATABASE IF EXISTS uq_timeout_authentication SYNC"),
            ("database_created", "DROP DATABASE IF EXISTS uq_metadata_compat_probe SYNC"),
        ):
            if state[key]:
                try:
                    conn.execute(statement)
                    state[key] = False
                    _save_state(state_path, state)
                except Exception as error:
                    failures.append(error)
    finally:
        conn.disconnect()
    if failures:
        raise RuntimeError("Unable to clean up all owned ClickHouse test resources") from failures[0]


if __name__ == "__main__":
    if sys.argv[1:] == ["--cleanup"]:
        cleanup()
    elif not sys.argv[1:]:
        prepare()
    else:
        raise SystemExit("Usage: ci_prepare_clickhouse_metadata.py [--cleanup]")
