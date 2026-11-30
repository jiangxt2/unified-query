#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "$0")/.." && pwd)"
: "${UQ_CLICKHOUSE_COMPAT_HOST:?must name a dedicated ClickHouse service}"
: "${UQ_CLICKHOUSE_COMPAT_PORT:?must provide the native TCP port}"
: "${UQ_CLICKHOUSE_COMPAT_COMPONENT:?must select a configured ClickHouse version}"
: "${UQ_CLICKHOUSE_COMPAT_ISOLATED:?must explicitly confirm a dedicated service}"
: "${JAVA_HOME:?must select the Java 11 toolchain}"

python_bin="${UQ_CI_PYTHON:-python3}"
if [[ -n "${CI_PROJECT_DIR:-}" && -n "${CI_JOB_ID:-}" ]]; then
  export UQ_CLICKHOUSE_COMPAT_STATE_FILE="$CI_PROJECT_DIR/.uq-clickhouse-metadata-$CI_JOB_ID.json"
else
  : "${UQ_CLICKHOUSE_COMPAT_STATE_FILE:?must provide a new ownership-state path}"
fi
if [[ -e "$UQ_CLICKHOUSE_COMPAT_STATE_FILE" ]]; then
  printf '%s\n' 'Refusing to reuse an existing ClickHouse fixture ownership file' >&2
  exit 1
fi
cleanup() {
  local result=$?
  trap - EXIT
  if ! "$python_bin" "$repo_root/scripts/ci_prepare_clickhouse_metadata.py" --cleanup; then
    printf '%s\n' 'Unable to remove all owned ClickHouse fixture resources' >&2
    if [[ "$result" -eq 0 ]]; then result=1; fi
  fi
  exit "$result"
}
trap cleanup EXIT
"$python_bin" "$repo_root/scripts/ci_prepare_clickhouse_metadata.py"
export UQ_CLICKHOUSE_COMPAT_USER=uq_metadata_compat_show
export UQ_CLICKHOUSE_COMPAT_PASSWORD=''
if [[ "$UQ_CLICKHOUSE_COMPAT_COMPONENT" == clickhouse || "$UQ_CLICKHOUSE_COMPAT_COMPONENT" == clickhouse_legacy || "$UQ_CLICKHOUSE_COMPAT_COMPONENT" == clickhouse_24_8 ]]; then
  export UQ_CLICKHOUSE_COMPAT_LEGACY=1
else
  export UQ_CLICKHOUSE_COMPAT_LEGACY=0
fi

(cd "$repo_root/go/sqlmetadata/integration" && go test -tags integration -run '^TestClickHouse(DirectCompatibility|GrantedPrivilegesCompatibility|AuthenticationErrorDetails|MissingDatabaseRemainsAnError|KeywordIdentifiers)$' -count=1 -v .)
(cd "$repo_root/python" && "$python_bin" -m pytest tests/integration/test_clickhouse_legacy_compatibility.py -q)
(cd "$repo_root" && mvn test -Dsuites=com.portofino.unifiedquery.metadata.ClickHouseLegacyCompatibilityIT,com.portofino.unifiedquery.metadata.ClickHouseAuthenticationErrorIT,com.portofino.unifiedquery.metadata.ClickHouseKeywordIdentifiersIT)
