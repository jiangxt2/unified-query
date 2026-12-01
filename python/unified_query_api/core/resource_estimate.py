"""Structured, plan-level SQL resource and pruning estimates."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, replace
from typing import Any, Callable, Iterable

DISTRIBUTED_ESTIMATE_PARTIAL = "DISTRIBUTED_ESTIMATE_PARTIAL"
RESOURCE_EXPLAIN_SKIPPED_EXECUTABLE_SUBQUERY = "RESOURCE_EXPLAIN_SKIPPED_EXECUTABLE_SUBQUERY"
SCAN_ESTIMATE_CORRELATION_UNAVAILABLE = "SCAN_ESTIMATE_CORRELATION_UNAVAILABLE"
READ_ROWS_UNAVAILABLE_FOR_STORAGE = "READ_ROWS_UNAVAILABLE_FOR_STORAGE"
DORIS_COLUMN_STATISTICS_INCOMPLETE = "DORIS_COLUMN_STATISTICS_INCOMPLETE"


@dataclass(frozen=True)
class PruningEstimate:
    kind: str
    name: str | None
    unit: str
    before: int
    after: int
    keys: tuple[str, ...] = ()


@dataclass(frozen=True)
class ScanEstimate:
    scan_id: str
    database: str | None = None
    table: str | None = None
    alias: str | None = None
    estimated_read_rows: int | None = None
    plan_cardinality: int | None = None
    pruning: tuple[PruningEstimate, ...] = ()
    limitations: tuple[str, ...] = ()


@dataclass(frozen=True)
class QueryResourceEstimate:
    scans: tuple[ScanEstimate, ...]
    plan_cardinality: int | None = None
    limitations: tuple[str, ...] = ()


@dataclass(frozen=True)
class _ClickHouseEstimateRow:
    database: str
    table: str
    rows: int


@dataclass(frozen=True)
class _ClickHousePlan:
    scans: tuple[ScanEstimate, ...]
    contains_remote_read: bool


_DORIS_SCAN_START = re.compile(r"^\s*(?:\|[- ]*)?(\d+):V?OlapScanNode(?:\((\d+)\))?.*$")
_DORIS_TABLE = re.compile(r".*TABLE:\s+(.+?)(?:,\s*PREAGGREGATION.*)?$", re.IGNORECASE)
_DORIS_PLAN_NODE = re.compile(r"^\s*(?:\|[- ]*)?(\d+):[A-Z].*$")
_CARDINALITY = re.compile(r".*\bcardinality\s*=\s*(-?\d+).*$", re.IGNORECASE)
_PARTITIONS = re.compile(r".*\bpartitions\s*=\s*(\d+)\s*/\s*(\d+).*$", re.IGNORECASE)
_TABLETS = re.compile(r".*\btablets\s*=\s*(\d+)\s*/\s*(\d+).*$", re.IGNORECASE)
_BACKTICK = "\u0060"


def estimate_clickhouse(sql: str, run_explain: Callable[[str], list[dict[str, Any]]]) -> QueryResourceEstimate:
    query_tree = _rows_to_text(run_explain(f"EXPLAIN QUERY TREE run_passes=0 {sql}"))
    if contains_executable_expression_subquery(query_tree):
        return QueryResourceEstimate(
            scans=query_tree_scans(query_tree),
            limitations=(RESOURCE_EXPLAIN_SKIPPED_EXECUTABLE_SUBQUERY,),
        )

    plan = parse_clickhouse_plan(_rows_to_text(run_explain(f"EXPLAIN indexes=1, json=1 {sql}")))
    estimates = parse_clickhouse_estimate(run_explain(f"EXPLAIN ESTIMATE {sql}"))
    scans = correlate_clickhouse_estimates(plan.scans, estimates)

    distributed_plan = _rows_to_text(run_explain(f"EXPLAIN distributed=1 {sql}"))
    distributed = contains_distributed_remote(distributed_plan)
    limitations = (
        (DISTRIBUTED_ESTIMATE_PARTIAL,) if plan.contains_remote_read or distributed else ()
    )
    return QueryResourceEstimate(scans=scans, limitations=limitations)


def contains_executable_expression_subquery(query_tree: str) -> bool:
    stack: list[tuple[int, str]] = []
    cte_names: set[str] = set()
    unsafe = False
    for line in query_tree.splitlines():
        indent = len(line) - len(line.lstrip())
        text = line.strip()
        while stack and stack[-1][0] >= indent:
            stack.pop()
        if text.startswith("QUERY id:") and "is_subquery: 1" in text:
            section = _nearest_query_section(stack)
            if section == "JOIN TREE":
                pass
            elif section == "WITH" and "is_cte: 1" in text:
                if cte_name := _query_tree_attribute(text, "cte_name"):
                    cte_names.add(cte_name)
            else:
                unsafe = True
        if text:
            stack.append((indent, text))
    if unsafe or not cte_names:
        return unsafe

    stack.clear()
    for line in query_tree.splitlines():
        indent = len(line) - len(line.lstrip())
        text = line.strip()
        while stack and stack[-1][0] >= indent:
            stack.pop()
        identifier = _query_tree_identifier(text)
        if (
            identifier is not None
            and identifier[1] in cte_names
            and _nearest_query_section(stack) != "JOIN TREE"
        ):
            return True
        if text:
            stack.append((indent, text))
    return False


def contains_distributed_remote(plan: str) -> bool:
    return "readfromremote" in plan.lower()


def query_tree_scans(query_tree: str) -> tuple[ScanEstimate, ...]:
    table_function = re.compile(
        r"^TABLE_FUNCTION id:\s*(\d+),\s*table_function_name:\s*([^,]+).*$"
    )
    stack: list[tuple[int, str]] = []
    scans: list[ScanEstimate] = []
    seen: set[str] = set()
    for line in query_tree.splitlines():
        indent = len(line) - len(line.lstrip())
        text = line.strip()
        while stack and stack[-1][0] >= indent:
            stack.pop()
        if _nearest_query_section(stack) == "JOIN TREE":
            identifier = _query_tree_identifier(text)
            if identifier:
                scan_id = f"query-tree-{identifier[0]}"
                if scan_id not in seen:
                    seen.add(scan_id)
                    database, table = _parse_qualified(identifier[1])
                    scans.append(
                        ScanEstimate(
                            scan_id=scan_id,
                            database=database,
                            table=table,
                            alias=identifier[2],
                        )
                    )
            match = table_function.match(text)
            if match:
                scan_id = f"query-tree-{match.group(1)}"
                if scan_id not in seen:
                    seen.add(scan_id)
                    scans.append(
                        ScanEstimate(
                            scan_id=scan_id,
                            limitations=(READ_ROWS_UNAVAILABLE_FOR_STORAGE,),
                        )
                    )
        if text:
            stack.append((indent, text))
    return tuple(scans)


def _nearest_query_section(stack: list[tuple[int, str]]) -> str | None:
    sections = {
        "WITH",
        "PROJECTION",
        "JOIN TREE",
        "JOIN EXPRESSION",
        "WHERE",
        "PREWHERE",
        "HAVING",
        "QUALIFY",
        "GROUP BY",
        "ORDER BY",
        "LIMIT BY",
    }
    return next((text for _, text in reversed(stack) if text in sections), None)


def parse_clickhouse_plan(value: str) -> _ClickHousePlan:
    try:
        root = json.loads(value.strip())
        if isinstance(root, str):
            root = json.loads(root)
    except (TypeError, ValueError) as error:
        raise RuntimeError("ClickHouse JSON plan is invalid") from error

    scans: list[ScanEstimate] = []
    contains_remote = False

    def visit(node: Any) -> None:
        nonlocal contains_remote
        if isinstance(node, list):
            for child in node:
                visit(child)
            return
        if not isinstance(node, dict):
            return
        node_type = str(_ci_get(node, "Node Type") or "")
        if node_type.lower() == "readfromremote":
            contains_remote = True
        if node_type.lower().startswith("readfrom") and node_type.lower() != "readfromremote":
            scan_id = str(_ci_get(node, "Node Id") or f"scan-{len(scans)}")
            description = str(_ci_get(node, "Description") or "")
            parsed_database, parsed_table = _parse_qualified(description)
            if node_type.lower() == "readfrommergetree" or parsed_database is not None:
                database, table = parsed_database, parsed_table
            else:
                database, table = None, None
            if node_type.lower() == "readfrommergetree" and table is None:
                raise RuntimeError("ClickHouse MergeTree scan is missing its table identity")
            scans.append(
                ScanEstimate(
                    scan_id=scan_id,
                    database=database,
                    table=table,
                    alias=_nonempty(_ci_get(node, "Alias")),
                    pruning=_parse_clickhouse_indexes(_ci_get(node, "Indexes")),
                    limitations=(() if table is not None else (READ_ROWS_UNAVAILABLE_FOR_STORAGE,)),
                )
            )
        for child in node.values():
            visit(child)

    visit(root)
    return _ClickHousePlan(_unique_scan_ids(scans), contains_remote)


def _parse_clickhouse_indexes(value: Any) -> tuple[PruningEstimate, ...]:
    if value is None:
        return ()
    if not isinstance(value, list):
        raise RuntimeError("ClickHouse Indexes must be an array")
    result = []
    for index in value:
        if not isinstance(index, dict):
            raise RuntimeError("ClickHouse index entry is invalid")
        index_type = _nonempty(_ci_get(index, "Type"))
        if index_type is None:
            raise RuntimeError("ClickHouse index entry is missing Type")
        counts = tuple(
            pair
            for pair in (
                _count_pair(index, "Initial Parts", "Selected Parts", "PARTS"),
                _count_pair(index, "Initial Granules", "Selected Granules", "GRANULES"),
            )
            if pair is not None
        )
        if not counts:
            raise RuntimeError(f"ClickHouse index '{index_type}' is missing before/after counts")
        keys_value = _ci_get(index, "Keys")
        keys = tuple(str(item) for item in keys_value) if isinstance(keys_value, list) else ()
        result.extend(
            (
                PruningEstimate(
                    kind="PARTITION" if index_type.lower() == "partition" else "INDEX",
                    name=_nonempty(_ci_get(index, "Name")) or index_type,
                    unit=count[2],
                    before=count[0],
                    after=count[1],
                    keys=keys,
                )
            )
            for count in counts
        )
    return tuple(result)


def _count_pair(
    value: dict[str, Any], before_key: str, after_key: str, unit: str
) -> tuple[int, int, str] | None:
    before = _ci_get(value, before_key)
    after = _ci_get(value, after_key)
    if before is None or after is None:
        return None
    return _as_int(before, before_key), _as_int(after, after_key), unit


def parse_clickhouse_estimate(rows: list[dict[str, Any]]) -> tuple[_ClickHouseEstimateRow, ...]:
    result = []
    for row in rows:
        database = _nonempty(_ci_get(row, "database"))
        table = _nonempty(_ci_get(row, "table"))
        count = _ci_get(row, "rows")
        if database is None:
            raise RuntimeError("ClickHouse EXPLAIN ESTIMATE is missing database")
        if table is None:
            raise RuntimeError("ClickHouse EXPLAIN ESTIMATE is missing table")
        if count is None:
            raise RuntimeError("ClickHouse EXPLAIN ESTIMATE is missing rows")
        result.append(_ClickHouseEstimateRow(database, table, _as_int(count, "rows")))
    return tuple(result)


def correlate_clickhouse_estimates(
    scans: Iterable[ScanEstimate], estimates: Iterable[_ClickHouseEstimateRow]
) -> tuple[ScanEstimate, ...]:
    scan_list = tuple(scans)
    estimate_list = tuple(estimates)
    scan_counts: dict[str, int] = {}
    estimate_groups: dict[str, list[_ClickHouseEstimateRow]] = {}
    for scan in scan_list:
        key = _scan_key(scan)
        if key is not None:
            scan_counts[key] = scan_counts.get(key, 0) + 1
    for estimate in estimate_list:
        estimate_groups.setdefault(_normalized_key(estimate.database, estimate.table), []).append(estimate)

    result = []
    for scan in scan_list:
        key = _scan_key(scan)
        if key is None:
            result.append(scan)
            continue
        matching = estimate_groups.get(key, [])
        if scan_counts.get(key) == 1 and len(matching) == 1:
            result.append(replace(scan, estimated_read_rows=matching[0].rows))
        elif scan_counts.get(key, 0) > 1 or len(matching) > 1:
            result.append(
                replace(
                    scan,
                    limitations=_append_limitation(
                        scan.limitations, SCAN_ESTIMATE_CORRELATION_UNAVAILABLE
                    ),
                )
            )
        else:
            result.append(
                replace(
                    scan,
                    limitations=_append_limitation(
                        scan.limitations, READ_ROWS_UNAVAILABLE_FOR_STORAGE
                    ),
                )
            )
    return tuple(result)


def parse_doris_plan(plan: str) -> QueryResourceEstimate:
    lines = plan.splitlines()
    starts = [
        (match.group(1), index)
        for index, line in enumerate(lines)
        if (match := _DORIS_SCAN_START.match(line))
    ]
    normalized_plan = plan.lower()
    statistics_incomplete = (
        "planed with unknown column statistics" in normalized_plan
        or "planned with unknown column statistics" in normalized_plan
    )
    scans = []
    for ordinal, (scan_id, start) in enumerate(starts):
        end = starts[ordinal + 1][1] if ordinal + 1 < len(starts) else len(lines)
        block = lines[start:end]
        table_match = next((_DORIS_TABLE.match(line) for line in block if _DORIS_TABLE.match(line)), None)
        if table_match is None:
            raise RuntimeError("Doris OLAP scan is missing its table identity")
        identity, raw_alias = _split_identity_alias(table_match.group(1))
        database, table = _parse_qualified(identity)
        if table is None:
            raise RuntimeError("Doris OLAP scan is missing its table name")
        alias = raw_alias if raw_alias is not None and raw_alias.lower() != table.lower() else None
        cardinality = None
        if not statistics_incomplete:
            cardinality = _first_cardinality(block)
        pruning = []
        if partition := _first_match(block, _PARTITIONS):
            pruning.append(
                PruningEstimate(
                    "PARTITION",
                    None,
                    "PARTITIONS",
                    _as_int(partition.group(2), "partitions before"),
                    _as_int(partition.group(1), "partitions after"),
                )
            )
        if tablet := _first_match(block, _TABLETS):
            pruning.append(
                PruningEstimate(
                    "TABLET",
                    None,
                    "TABLETS",
                    _as_int(tablet.group(2), "tablets before"),
                    _as_int(tablet.group(1), "tablets after"),
                )
            )
        scans.append(
            ScanEstimate(
                scan_id=scan_id,
                database=database,
                table=table,
                alias=alias,
                plan_cardinality=cardinality,
                pruning=tuple(pruning),
            )
        )

    root_cardinality = None if statistics_incomplete else _doris_root_cardinality(lines)
    return QueryResourceEstimate(
        scans=_unique_scan_ids(scans),
        plan_cardinality=root_cardinality,
        limitations=((DORIS_COLUMN_STATISTICS_INCOMPLETE,) if statistics_incomplete else ()),
    )


def _rows_to_text(rows: list[dict[str, Any]]) -> str:
    return "\n".join("\t".join("" if value is None else str(value) for value in row.values()) for row in rows)


def _first_match(lines: Iterable[str], pattern: re.Pattern[str]) -> re.Match[str] | None:
    return next((match for line in lines if (match := pattern.match(line))), None)


def _first_cardinality(lines: Iterable[str]) -> int | None:
    match = _first_match(lines, _CARDINALITY)
    if match is None:
        return None
    try:
        value = int(match.group(1))
    except ValueError as error:
        raise RuntimeError("Invalid integer value for 'cardinality'") from error
    if value < 0:
        return None
    if value > 9223372036854775807:
        raise RuntimeError("Invalid integer value for 'cardinality'")
    return value


def _ci_get(value: dict[str, Any], key: str) -> Any:
    normalized = key.lower()
    return next((item for name, item in value.items() if str(name).lower() == normalized), None)


def _nonempty(value: Any) -> str | None:
    text = "" if value is None else str(value).strip()
    return text or None


def _parse_qualified(value: str) -> tuple[str | None, str | None]:
    identity, _ = _split_identity_alias(value)
    parts = _identifier_parts(identity)
    if len(parts) >= 2:
        return parts[-2], parts[-1]
    if len(parts) == 1:
        return None, parts[0]
    return None, None


def _split_identity_alias(value: str) -> tuple[str, str | None]:
    opening = _first_unquoted(value, "(")
    if opening < 0:
        return value.strip(), None
    closing = _first_unquoted(value, ")", opening + 1)
    alias = value[opening + 1 : closing].strip() if closing > opening else ""
    return value[:opening].strip(), alias or None


def _identifier_parts(value: str) -> list[str]:
    parts: list[str] = []
    current: list[str] = []
    quote: str | None = None
    index = 0
    while index < len(value):
        character = value[index]
        if quote is not None:
            if character == quote:
                if index + 1 < len(value) and value[index + 1] == quote:
                    current.append(quote)
                    index += 1
                else:
                    quote = None
            else:
                current.append(character)
        elif character in {_BACKTICK, '"'}:
            quote = character
        elif character == ".":
            parts.append("".join(current).strip())
            current.clear()
        elif character == "," or character.isspace():
            break
        else:
            current.append(character)
        index += 1
    if current or parts:
        parts.append("".join(current).strip())
    return [part for part in parts if part]


def _first_unquoted(value: str, target: str, start: int = 0) -> int:
    quote: str | None = None
    index = start
    while index < len(value):
        character = value[index]
        if quote is not None:
            if character == quote:
                if index + 1 < len(value) and value[index + 1] == quote:
                    index += 1
                else:
                    quote = None
        elif character in {_BACKTICK, '"'}:
            quote = character
        elif character == target:
            return index
        index += 1
    return -1


def _query_tree_identifier(text: str) -> tuple[str, str, str | None] | None:
    match = re.match(r"^IDENTIFIER id:\s*(\d+),\s*(.*)$", text)
    if match is None:
        return None
    identifier = _query_tree_attribute(match.group(2), "identifier")
    if identifier is None:
        return None
    return match.group(1), identifier, _query_tree_attribute(match.group(2), "alias")


def _query_tree_attribute(text: str, name: str) -> str | None:
    match = re.search(rf"(?:^|,\s*){re.escape(name)}:\s*([^,]+)", text)
    return match.group(1).strip() if match and match.group(1).strip() else None


def _doris_root_cardinality(lines: list[str]) -> int | None:
    try:
        fragment = next(index for index, line in enumerate(lines) if line.strip() == "PLAN FRAGMENT 0")
    except StopIteration:
        return None
    root = next(
        (index for index, line in enumerate(lines) if index > fragment and _DORIS_PLAN_NODE.match(line)),
        None,
    )
    if root is None:
        return None
    end = next(
        (
            index
            for index, line in enumerate(lines)
            if index > root
            and (_DORIS_PLAN_NODE.match(line) or line.strip().startswith("PLAN FRAGMENT"))
        ),
        len(lines),
    )
    return _first_cardinality(lines[root:end])


def _scan_key(scan: ScanEstimate) -> str | None:
    if scan.database is None or scan.table is None:
        return None
    return _normalized_key(scan.database, scan.table)


def _normalized_key(database: str, table: str) -> str:
    return f"{database.lower()}.{table.lower()}"


def _append_limitation(values: tuple[str, ...], value: str) -> tuple[str, ...]:
    return values if value in values else (*values, value)


def _unique_scan_ids(scans: Iterable[ScanEstimate]) -> tuple[ScanEstimate, ...]:
    counts: dict[str, int] = {}
    result = []
    for scan in scans:
        seen = counts.get(scan.scan_id, 0)
        counts[scan.scan_id] = seen + 1
        result.append(scan if seen == 0 else replace(scan, scan_id=f"{scan.scan_id}-{seen}"))
    return tuple(result)


def _as_int(value: Any, field: str) -> int:
    try:
        text = str(value).strip()
        if re.fullmatch(r"[+-]?\d+", text) is None:
            raise ValueError
        parsed = int(text)
        if parsed < 0 or parsed > 9223372036854775807:
            raise ValueError
        return parsed
    except (TypeError, ValueError) as error:
        raise RuntimeError(f"Invalid integer value for '{field}'") from error


__all__ = [
    "DISTRIBUTED_ESTIMATE_PARTIAL",
    "DORIS_COLUMN_STATISTICS_INCOMPLETE",
    "READ_ROWS_UNAVAILABLE_FOR_STORAGE",
    "RESOURCE_EXPLAIN_SKIPPED_EXECUTABLE_SUBQUERY",
    "SCAN_ESTIMATE_CORRELATION_UNAVAILABLE",
    "PruningEstimate",
    "QueryResourceEstimate",
    "ScanEstimate",
    "contains_executable_expression_subquery",
    "contains_distributed_remote",
    "correlate_clickhouse_estimates",
    "estimate_clickhouse",
    "parse_clickhouse_estimate",
    "parse_clickhouse_plan",
    "parse_doris_plan",
    "query_tree_scans",
]
