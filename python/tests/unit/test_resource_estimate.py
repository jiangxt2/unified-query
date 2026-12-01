"""Unit tests for structured SQL resource estimates."""

from __future__ import annotations

import json
from decimal import Decimal
from unittest.mock import MagicMock

import pytest

from tests.unit.test_utils import CaptureListener
from unified_query_api.connectors.base import BaseConnector
from unified_query_api.core.config import ClickHouseConfig, MySQLConfig
from unified_query_api.core.connection_pools import EngineType
from unified_query_api.core.resource_estimate import (
    DORIS_COLUMN_STATISTICS_INCOMPLETE,
    READ_ROWS_UNAVAILABLE_FOR_STORAGE,
    RESOURCE_EXPLAIN_SKIPPED_EXECUTABLE_SUBQUERY,
    SCAN_ESTIMATE_CORRELATION_UNAVAILABLE,
    contains_distributed_remote,
    contains_executable_expression_subquery,
    correlate_clickhouse_estimates,
    parse_clickhouse_estimate,
    parse_clickhouse_plan,
    parse_doris_plan,
    query_tree_scans,
)


def _clickhouse_plan(node: dict) -> str:
    return json.dumps([{"Plan": node}])


def _merge_tree_scan(node_id: str = "ReadFromMergeTree_0") -> dict:
    return {
        "Node Type": "ReadFromMergeTree",
        "Node Id": node_id,
        "Description": "analytics.events",
        "Indexes": [
            {
                "Type": "MinMax",
                "Initial Parts": 2,
                "Selected Parts": 1,
                "Initial Granules": 407,
                "Selected Granules": 20,
            },
            {
                "Type": "PrimaryKey",
                "Keys": ["uid"],
                "Initial Parts": 1,
                "Selected Parts": 1,
                "Initial Granules": 20,
                "Selected Granules": 1,
            },
        ],
    }


def test_clickhouse_json_plan_maps_scans_and_pruning():
    parsed = parse_clickhouse_plan(_clickhouse_plan(_merge_tree_scan()))
    assert not parsed.contains_remote_read
    assert len(parsed.scans) == 1
    scan = parsed.scans[0]
    assert scan.scan_id == "ReadFromMergeTree_0"
    assert (scan.database, scan.table) == ("analytics", "events")
    assert sum(item.name == "MinMax" for item in scan.pruning) == 2
    assert sum(item.name == "PrimaryKey" for item in scan.pruning) == 2
    assert any(
        item.name == "MinMax"
        and item.unit == "PARTS"
        and (item.before, item.after) == (2, 1)
        for item in scan.pruning
    )
    assert any(
        item.name == "PrimaryKey"
        and item.unit == "GRANULES"
        and item.keys == ("uid",)
        and (item.before, item.after) == (20, 1)
        for item in scan.pruning
    )


def test_clickhouse_repeated_table_scans_do_not_reuse_aggregate_estimate():
    parsed = parse_clickhouse_plan(
        _clickhouse_plan(
            {
                "Node Type": "Join",
                "Plans": [
                    _merge_tree_scan("ReadFromMergeTree_0"),
                    _merge_tree_scan("ReadFromMergeTree_6"),
                ],
            }
        )
    )
    estimates = parse_clickhouse_estimate(
        [{"database": "analytics", "table": "events", "rows": 16384}]
    )
    scans = correlate_clickhouse_estimates(parsed.scans, estimates)
    assert len(scans) == 2
    assert all(scan.estimated_read_rows is None for scan in scans)
    assert all(SCAN_ESTIMATE_CORRELATION_UNAVAILABLE in scan.limitations for scan in scans)


def test_clickhouse_expression_subquery_is_classified_and_returns_topology():
    tree = """
QUERY id: 0
  PROJECTION
    LIST id: 1
  JOIN TREE
    IDENTIFIER id: 3, identifier: analytics.events
  WHERE
    FUNCTION id: 4, function_name: in
      ARGUMENTS
        QUERY id: 7, is_subquery: 1
          JOIN TREE
            TABLE_FUNCTION id: 10, table_function_name: numbers
"""
    assert contains_executable_expression_subquery(tree)
    scans = query_tree_scans(tree)
    assert [scan.scan_id for scan in scans] == ["query-tree-3", "query-tree-10"]
    assert scans[-1].limitations == (READ_ROWS_UNAVAILABLE_FOR_STORAGE,)


def test_clickhouse_from_subquery_remains_eligible():
    tree = """
QUERY id: 0
  PROJECTION
    LIST id: 1
  JOIN TREE
    QUERY id: 2, is_subquery: 1
      PROJECTION
        LIST id: 3
      JOIN TREE
        IDENTIFIER id: 4, identifier: analytics.events
"""
    assert not contains_executable_expression_subquery(tree)


def test_clickhouse_cte_definition_remains_eligible():
    tree = """
QUERY id: 0
  WITH
    LIST id: 1
      QUERY id: 2, is_subquery: 1, is_cte: 1, cte_name: c
        JOIN TREE
          IDENTIFIER id: 5, identifier: analytics.events
  PROJECTION
    LIST id: 10
  JOIN TREE
    IDENTIFIER id: 13, alias: a, identifier: c
"""
    assert not contains_executable_expression_subquery(tree)


def test_clickhouse_scalar_with_and_expression_cte_references_are_unsafe():
    scalar_with = """
QUERY id: 0
  WITH
    LIST id: 1
      QUERY id: 2, is_subquery: 1
        JOIN TREE
          TABLE_FUNCTION id: 3, table_function_name: numbers
  JOIN TREE
    IDENTIFIER id: 4, identifier: analytics.events
"""
    assert contains_executable_expression_subquery(scalar_with)

    expression_cte = """
QUERY id: 0
  WITH
    LIST id: 1
      QUERY id: 2, is_subquery: 1, is_cte: 1, cte_name: c
        JOIN TREE
          IDENTIFIER id: 3, identifier: analytics.lookup
  JOIN TREE
    IDENTIFIER id: 4, identifier: analytics.events
  WHERE
    FUNCTION id: 5, function_name: in
      ARGUMENTS
        IDENTIFIER id: 6, identifier: c
"""
    assert contains_executable_expression_subquery(expression_cte)


def test_clickhouse_query_tree_attributes_are_order_independent():
    tree = """
QUERY id: 0
  JOIN TREE
    IDENTIFIER id: 13, alias: e, identifier: analytics.events
"""
    scan = query_tree_scans(tree)[0]
    assert scan.table == "events"
    assert scan.alias == "e"


def test_clickhouse_distributed_partial_requires_an_explicit_remote_branch():
    assert contains_distributed_remote("ReadFromRemote (Read from remote replica)")
    assert not contains_distributed_remote("ReadFromMergeTree (default.events)")


def test_clickhouse_missing_index_counts_fail_closed():
    scan = _merge_tree_scan()
    scan["Indexes"][0] = {"Type": "MinMax"}
    with pytest.raises(RuntimeError, match="before/after counts"):
        parse_clickhouse_plan(_clickhouse_plan(scan))


def test_clickhouse_non_array_indexes_fail_closed():
    scan = _merge_tree_scan()
    scan["Indexes"] = {}
    with pytest.raises(RuntimeError, match="Indexes must be an array"):
        parse_clickhouse_plan(_clickhouse_plan(scan))


def test_clickhouse_partition_skip_and_unknown_indexes_preserve_values():
    scan = _merge_tree_scan()
    scan["Indexes"] = [
        {
            "Type": "Partition",
            "Initial Parts": 10,
            "Selected Parts": 2,
            "Initial Granules": 100,
            "Selected Granules": 20,
        },
        {
            "Type": "Skip",
            "Name": "payload_idx",
            "Keys": ["payload"],
            "Initial Granules": 20,
            "Selected Granules": 1,
        },
        {
            "Type": "FutureIndex",
            "Initial Parts": 2,
            "Selected Parts": 1,
        },
    ]
    pruning = parse_clickhouse_plan(_clickhouse_plan(scan)).scans[0].pruning
    assert any(
        item.kind == "PARTITION"
        and item.unit == "PARTS"
        and (item.before, item.after) == (10, 2)
        for item in pruning
    )
    assert any(
        item.name == "payload_idx"
        and item.keys == ("payload",)
        and (item.before, item.after) == (20, 1)
        for item in pruning
    )
    assert any(item.kind == "INDEX" and item.name == "FutureIndex" for item in pruning)


def test_clickhouse_quoted_identity_and_table_function_mapping():
    quoted = _merge_tree_scan()
    quoted["Description"] = "`analytics db`.`events.with.dot`"
    quoted_scan = parse_clickhouse_plan(_clickhouse_plan(quoted)).scans[0]
    assert (quoted_scan.database, quoted_scan.table) == (
        "analytics db",
        "events.with.dot",
    )

    function = {
        "Node Type": "ReadFromSystemNumbers",
        "Node Id": "ReadFromSystemNumbers_0",
        "Description": "numbers(10)",
    }
    function_scan = parse_clickhouse_plan(_clickhouse_plan(function)).scans[0]
    assert function_scan.database is None
    assert function_scan.table is None
    assert function_scan.limitations == (READ_ROWS_UNAVAILABLE_FOR_STORAGE,)


@pytest.mark.parametrize(
    "value",
    [-1, 1.0, 1.5, Decimal("1.0"), "not-an-integer", "9223372036854775808"],
)
def test_clickhouse_invalid_row_estimates_fail_closed(value):
    with pytest.raises(RuntimeError, match="Invalid integer value"):
        parse_clickhouse_estimate(
            [{"database": "analytics", "table": "events", "rows": value}]
        )


def test_clickhouse_empty_plan_and_duplicate_node_ids_are_deterministic():
    empty = json.dumps([{"Plan": {"Node Type": "Expression", "Node Id": "Expression_0"}}])
    assert parse_clickhouse_plan(empty).scans == ()

    duplicate = _clickhouse_plan(
        {
            "Node Type": "Join",
            "Plans": [
                _merge_tree_scan("ReadFromMergeTree_0"),
                {
                    **_merge_tree_scan("ReadFromMergeTree_0"),
                    "Description": "analytics.users",
                },
            ],
        }
    )
    assert [scan.scan_id for scan in parse_clickhouse_plan(duplicate).scans] == [
        "ReadFromMergeTree_0",
        "ReadFromMergeTree_0-1",
    ]


@pytest.mark.parametrize("marker", ["planed", "planned"], ids=["doris-3.0", "doris-4.0"])
def test_doris_global_incomplete_statistics_invalidates_all_cardinality(marker):
    plan = """
3:VAGGREGATE
|  cardinality=1
2:VOlapScanNode(393)
   TABLE: test.events(events), PREAGGREGATION: ON
   partitions=3/3
   tablets=9/9
   cardinality=9000, avgRowSize=11.4
0:VOlapScanNode(399)
   TABLE: test.events(events), PREAGGREGATION: ON
   partitions=1/3
   tablets=1/3
   cardinality=3000, avgRowSize=4.8
========== STATISTICS ==========
"""
    result = parse_doris_plan(plan + f"{marker} with unknown column statistics\n")
    assert len(result.scans) == 2
    assert result.plan_cardinality is None
    assert all(scan.plan_cardinality is None for scan in result.scans)
    assert result.limitations == (DORIS_COLUMN_STATISTICS_INCOMPLETE,)
    assert [
        (item.unit, item.before, item.after) for item in result.scans[-1].pruning
    ] == [("PARTITIONS", 3, 1), ("TABLETS", 3, 1)]


def test_doris_complete_statistics_maps_scan_and_root_cardinality():
    plan = """
PLAN FRAGMENT 0
3:VAGGREGATE
|  cardinality=1
0:VOlapScanNode(206)
   TABLE: test.events(events), PREAGGREGATION: ON
   partitions=1/3
   tablets=1/3
   cardinality=3000, avgRowSize=4.8
========== STATISTICS ==========
"""
    result = parse_doris_plan(plan)
    assert result.plan_cardinality == 1
    assert result.scans[0].plan_cardinality == 3000
    assert not result.limitations


def test_doris_root_cardinality_requires_fragment_zero_root_node():
    plan = """
7:VHASH JOIN
|  cardinality=111
0:VOlapScanNode(206)
   TABLE: test.events(events), PREAGGREGATION: ON
   cardinality=3000, avgRowSize=4.8
"""
    result = parse_doris_plan(plan)
    assert result.plan_cardinality is None
    assert result.scans[0].plan_cardinality == 3000


def test_doris_quoted_table_identity_preserves_spaces_and_dots():
    plan = """
PLAN FRAGMENT 0
0:VOlapScanNode(206)
   TABLE: `sales db`.`event.table`(event.table), PREAGGREGATION: ON
   cardinality=10, avgRowSize=4.8
"""
    scan = parse_doris_plan(plan).scans[0]
    assert (scan.database, scan.table) == ("sales db", "event.table")


def test_doris_negative_cardinality_is_unavailable_not_mapping_error():
    plan = """
PLAN FRAGMENT 0
3:VAGGREGATE
|  cardinality=1
0:VOlapScanNode(206)
   TABLE: test.events(events), PREAGGREGATION: ON
   cardinality=-1, avgRowSize=4.8
"""
    result = parse_doris_plan(plan)
    assert result.plan_cardinality == 1
    assert result.scans[0].plan_cardinality is None


def test_doris_overflowing_pruning_counts_fail_closed():
    plan = """
PLAN FRAGMENT 0
0:VOlapScanNode(206)
   TABLE: test.events(events), PREAGGREGATION: ON
   partitions=1/9223372036854775808
"""
    with pytest.raises(RuntimeError, match="Invalid integer value for 'partitions before'"):
        parse_doris_plan(plan)


def test_base_connector_uses_one_connection_and_one_event_pair():
    config = ClickHouseConfig(
        host="clickhouse.local",
        port=9000,
        username="default",
        password="secret",
        database="analytics",
        protocol="native",
    )
    connector = BaseConnector(config, EngineType.CLICKHOUSE, MagicMock())
    connection = object()
    connector.get_connection = MagicMock(return_value=connection)
    connector.return_connection = MagicMock()

    query_tree = """
QUERY id: 0
  PROJECTION
    LIST id: 1
  JOIN TREE
    IDENTIFIER id: 3, identifier: analytics.events
"""
    plan = _clickhouse_plan(_merge_tree_scan())

    def execute(conn, statement, database=None, *, params=None):
        assert conn is connection
        assert database == "analytics"
        assert params == (42,)
        if statement.startswith("EXPLAIN QUERY TREE"):
            return ([{"explain": query_tree}], ["explain"], 1.0)
        if statement.startswith("EXPLAIN indexes"):
            return ([{"explain": plan}], ["explain"], 1.0)
        if statement.startswith("EXPLAIN ESTIMATE"):
            return (
                [{"database": "analytics", "table": "events", "parts": 1, "rows": 8192, "marks": 1}],
                ["database", "table", "parts", "rows", "marks"],
                1.0,
            )
        if statement.startswith("EXPLAIN distributed"):
            return ([{"explain": "ReadFromMergeTree (analytics.events)"}], ["explain"], 1.0)
        raise AssertionError(statement)

    connector._execute_query_on_connection = MagicMock(side_effect=execute)
    listener = CaptureListener()
    connector.add_listener(listener)

    result = connector.estimate_query(
        "SELECT * FROM events WHERE uid = %s",
        database="analytics",
        params=(42,),
    )

    assert result.scans[0].estimated_read_rows == 8192
    connector.get_connection.assert_called_once_with()
    connector.return_connection.assert_called_once_with(connection)
    assert connector._execute_query_on_connection.call_count == 4
    assert [event.type for event in listener.events] == ["before", "after"]
    assert listener.events[-1].row_count is None
    assert "42" not in listener.events[-1].sql_preview
    assert "secret" not in listener.events[-1].sql_preview


def test_unsafe_clickhouse_path_does_not_call_resource_explains():
    config = ClickHouseConfig(protocol="native")
    connector = BaseConnector(config, EngineType.CLICKHOUSE, MagicMock())
    connector.get_connection = MagicMock(return_value=object())
    connector.return_connection = MagicMock()
    tree = """
QUERY id: 0
  JOIN TREE
    IDENTIFIER id: 3, identifier: default.events
  WHERE
    FUNCTION id: 4, function_name: in
      ARGUMENTS
        QUERY id: 7, is_subquery: 1
"""
    connector._execute_query_on_connection = MagicMock(
        return_value=([{"explain": tree}], ["explain"], 1.0)
    )
    result = connector.estimate_query("SELECT 1")
    assert result.limitations == (RESOURCE_EXPLAIN_SKIPPED_EXECUTABLE_SUBQUERY,)
    connector._execute_query_on_connection.assert_called_once()


def test_unsupported_engine_fails_without_a_connection():
    connector = BaseConnector(MySQLConfig(), EngineType.MYSQL, MagicMock())
    connector.get_connection = MagicMock()
    with pytest.raises(NotImplementedError, match="does not support"):
        connector.estimate_query("SELECT 1")
    connector.get_connection.assert_not_called()


def test_connection_acquisition_failure_closes_query_event_pair():
    config = ClickHouseConfig(protocol="native")
    connector = BaseConnector(config, EngineType.CLICKHOUSE, MagicMock())
    connector.get_connection = MagicMock(side_effect=RuntimeError("pool unavailable"))
    connector.return_connection = MagicMock()
    listener = CaptureListener()
    connector.add_listener(listener)

    with pytest.raises(RuntimeError, match="pool unavailable"):
        connector.estimate_query("SELECT 1")

    assert [event.type for event in listener.events] == ["before", "after"]
    assert listener.events[-1].success is False
    assert listener.events[-1].error_type == "RuntimeError"
    connector.return_connection.assert_not_called()
