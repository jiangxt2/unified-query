import os

from unified_query.connectors.doris import DorisConnector
from unified_query.core.config import DorisConfig
from unified_query.core.connection_pools import ConnectionPools

config = DorisConfig(
    host=os.environ["DORIS_HOST"],
    port=int(os.environ["DORIS_PORT"]),
    username=os.environ["DORIS_USERNAME"],
    password=os.environ["DORIS_PASSWORD"],
    database=os.environ["DORIS_DATABASE"],
)

sql = (
    "SELECT id FROM events "
    "WHERE event_type = %s ORDER BY id"
)

with ConnectionPools() as pools:
    connector = DorisConnector(config, pool_manager=pools)
    result = connector.query_result(sql, max_rows=100, params=("click",), timeout_seconds=5)
    print(result.rows, result.truncated)

    rows, columns, duration_ms = connector.execute_query(sql, params=("click",), timeout_seconds=10)
    print(columns, rows, duration_ms)

    with connector.session() as session:
        session.execute("SET time_zone = %s", params=("+08:00",))
        with session.query_iterator(sql, params=("click",)) as rows:
            print([row["id"] for row in rows])
