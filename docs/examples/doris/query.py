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
    rows, _, _ = connector.execute_query(sql, params=("click",))
    print([row["id"] for row in rows])
