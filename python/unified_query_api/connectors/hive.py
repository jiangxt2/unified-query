"""HiveServer2 connector implemented through the existing BaseConnector hooks."""

from typing import Optional

from ..core.config import HiveConfig
from ..core.connection_pools import ConnectionPools, EngineType
from .base import BaseConnector


class HiveConnector(BaseConnector):
    def __init__(self, config: HiveConfig, pool_manager: Optional[ConnectionPools] = None) -> None:
        super().__init__(config, EngineType.HIVE, pool_manager)

    def insert_batch(self, *args, **kwargs):
        raise ValueError("Hive batch insertion is not supported")

    def query_page(self, sql, offset, limit, database=None, *, params=None):
        if offset < 0:
            raise ValueError("Offset must be non-negative")
        if limit <= 0:
            raise ValueError("Limit must be positive")
        # Hive 3.1.x native LIMIT offset execution is affected by HIVE-23265.
        # Fetch a bounded prefix and slice it to preserve zero-based paging.
        rows, columns, duration = self.execute_query(
            f"{sql} LIMIT {offset + limit}", database, params=params
        )
        return rows[offset : offset + limit], columns, duration
