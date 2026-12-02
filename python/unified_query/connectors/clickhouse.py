"""
ClickHouse database connector.
"""
from typing import Optional

from ..core.config import ClickHouseConfig
from ..core.connection_pools import ConnectionPools, EngineType
from .base import BaseConnector


class ClickHouseConnector(BaseConnector):
    """ClickHouse database connector."""

    def __init__(self, config: ClickHouseConfig, pool_manager: Optional[ConnectionPools] = None):
        super().__init__(config, EngineType.CLICKHOUSE, pool_manager)
