"""PostgreSQL connector using the existing BaseConnector execution path."""

from typing import Optional

from ..core.config import PostgreSQLConfig
from ..core.connection_pools import ConnectionPools, EngineType
from .base import BaseConnector


class PostgresConnector(BaseConnector):
    """PostgreSQL database connector."""

    def __init__(
        self,
        config: PostgreSQLConfig,
        pool_manager: Optional[ConnectionPools] = None,
    ) -> None:
        super().__init__(config, EngineType.POSTGRESQL, pool_manager)
