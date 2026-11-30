"""MySQL connector using the existing BaseConnector execution path."""

from typing import Optional

from ..core.config import MySQLConfig
from ..core.connection_pools import ConnectionPools, EngineType
from .base import BaseConnector


class MysqlConnector(BaseConnector):
    """MySQL database connector."""

    def __init__(
        self,
        config: MySQLConfig,
        pool_manager: Optional[ConnectionPools] = None,
    ) -> None:
        super().__init__(config, EngineType.MYSQL, pool_manager)
