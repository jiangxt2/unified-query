"""
Doris 数据库连接器
"""
from typing import Optional

from ..core.config import DorisConfig
from ..core.connection_pools import ConnectionPools, EngineType
from .base import BaseConnector


class DorisConnector(BaseConnector):
    """Doris 数据库连接器"""

    def __init__(self, config: DorisConfig, pool_manager: Optional[ConnectionPools] = None):
        super().__init__(config, EngineType.DORIS, pool_manager)
