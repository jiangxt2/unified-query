"""
Doris database connector.
"""
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Optional

from ..core.config import DorisConfig
from ..core.connection_pools import ConnectionPools, EngineType
from .base import BaseConnector
from .doris_session import DorisSession


class DorisConnector(BaseConnector):
    """Doris database connector."""

    def __init__(self, config: DorisConfig, pool_manager: Optional[ConnectionPools] = None):
        super().__init__(config, EngineType.DORIS, pool_manager)

    @contextmanager
    def session(self) -> Iterator[DorisSession]:
        """Run sequential statements on one Doris connection within a with block."""
        session = DorisSession(self.get_connection(), self.discard_connection)
        try:
            yield session
        finally:
            session._close()
