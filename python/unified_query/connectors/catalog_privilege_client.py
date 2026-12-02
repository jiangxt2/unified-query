"""
Catalog privilege client.

Retrieve accessible table information from the privilege service.
"""
import json
import logging
from dataclasses import dataclass
from typing import List, Optional, Tuple, Union
from urllib.error import URLError
from urllib.request import Request, urlopen

from ..core.config import CatalogPrivilegeConfig
from ._url import safe_uri_for_logging

logger = logging.getLogger(__name__)


@dataclass
class CatalogTableInfo:
    """Catalog table information."""
    db_name: str
    table_name_en: str


class CatalogPrivilegeClient:
    """
    Catalog privilege client.

    Retrieve accessible databases and tables from the privilege service.

    Initialization options:
    1. Use CatalogPrivilegeConfig (recommended)
    2. Pass arguments directly

    Example:
        # Option 1: use configuration
        from unified_query.core.config import CatalogPrivilegeConfig
        config = CatalogPrivilegeConfig()
        client = CatalogPrivilegeClient(config)

        # Option 2: pass arguments directly
        client = CatalogPrivilegeClient("http://localhost:18080/api/v1/catalog/privileges")

        # Option 3: use default configuration
        client = CatalogPrivilegeClient()

        tables, error = client.fetch_table_privileges()
    """

    def __init__(
        self,
        config_or_url: Optional[Union[CatalogPrivilegeConfig, str]] = None,
        access_token: str = ""
    ):
        """
        Initialize the privilege client.

        Args:
            config_or_url: CatalogPrivilegeConfig object or privilege service URL
            access_token: Access token (optional for direct arguments)
        """
        if config_or_url is None:
            config_or_url = CatalogPrivilegeConfig()

        if isinstance(config_or_url, CatalogPrivilegeConfig):
            self.server_url = config_or_url.url
            self.access_token = config_or_url.access_token
        elif isinstance(config_or_url, str):
            self.server_url = config_or_url
            self.access_token = access_token
        else:
            raise ValueError("First argument must be CatalogPrivilegeConfig or URL string")

        logger.info("CatalogPrivilegeClient initialized: %s", safe_uri_for_logging(self.server_url))

    def _get(self, path: str) -> Tuple[Optional[str], Optional[str]]:
        """Send a GET request and return (response_body, error_message)."""
        url = f"{self.server_url}{path}"
        try:
            request = Request(url)
            request.add_header("Accept", "application/json")

            if self.access_token:
                request.add_header("Authorization", f"Bearer {self.access_token}")

            with urlopen(request, timeout=10) as response:
                body = response.read().decode("utf-8")
                if response.status == 200:
                    return body, None
                else:
                    error = self._extract_error_message(body)
                    error = error or body[:500]
                    logger.error(f"HTTP {response.status}: {error}")
                    return None, f"HTTP {response.status}: {error}"
        except URLError as e:
            error = f"Request failed: {e}"
            logger.error(error)
            return None, error

    @staticmethod
    def _extract_error_message(body: str) -> Optional[str]:
        """Extract a concise message from error response JSON."""
        try:
            data = json.loads(body)
            if isinstance(data, dict):
                msg = data.get("message", "")
                if msg:
                    return msg
        except (json.JSONDecodeError, TypeError):
            pass
        return None

    def fetch_table_privileges(self) -> Tuple[List[CatalogTableInfo], Optional[str]]:
        """
        List tables accessible to the current identity.

        Returns:
            (table list, error message); the error is None on success.
        """
        body, error = self._get("")
        if error:
            return [], error

        try:
            data = json.loads(body)
        except json.JSONDecodeError as e:
            error = f"Failed to parse response JSON: {e}"
            logger.error(error)
            return [], error

        if not isinstance(data, dict):
            return [], "Invalid response format"

        code = data.get("code", 0)
        if code != 200:
            message = data.get("message", "unknown error")
            return [], f"API error: code={code}, message={message}"

        response_data = data.get("data")
        if response_data is None:
            return [], "Empty data in response"

        tables_node = response_data.get("tables") if isinstance(response_data, dict) else None
        if not isinstance(tables_node, list):
            return [], None

        tables = []
        for table in tables_node:
            if not isinstance(table, dict):
                continue
            tables.append(CatalogTableInfo(
                db_name=table.get("db_name", ""),
                table_name_en=table.get("table_name_en", "")
            ))

        return tables, None
