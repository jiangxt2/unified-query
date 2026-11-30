"""
目录权限客户端

通过权限服务获取可访问的表信息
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
    """目录表信息"""
    db_name: str
    table_name_en: str


class CatalogPrivilegeClient:
    """
    目录权限客户端

    通过权限服务获取可访问的数据库和表信息。

    支持两种初始化方式：
    1. 使用 CatalogPrivilegeConfig（推荐）
    2. 直接传参

    Example:
        # 方式1：使用配置文件
        from unified_query_api.core.config import CatalogPrivilegeConfig
        config = CatalogPrivilegeConfig()
        client = CatalogPrivilegeClient(config)

        # 方式2：直接传参
        client = CatalogPrivilegeClient("http://localhost:18080/api/v1/catalog/privileges")

        # 方式3：使用默认配置
        client = CatalogPrivilegeClient()

        tables, error = client.fetch_table_privileges()
    """

    def __init__(
        self,
        config_or_url: Optional[Union[CatalogPrivilegeConfig, str]] = None,
        access_token: str = ""
    ):
        """
        初始化权限客户端

        Args:
            config_or_url: CatalogPrivilegeConfig 对象或权限服务 URL
            access_token: 访问令牌（方式2可选）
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
        """发送 GET 请求，返回 (response_body, error_message)"""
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
        """从错误响应 JSON 中提取简短 message"""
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
        获取当前身份可访问的表列表

        Returns:
            (表列表, 错误信息)。成功时错误信息为 None。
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
