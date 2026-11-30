"""
单元测试共享工具
"""
from unified_query_api.core.events import QueryEvent, QueryEventListener


class CaptureListener(QueryEventListener):
    """通用捕获 listener——收集所有事件到列表中，方便测试断言。"""

    def __init__(self):
        self.events: list = []

    def on_query_event(self, event: QueryEvent) -> None:
        self.events.append(event)


class FailingListener(QueryEventListener):
    """故意抛异常的 listener——用于测试异常隔离。"""

    def on_query_event(self, event: QueryEvent) -> None:
        raise RuntimeError("FailingListener always fails")
