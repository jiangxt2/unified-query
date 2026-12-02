"""
Shared unit test helpers.
"""
from unified_query.core.events import QueryEvent, QueryEventListener


class CaptureListener(QueryEventListener):
    """Collect events in a list for test assertions."""

    def __init__(self):
        self.events: list = []

    def on_query_event(self, event: QueryEvent) -> None:
        self.events.append(event)


class FailingListener(QueryEventListener):
    """Raise an exception to test listener isolation."""

    def on_query_event(self, event: QueryEvent) -> None:
        raise RuntimeError("FailingListener always fails")
