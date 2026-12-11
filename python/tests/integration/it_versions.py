"""Repository-level integration component versions shared by Python fixtures."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_MANIFEST = "it-versions.json"
_DORIS_COMPONENTS = ("doris", "doris_4_0", "doris_4_1")
_COMPONENTS = (
    "gravitino", *_DORIS_COMPONENTS, "clickhouse", "clickhouse_legacy",
    "clickhouse_24_8", "clickhouse_estimates", "clickhouse_26_8",
    "mysql", "postgresql", "hive", "kyuubi", "ldap",
)
_EXACT_VERSION = re.compile(r"^[0-9]+(?:\.[0-9]+){1,3}$")


def doris_component(configured: str | None) -> str:
    component = configured or "doris"
    if component not in _DORIS_COMPONENTS:
        raise ValueError(f"Unknown UQ_DORIS_IT_COMPONENT: {component}")
    return component


def matches_doris_version(actual: str, expected: str) -> bool:
    return re.search(rf"(?<![0-9.]){re.escape(expected)}(?![0-9.])", actual) is not None


@dataclass(frozen=True)
class ITVersions:
    path: Path
    values: dict[str, Any]

    @classmethod
    def load(cls, start: Path | None = None) -> "ITVersions":
        root = locate_repository_root(start or Path(__file__))
        path = root / _MANIFEST
        try:
            values = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            raise RuntimeError(f"Invalid IT version manifest: {path}") from error
        if not isinstance(values, dict):
            raise RuntimeError(f"IT version manifest must contain a JSON object: {path}")
        loaded = cls(path, values)
        loaded.validate()
        return loaded

    def version(self, component: str) -> str:
        return self._required(self._component(component), "version", component)

    def image(self, component: str, role: str | None = None) -> str:
        node = self._component(component)
        if role is None:
            return self._required(node, "image", component)
        images = node.get("images")
        if not isinstance(images, dict):
            raise RuntimeError(f"Missing images object for component '{component}' in {self.path}")
        return self._required(images, role, component)

    def validate(self) -> None:
        for component in _COMPONENTS:
            version = self.version(component)
            if not _EXACT_VERSION.fullmatch(version):
                raise RuntimeError(f"Component '{component}' has non-exact version '{version}' in {self.path}")
            if component in _DORIS_COMPONENTS:
                self.image(component, "fe")
                self.image(component, "be")
            else:
                self.image(component)

    def _component(self, component: str) -> dict[str, Any]:
        normalized = component.lower()
        value = self.values.get(normalized)
        if not isinstance(value, dict):
            raise RuntimeError(f"Missing component '{normalized}' in {self.path}")
        return value

    def _required(self, owner: dict[str, Any], field: str, component: str) -> str:
        value = owner.get(field)
        if not isinstance(value, str) or not value.strip():
            raise RuntimeError(f"Missing field '{field}' for component '{component}' in {self.path}")
        return value.strip()


def locate_repository_root(start: Path) -> Path:
    current = start.resolve()
    if current.is_file():
        current = current.parent
    for candidate in (current, *current.parents):
        if (candidate / _MANIFEST).is_file():
            return candidate
    raise RuntimeError(f"Cannot locate repository root containing {_MANIFEST} from {start.resolve()}")


IT_VERSIONS = ITVersions.load()
