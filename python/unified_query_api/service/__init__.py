from typing import TYPE_CHECKING

__all__ = ["PrivilegeCatalogService"]

if TYPE_CHECKING:
    from .privilege_catalog_service import PrivilegeCatalogService


def __getattr__(name: str):
    if name == "PrivilegeCatalogService":
        from .privilege_catalog_service import PrivilegeCatalogService
        return PrivilegeCatalogService
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
