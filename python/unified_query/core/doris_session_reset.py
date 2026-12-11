"""Restore reusable Python Doris sessions to their initial database scope."""

import re
from dataclasses import dataclass

from mysql.connector.abstracts import MySQLConnectionAbstract

# Doris reports a MySQL compatibility version in its handshake. The real FE
# build comes from @@version_comment, for example "doris version doris-4.1.5-release-abc123".
_DORIS_RELEASE = re.compile(
    r"doris version doris-4\.(?P<minor>[01])\.(?P<patch>\d+)(?:\.\d+)?"
    r"(?:(?P<rc>-rc\d+)|-release)?-[0-9a-f]+",
    re.IGNORECASE,
)
# Apache Doris #64074 (4.0) and #64073 (4.1) backported the complete reset.
_FIRST_FULL_RESET_PATCH = {0: 7, 1: 2}


@dataclass(frozen=True)
class DorisSessionBaseline:
    qualified_database: str

    @classmethod
    def capture(cls, conn: MySQLConnectionAbstract) -> "DorisSessionBaseline | None":
        """Record a recoverable database scope only on FEs with full reset support."""
        with conn.cursor(buffered=True) as cursor:
            cursor.execute("SELECT @@version_comment, CURRENT_CATALOG(), DATABASE()")
            row = cursor.fetchone()
        if not isinstance(row, tuple) or len(row) != 3:
            return None
        version, catalog, database = row
        if not isinstance(version, str) or not (match := _DORIS_RELEASE.fullmatch(version)):
            return None
        patch = int(match["patch"])
        first_patch = _FIRST_FULL_RESET_PATCH[int(match["minor"])]
        if patch < first_patch or (patch == first_patch and match["rc"]):
            return None
        if not isinstance(catalog, str) or not catalog or "." in catalog:
            return None
        if not isinstance(database, str) or not database:
            return None
        return cls(f"{catalog}.{database}")

    def restore(self, conn: MySQLConnectionAbstract) -> bool:
        """Reset session state and restore catalog and database through COM_INIT_DB."""
        if not conn.cmd_reset_connection():
            return False
        conn.database = self.qualified_database
        return True
