"""
SQL identifier validation helpers.
Use strict allowlist to prevent SQL injection via identifiers.
"""
import re

IDENTIFIER_MAX_LENGTH = 128
_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

_VALIDATION_ENABLED = True


def enable_identifier_validation() -> None:
    """
    Enable SQL identifier validation.

    Validation is ON by default to keep backward compatibility. This switch is
    temporary and will be removed in a future release, after which validation
    will always be enabled.
    """
    global _VALIDATION_ENABLED
    _VALIDATION_ENABLED = True


def disable_identifier_validation() -> None:
    """Disable SQL identifier validation (default)."""
    global _VALIDATION_ENABLED
    _VALIDATION_ENABLED = False


def is_identifier_validation_enabled() -> bool:
    """Return whether SQL identifier validation is enabled."""
    return _VALIDATION_ENABLED


_SQL_TYPE_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_(),\s]*$")


def validate_sql_type(value: str, field: str = "data type") -> str:
    """Validate a SQL data type string to prevent injection via column definitions."""
    if not _VALIDATION_ENABLED:
        return value
    if value is None:
        raise ValueError(f"{field} is null")
    value = value.strip()
    if not value:
        raise ValueError(f"{field} is empty")
    if len(value) > IDENTIFIER_MAX_LENGTH:
        raise ValueError(f"{field} is too long (max {IDENTIFIER_MAX_LENGTH}): '{value}'")
    if ";" in value or "--" in value or "/*" in value or "*/" in value:
        raise ValueError(f"Invalid {field}: '{value}'. Contains forbidden SQL token")
    if not _SQL_TYPE_RE.match(value):
        raise ValueError(
            f"Invalid {field}: '{value}'. Only letters, digits, underscores, parentheses, commas and spaces are allowed."
        )
    return value


def validate_identifier(value: str, field: str = "identifier") -> str:
    if not _VALIDATION_ENABLED:
        return value
    if value is None:
        raise ValueError(f"{field} is null")
    if value.strip() != value:
        raise ValueError(f"{field} must not contain leading/trailing whitespace: '{value}'")
    if not value:
        raise ValueError(f"{field} is empty")
    if len(value) > IDENTIFIER_MAX_LENGTH:
        raise ValueError(f"{field} is too long (max {IDENTIFIER_MAX_LENGTH}): '{value}'")
    if not _IDENTIFIER_RE.match(value):
        raise ValueError(
            f"Invalid {field}: '{value}'. Only [A-Za-z_][A-Za-z0-9_]* up to {IDENTIFIER_MAX_LENGTH} chars are allowed."
        )
    return value


def validate_qualified_name(value: str, field: str = "qualified name", max_parts: int = 2) -> str:
    if not _VALIDATION_ENABLED:
        return value
    if value is None:
        raise ValueError(f"{field} is null")
    if value.strip() != value:
        raise ValueError(f"{field} must not contain leading/trailing whitespace: '{value}'")

    parts = value.split(".")
    if not parts or len(parts) > max_parts:
        raise ValueError(
            f"Invalid {field}: '{value}'. Expected 1 to {max_parts} identifiers separated by '.'"
        )
    if any(part == "" for part in parts):
        raise ValueError(f"Invalid {field}: '{value}'. Empty identifier segment found")

    for part in parts:
        validate_identifier(part, f"{field} segment")

    return value


def qualify_database_table(database: str, table: str) -> str:
    safe_db = validate_identifier(database, "database")
    safe_table = validate_identifier(table, "table")
    return f"{safe_db}.{safe_table}"


def escape_sql_string_literal(value: str, field: str = "string literal") -> str:
    """
    Escape a value that will be placed inside a single-quoted SQL string literal.

    This handles the most common cross-engine escaping rules:
    - backslash -> \\
    - single quote -> ''
    - control characters (except tab/newline) are replaced with a space to avoid
      breaking the SQL syntax.
    """
    if value is None:
        raise ValueError(f"{field} is null")
    value = value.strip()
    if len(value) > IDENTIFIER_MAX_LENGTH:
        raise ValueError(f"{field} is too long (max {IDENTIFIER_MAX_LENGTH}): '{value[:50]}...'")
    # Replace control characters that could break the literal or log output.
    value = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", " ", value)
    value = value.replace("\\", "\\\\").replace("'", "''")
    return value


def escape_postgresql_string_literal(value: str, field: str = "string literal") -> str:
    """Escape a PostgreSQL standard-conforming string without changing its value."""
    if value is None:
        raise ValueError(f"{field} is null")
    if len(value) > IDENTIFIER_MAX_LENGTH:
        raise ValueError(f"{field} is too long (max {IDENTIFIER_MAX_LENGTH}): '{value[:50]}...'")
    value = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", " ", value)
    return value.replace("'", "''")
