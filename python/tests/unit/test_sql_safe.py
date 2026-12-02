"""Pure sql_safe.py unit tests without a database connection."""
import pytest

from unified_query.core.sql_safe import (
    disable_identifier_validation,
    enable_identifier_validation,
    escape_postgresql_string_literal,
    escape_sql_string_literal,
    is_identifier_validation_enabled,
    qualify_database_table,
    validate_identifier,
    validate_qualified_name,
    validate_sql_type,
)


class TestIdentifierValidationToggle:

    def test_toggle_enable_disable(self):
        enable_identifier_validation()
        assert is_identifier_validation_enabled() is True
        disable_identifier_validation()
        assert is_identifier_validation_enabled() is False
        # Restore the default.
        enable_identifier_validation()


class TestValidateIdentifier:

    def test_valid_identifiers(self):
        assert validate_identifier("test_table", "table") == "test_table"
        assert validate_identifier("id", "column") == "id"
        assert validate_identifier("Test_123", "name") == "Test_123"
        assert validate_identifier("_internal", "field") == "_internal"

    def test_invalid_identifiers(self):
        with pytest.raises(ValueError):
            validate_identifier("1table", "table")
        with pytest.raises(ValueError):
            validate_identifier("table;DROP", "table")
        with pytest.raises(ValueError):
            validate_identifier("", "table")
        with pytest.raises(ValueError):
            validate_identifier(" table", "table")
        with pytest.raises(ValueError):
            validate_identifier(None, "table")


class TestValidateSqlType:

    def test_valid_types(self):
        assert validate_sql_type("UInt32") == "UInt32"
        assert validate_sql_type("VARCHAR(100)") == "VARCHAR(100)"
        assert validate_sql_type("Decimal(10, 2)") == "Decimal(10, 2)"

    def test_invalid_types(self):
        # Contains prohibited characters such as semicolons.
        with pytest.raises(ValueError):
            validate_sql_type("UInt32;SELECT 1")
        # Contains SQL comment markers.
        with pytest.raises(ValueError):
            validate_sql_type("INT--comment")
        with pytest.raises(ValueError):
            validate_sql_type("INT/*comment")
        with pytest.raises(ValueError):
            validate_sql_type("")


class TestValidateQualifiedName:

    def test_valid_qualified_names(self):
        assert validate_qualified_name("db.table", "name") == "db.table"
        assert validate_qualified_name("table", "name") == "table"

    def test_too_many_parts(self):
        with pytest.raises(ValueError):
            validate_qualified_name("db.table.col", "name", max_parts=2)

    def test_empty_segment(self):
        with pytest.raises(ValueError):
            validate_qualified_name("db..table", "name")


class TestQualifyDatabaseTable:

    def test_qualify(self):
        assert qualify_database_table("test", "users") == "test.users"


class TestEscapeSqlStringLiteral:

    def test_escape_single_quote(self):
        assert escape_sql_string_literal("hello'world", "val") == "hello''world"

    def test_no_special_chars(self):
        assert escape_sql_string_literal("hello", "val") == "hello"

    def test_null_raises(self):
        with pytest.raises(ValueError):
            escape_sql_string_literal(None, "val")

    def test_postgresql_escape_preserves_value_except_quotes(self):
        assert escape_postgresql_string_literal("  path\\owner's  ", "val") == "  path\\owner''s  "
