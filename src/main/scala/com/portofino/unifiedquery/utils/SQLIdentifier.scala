package com.portofino.unifiedquery.utils

/**
 * Utility helpers for validating SQL identifiers (database/table names).
 * Uses a strict allowlist to prevent SQL injection via identifier interpolation.
 */
object SQLIdentifier {

  @volatile private var _validationEnabled: Boolean = true

  def isValidationEnabled: Boolean = _validationEnabled
  def enableValidation(): Unit = { _validationEnabled = true }
  def disableValidation(): Unit = { _validationEnabled = false }

  private val MaxLength = 128
  private val IdentifierRegex = "^[A-Za-z_][A-Za-z0-9_]*$".r
  private val SqlTypeRegex = "^[A-Za-z0-9_][A-Za-z0-9_(),\\s]*$".r

  def validateIdentifier(value: String, field: String): String = {
    if (!_validationEnabled) return value
    if (value == null)
      throw new IllegalArgumentException(s"$field is null")
    if (value.trim != value)
      throw new IllegalArgumentException(s"$field must not contain leading/trailing whitespace: '$value'")
    if (value.isEmpty)
      throw new IllegalArgumentException(s"$field is empty")
    if (value.length > MaxLength)
      throw new IllegalArgumentException(s"$field is too long (max $MaxLength): '$value'")

    value match {
      case IdentifierRegex() => value
      case _ =>
        throw new IllegalArgumentException(
          s"Invalid $field: '$value'. Only [A-Za-z_][A-Za-z0-9_]* up to $MaxLength chars are allowed."
        )
    }
  }

  /**
   * Validate a SQL data type string such as UInt32, Decimal(10, 2) or Array(Nullable(Int32)).
   * This is intentionally more permissive than identifier validation to allow type parameters.
   */
  def validateSqlType(value: String, field: String = "data type"): String = {
    if (value == null)
      throw new IllegalArgumentException(s"$field is null")
    val trimmed = value.trim
    if (trimmed.isEmpty)
      throw new IllegalArgumentException(s"$field is empty")
    if (trimmed.length > MaxLength)
      throw new IllegalArgumentException(s"$field is too long (max $MaxLength): '$trimmed'")
    if (trimmed.contains(";") || trimmed.contains("--") || trimmed.contains("/*") || trimmed.contains("*/"))
      throw new IllegalArgumentException(s"Invalid $field: '$trimmed'. Contains forbidden SQL token")

    trimmed match {
      case SqlTypeRegex() => trimmed
      case _ =>
        throw new IllegalArgumentException(
          s"Invalid $field: '$trimmed'. Only letters, digits, underscores, parentheses, commas and spaces are allowed."
        )
    }
  }

  def validateQualifiedName(value: String, field: String, maxParts: Int = 2): String = {
    if (!_validationEnabled) return value
    if (value == null)
      throw new IllegalArgumentException(s"$field is null")
    if (value.trim != value)
      throw new IllegalArgumentException(s"$field must not contain leading/trailing whitespace: '$value'")

    val parts = value.split("\\.", -1)
    if (parts.isEmpty || parts.length > maxParts)
      throw new IllegalArgumentException(
        s"Invalid $field: '$value'. Expected 1 to $maxParts identifiers separated by '.'"
      )
    if (parts.exists(_.isEmpty))
      throw new IllegalArgumentException(s"Invalid $field: '$value'. Empty identifier segment found")

    parts.foreach(part => validateIdentifier(part, s"$field segment"))
    value
  }

}
