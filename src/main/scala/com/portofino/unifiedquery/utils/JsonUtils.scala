package com.portofino.unifiedquery.utils

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule

/**
 * Shared Jackson-based JSON helpers.
 *
 * Provides a compact formatter that keeps simple objects on one line while
 * placing each array / complex-object element on its own line.
 */
object JsonUtils {

  /** Shared, thread-safe ObjectMapper configured for Scala collections. */
  val mapper: ObjectMapper = new ObjectMapper().registerModule(DefaultScalaModule)

  /**
   * Custom compact JSON formatting:
   * - Simple objects (all primitive values) on one line
   * - Array elements each on their own line
   * - Complex objects use line breaks and indentation
   *
   * The structure (commas, line breaks, indentation) is built manually, but
   * every key and primitive value is serialized by Jackson so escaping is
   * handled correctly.
   */
  def toJson(data: Any, indent: Int = 0): String = {
    val pad = "  " * indent
    val padInner = "  " * (indent + 1)
    data match {
      case m: Map[_, _] =>
        if (m.isEmpty) return "{}"
        val allSimple = m.values.forall(v => !v.isInstanceOf[Map[_, _]] && !v.isInstanceOf[Seq[_]])
        if (allSimple) {
          val items = m.map { case (k, v) =>
            s"${mapper.writeValueAsString(k.toString)}: ${mapper.writeValueAsString(v)}"
          }.mkString(", ")
          s"{$items}"
        } else {
          val items = m.map { case (k, v) =>
            s"$padInner${mapper.writeValueAsString(k.toString)}: ${toJson(v, indent + 1)}"
          }.mkString(",\n")
          s"{\n$items\n$pad}"
        }
      case s: Seq[_] =>
        if (s.isEmpty) return "[]"
        val items = s.map(v => s"$padInner${toJson(v, indent + 1)}").mkString(",\n")
        s"[\n$items\n$pad]"
      case other => mapper.writeValueAsString(other)
    }
  }
}
