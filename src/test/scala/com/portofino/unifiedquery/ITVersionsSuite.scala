package com.portofino.unifiedquery

import org.scalatest.funsuite.AnyFunSuite

import java.nio.charset.StandardCharsets
import java.nio.file.Files

class ITVersionsSuite extends AnyFunSuite {
  test("repository manifest contains the exact required component versions") {
    val versions = ITVersions.getInstance()
    assert(Map(
      "gravitino" -> versions.version("gravitino"),
      "doris" -> versions.version("doris"),
      "doris_4_0" -> versions.version("doris_4_0"),
      "clickhouse" -> versions.version("clickhouse"),
      "clickhouse_legacy" -> versions.version("clickhouse_legacy"),
      "clickhouse_24_8" -> versions.version("clickhouse_24_8"),
      "clickhouse_estimates" -> versions.version("clickhouse_estimates"),
      "clickhouse_26_8" -> versions.version("clickhouse_26_8"),
      "mysql" -> versions.version("mysql"),
      "postgresql" -> versions.version("postgresql"),
      "hive" -> versions.version("hive"),
      "ldap" -> versions.version("ldap")
    ) == Map(
      "gravitino" -> "1.3.1",
      "doris" -> "3.0.6.2",
      "doris_4_0" -> "4.0.6",
      "clickhouse" -> "23.3.22.3",
      "clickhouse_legacy" -> "23.3.22.3",
      "clickhouse_24_8" -> "24.8.14.39",
      "clickhouse_estimates" -> "25.3.2.39",
      "clickhouse_26_8" -> "26.8.1.2041",
      "mysql" -> "8.4.10",
      "postgresql" -> "16.14",
      "hive" -> "4.2.0",
      "ldap" -> "2.4.57"))
    Seq("clickhouse", "clickhouse_legacy", "clickhouse_24_8", "clickhouse_estimates", "clickhouse_26_8").foreach { component =>
      assert(versions.image(component) == s"clickhouse/clickhouse-server:${versions.version(component)}")
    }
    for (component <- Seq("doris", "doris_4_0"); role <- Seq("fe", "be")) {
      assert(versions.image(component, role) == s"apache/doris:$role-${versions.version(component)}")
    }
  }

  test("Doris integration selects a pinned component and matches exact runtime versions") {
    assert(ITVersions.dorisComponent(null) == "doris")
    assert(ITVersions.dorisComponent("") == "doris")
    assert(ITVersions.dorisComponent("doris") == "doris")
    assert(ITVersions.dorisComponent("doris_4_0") == "doris_4_0")
    intercept[IllegalArgumentException](ITVersions.dorisComponent("clickhouse"))
    assert(ITVersions.matchesDorisVersion("doris-4.0.6-rc02", "4.0.6"))
    assert(!ITVersions.matchesDorisVersion("doris-4.0.60", "4.0.6"))
    assert(!ITVersions.matchesDorisVersion("doris-3.0.6.2", "3.0.6"))
  }

  test("manifest loader fails fast for incomplete or floating versions") {
    val directory = Files.createTempDirectory("uq-it-versions-")
    Files.write(
      directory.resolve("it-versions.json"),
      """{"mysql":{"version":"8","image":"mysql:8"}}""".getBytes(StandardCharsets.UTF_8))

    val error = intercept[IllegalStateException] {
      ITVersions.load(directory)
    }
    assert(error.getMessage.contains("Missing component"))
  }
}
