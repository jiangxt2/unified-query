package com.portofino.unifiedquery.config

import com.portofino.unifiedquery.metadata.{DirectMetadataConfig, DirectOnly, MetadataInvalidConfigError, MetadataProviderException, MetadataResolverConfig, MetadataResolverFactory}
import org.scalatest.funsuite.AnyFunSuite

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.sql.{Connection, SQLException}
import java.util.Properties
import scala.collection.mutable.ArrayBuffer

class DorisFailoverSuite extends AnyFunSuite {
  private def config(host: String): DorisConfig =
    DorisConfig(host, "9030", "reader", "test-secret", "analytics")

  private def datasource(open: (String, Properties) => Connection): DorisFailoverDataSource =
    new DorisFailoverDataSource(config("fe-a,fe-b:9031,fe-c")) {
      override protected def connect(url: String, properties: Properties): Connection = open(url, properties)
    }

  test("Doris preserves the single-host path and resolves ordered FE ports and IPv6") {
    val single = config("fe-a")
    assert(DBConfigImplicits.toHikari(single).getDataSource == null)
    assert(single.jdbcUrl.startsWith("jdbc:mysql://fe-a:9030/analytics?"))
    assert(!single.jdbcUrl.contains("connectTimeout"))
    val multiple = config(" fe-a ,fe-b:9031,[::1],2001:db8::1 ")
    assert(multiple.jdbcUrl.startsWith(
      "jdbc:mysql://fe-a:9030,fe-b:9031,[::1]:9030,[2001:db8::1]:9030/analytics?"))
    assert(multiple.jdbcUrl.contains("connectTimeout=10000"))
    assert(multiple.jdbcUrl.contains("rewriteBatchedStatements=true"))
    val hikari = DBConfigImplicits.toHikari(multiple)
    assert(hikari.getDataSource.isInstanceOf[DorisFailoverDataSource])
    assert(hikari.getDataSourceProperties.getProperty("useInformationSchema") == "false")
  }

  Seq("fe-a,,fe-b", "fe-a:65536", "fe-a,[::1", "fe-a,reader:test-secret@fe-b")
    .zipWithIndex.foreach { case (host, index) =>
      test(s"Doris rejects malformed FE input $index") {
        val failure = intercept[IllegalArgumentException](config(host))
        assert(!failure.getMessage.contains("test-secret"))
      }
    }

  test("Doris metadata reports invalid configuration for malformed FE lists") {
    val failure = intercept[MetadataProviderException] {
      MetadataResolverFactory.newResolver(MetadataResolverConfig(
        DirectOnly, Some(DirectMetadataConfig("doris", "fe-a,,fe-b"))))
    }
    assert(failure.errorClass == MetadataInvalidConfigError)
  }

  test("New physical connections keep FE order and both credential overloads") {
    val connection = Proxy.newProxyInstance(getClass.getClassLoader, Array(classOf[Connection]),
      new InvocationHandler {
        override def invoke(instance: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = null
      }).asInstanceOf[Connection]
    val attempts = ArrayBuffer.empty[(String, Properties)]
    val ds = datasource { (url, props) =>
      attempts += url -> props
      if (url.startsWith("jdbc:mysql://fe-a:")) throw new SQLException("unavailable", "08S01")
      connection
    }
    assert(ds.getConnection eq connection)
    assert(ds.getConnection("explicit-user", "explicit-secret") eq connection)
    assert(attempts.map(_._1.takeWhile(_ != '?')).toSeq == Seq(
      "jdbc:mysql://fe-a:9030/analytics", "jdbc:mysql://fe-b:9031/analytics",
      "jdbc:mysql://fe-a:9030/analytics", "jdbc:mysql://fe-b:9031/analytics"))
    assert(attempts.take(2).forall(_._2.getProperty("password") == "test-secret"))
    assert(attempts.drop(2).forall(_._2.getProperty("password") == "explicit-secret"))
    assert(attempts.forall(_._2.getProperty("useInformationSchema") == "false"))
  }

  Seq(("08001", 0, 3), ("28000", 1045, 1), ("42000", 1044, 1), ("42000", 1049, 1))
    .foreach { case (state, code, count) =>
      test(s"Doris preserves $state/$code and tries at most $count FEs") {
        val errors = Seq.fill(3)(new SQLException("connection failed", state, code))
        var attempts = 0
        val ds = datasource { (_, _) =>
          val error = errors(attempts)
          attempts += 1
          throw error
        }
        assert(intercept[SQLException](ds.getConnection) eq errors(count - 1))
        assert(attempts == count)
      }
    }
}
