package com.portofino.unifiedquery.submission

import org.scalatest.BeforeAndAfterAll
import org.scalatest.DoNotDiscover
import org.scalatest.Tag
import org.scalatest.funsuite.AnyFunSuite

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext}

/** Real Kyuubi Spark SQL Session IT using the pinned image or an explicit endpoint override. */
@DoNotDiscover
class KyuubiSqlSessionClientIT extends AnyFunSuite with BeforeAndAfterAll {
  private implicit val ec: ExecutionContext = ExecutionContext.global
  private var kyuubiEnvironment: KyuubiDockerEnvironment = _
  private var kyuubiUri: String = _

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    kyuubiEnvironment = new KyuubiDockerEnvironment()
    kyuubiUri = kyuubiEnvironment.start()
  }

  override protected def afterAll(): Unit = {
    try {
      if (kyuubiEnvironment != null) kyuubiEnvironment.close()
    } finally {
      super.afterAll()
    }
  }

  test("real Kyuubi Spark SQL returns SELECT rows and retains an operation handle", Tag("integration")) {
    val client = newClient()
    val session = Await.result(client.openSession(Map("kyuubi.session.engine.type" -> "SPARK_SQL")), requestTimeout)
    try {
      val firstAttempt = Await.result(
        client.executeSql(session, "SELECT 1 AS value", waitTimeoutSeconds),
        waitTimeout)
      val completed = firstAttempt match {
        case value: KyuubiSqlCompleted => value
        case pending: KyuubiSqlPending =>
          Await.result(client.getResult(pending.handle, waitTimeoutSeconds), waitTimeout) match {
            case value: KyuubiSqlCompleted => value
            case other => fail("SELECT 1 did not complete: " + other.status.state)
          }
        case failed: KyuubiSqlFailed =>
          fail("SELECT 1 failed: " + failed.status.diagnostic.getOrElse(failed.status.state))
      }
      assert(completed.result.columns.map(_.name) == Seq("value"))
      assert(completed.result.rows == Seq(Seq(1L)))
      assert(completed.handle.session == session)
    } finally {
      Await.result(client.closeSession(session), requestTimeout)
    }
  }

  test("real Kyuubi SQL error is a terminal failure with an operation handle") {
    val client = newClient()
    val session = Await.result(client.openSession(Map("kyuubi.session.engine.type" -> "SPARK_SQL")), requestTimeout)
    try {
      val result = Await.result(
        client.executeSql(session, "SELECT * FROM __uq_missing_table_for_it__", waitTimeoutSeconds),
        waitTimeout)
      assert(result.isInstanceOf[KyuubiSqlFailed])
      assert(result.handle.operationId.nonEmpty)
      assert(result.status.isTerminal)
      assert(!result.status.isSuccessful)
      assert(result.status.diagnostic.exists(_.nonEmpty))
    } finally {
      Await.result(client.closeSession(session), requestTimeout)
    }
  }

  test("real Kyuubi DDL returns a completed operation") {
    val client = newClient()
    val session = Await.result(client.openSession(Map("kyuubi.session.engine.type" -> "SPARK_SQL")), requestTimeout)
    try {
      val viewName = "uq_sql_session_it_" + java.util.UUID.randomUUID().toString.replace("-", "")
      val result = Await.result(
        client.executeSql(
          session,
          "CREATE TEMPORARY VIEW " + viewName + " AS SELECT 1 AS value",
          waitTimeoutSeconds),
        waitTimeout)
      val completed = result match {
        case value: KyuubiSqlCompleted => value
        case pending: KyuubiSqlPending =>
          Await.result(client.getResult(pending.handle, waitTimeoutSeconds), waitTimeout) match {
            case value: KyuubiSqlCompleted => value
            case other => fail("DDL did not complete: " + other.status.state)
          }
        case failed: KyuubiSqlFailed =>
          fail("DDL failed: " + failed.status.diagnostic.getOrElse(failed.status.state))
      }
      assert(completed.status.isSuccessful)
      assert(completed.handle.operationId.nonEmpty)
    } finally {
      Await.result(client.closeSession(session), requestTimeout)
    }
  }

  test("real Kyuubi zero-row SELECT preserves schema without rows") {
    val client = newClient()
    val session = Await.result(client.openSession(Map("kyuubi.session.engine.type" -> "SPARK_SQL")), requestTimeout)
    try {
      val result = Await.result(
        client.executeSql(
          session,
          "SELECT 1 AS value WHERE 1 = 0",
          waitTimeoutSeconds),
        waitTimeout)
      val completed = result match {
        case value: KyuubiSqlCompleted => value
        case pending: KyuubiSqlPending =>
          Await.result(client.getResult(pending.handle, waitTimeoutSeconds), waitTimeout) match {
            case value: KyuubiSqlCompleted => value
            case other => fail("zero-row SELECT did not complete: " + other.status.state)
          }
        case failed: KyuubiSqlFailed =>
          fail("zero-row SELECT failed: " + failed.status.diagnostic.getOrElse(failed.status.state))
      }
      assert(completed.result.columns.map(_.name) == Seq("value"))
      assert(completed.result.rows.isEmpty)
    } finally {
      Await.result(client.closeSession(session), requestTimeout)
    }
  }

  test("real Kyuubi executes split DROP CREATE INSERT SELECT in one session") {
    val client = newClient()
    val session = Await.result(client.openSession(Map("kyuubi.session.engine.type" -> "SPARK_SQL")), requestTimeout)
    val tableName = "uq_sql_session_it_chain_" + java.util.UUID.randomUUID().toString.replace("-", "")

    def executeCompleted(statement: String): KyuubiSqlCompleted = {
      val outcome = Await.result(client.executeSql(session, statement, waitTimeoutSeconds), waitTimeout)
      outcome match {
        case completed: KyuubiSqlCompleted => completed
        case pending: KyuubiSqlPending =>
          Await.result(client.getResult(pending.handle, waitTimeoutSeconds), waitTimeout) match {
            case completed: KyuubiSqlCompleted => completed
            case other => fail("SQL did not complete: " + other.status.state)
          }
        case failed: KyuubiSqlFailed =>
          fail("SQL failed: " + failed.status.diagnostic.getOrElse(failed.status.state))
      }
    }

    try {
      val statements = Seq(
        "DROP TABLE IF EXISTS " + tableName,
        "CREATE TABLE " + tableName + " (id INT, label STRING) USING PARQUET",
        "INSERT INTO " + tableName + " VALUES (1, 'first'), (2, 'second')")
      statements.foreach { statement =>
        val completed = executeCompleted(statement)
        assert(completed.status.isSuccessful)
        Await.result(client.closeOperation(completed.handle), requestTimeout)
      }

      val selected = executeCompleted(
        "SELECT id, label FROM " + tableName + " ORDER BY id")
      assert(selected.result.columns.map(_.name) == Seq("id", "label"))
      assert(selected.result.rows == Seq(Seq(1L, "first"), Seq(2L, "second")))
      Await.result(client.closeOperation(selected.handle), requestTimeout)
    } finally {
      try {
        val cleanup = executeCompleted("DROP TABLE IF EXISTS " + tableName)
        Await.result(client.closeOperation(cleanup.handle), requestTimeout)
      }
      finally Await.result(client.closeSession(session), requestTimeout)
    }
  }

  private def newClient(): KyuubiSqlSessionClient = {
    val username = sys.env.getOrElse("UQ_KYUUBI_USERNAME", "")
    val password = sys.env.getOrElse("UQ_KYUUBI_PASSWORD", "")
    val timeout = sys.env.get("UQ_KYUUBI_REQUEST_TIMEOUT_SECONDS").map(_.toInt).getOrElse(30)
    new KyuubiSqlSessionClient(
      KyuubiConfig(kyuubiUri, Option(username).filter(_.nonEmpty), Option(password), timeout))
  }

  private def waitTimeoutSeconds: Int =
    sys.env.get("UQ_KYUUBI_SQL_IT_WAIT_SECONDS").map(_.toInt).getOrElse(300)

  private def waitTimeout: FiniteDuration =
    (waitTimeoutSeconds.toLong + sys.env.get("UQ_KYUUBI_REQUEST_TIMEOUT_SECONDS").map(_.toLong * 2L)
      .getOrElse(60L) + 5L).seconds

  private def requestTimeout: FiniteDuration =
    sys.env.get("UQ_KYUUBI_REQUEST_TIMEOUT_SECONDS").map(_.toLong.seconds).getOrElse(30.seconds)

}
