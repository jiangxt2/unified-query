package com.portofino.unifiedquery.submission

import java.util.{ArrayList, Collections, HashMap, List => JList, Map => JMap}
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext}
import scala.jdk.CollectionConverters._

/** Java view of a Kyuubi SQL session handle. */
final class KyuubiSqlSessionHandleJava private[submission] (
  private[submission] val delegate: KyuubiSqlSessionHandle
) {
  def this(sessionId: String, kyuubiInstance: String) =
    this(KyuubiSqlSessionHandle(sessionId, kyuubiInstance))

  def getSessionId: String = delegate.sessionId
  def getKyuubiInstance: String = delegate.kyuubiInstance
}

/** Java view of a Kyuubi SQL operation handle. */
final class KyuubiSqlOperationHandleJava private[submission] (
  private[submission] val delegate: KyuubiSqlOperationHandle
) {
  def this(sessionId: String, kyuubiInstance: String, operationId: String) =
    this(KyuubiSqlOperationHandle(
      KyuubiSqlSessionHandle(sessionId, kyuubiInstance),
      operationId))

  def getOperationId: String = delegate.operationId
  def getSession: KyuubiSqlSessionHandleJava = new KyuubiSqlSessionHandleJava(delegate.session)
}

/** Java view of one SQL result column. */
final class KyuubiSqlColumnJava private[submission] (private val delegate: KyuubiSqlColumn) {
  def getName: String = delegate.name
  def getDataType: String = delegate.dataType
  def getPosition: Int = delegate.position
  def getPrecision: Int = delegate.precision
  def getScale: Int = delegate.scale
  def getComment: String = delegate.comment.orNull
}

/** Java view of an operation status. */
final class KyuubiSqlOperationStatusJava private[submission] (
  private val delegate: KyuubiSqlOperationStatus
) {
  def getState: String = delegate.state
  def getStatement: String = delegate.statement.orNull
  def getDiagnostic: String = delegate.diagnostic.orNull
  def getCreateTime: java.lang.Long = delegate.createTime.map(Long.box).orNull
  def getStartTime: java.lang.Long = delegate.startTime.map(Long.box).orNull
  def getCompleteTime: java.lang.Long = delegate.completeTime.map(Long.box).orNull
  def isTerminal: Boolean = delegate.isTerminal
  def isSuccessful: Boolean = delegate.isSuccessful
}

/** Java view of a completed, pending, or failed SQL execution. */
final class KyuubiSqlExecutionResultJava private[submission] (
  private val delegate: KyuubiSqlExecutionResult
) {
  def getKind: String = delegate match {
    case _: KyuubiSqlCompleted => "COMPLETED"
    case _: KyuubiSqlPending => "PENDING"
    case _: KyuubiSqlFailed => "FAILED"
  }

  def getHandle: KyuubiSqlOperationHandleJava =
    new KyuubiSqlOperationHandleJava(delegate.handle)

  def getStatus: KyuubiSqlOperationStatusJava =
    new KyuubiSqlOperationStatusJava(delegate.status)

  def getColumns: JList[KyuubiSqlColumnJava] = delegate match {
    case completed: KyuubiSqlCompleted =>
      Collections.unmodifiableList(new ArrayList[KyuubiSqlColumnJava](
        completed.result.columns.map(new KyuubiSqlColumnJava(_)).asJava))
    case _ => Collections.emptyList[KyuubiSqlColumnJava]()
  }

  def getRows: JList[JList[Object]] = delegate match {
    case completed: KyuubiSqlCompleted =>
      val rows = completed.result.rows.map { row =>
        val values = row.map(toJavaValue).asJava
        Collections.unmodifiableList(new ArrayList[Object](values))
      }
      Collections.unmodifiableList(new ArrayList[JList[Object]](rows.asJava))
    case _ => Collections.emptyList[JList[Object]]()
  }

  private def toJavaValue(value: Any): Object = value match {
    case null => null
    case number: BigDecimal => number.bigDecimal
    case number: BigInt => number.bigInteger
    case sequence: Seq[_] =>
      Collections.unmodifiableList(new ArrayList[Object](
        sequence.map(toJavaValue).asJava))
    case map: Map[_, _] =>
      val result = new HashMap[String, Object]()
      map.foreach { case (key, item) => result.put(String.valueOf(key), toJavaValue(item)) }
      Collections.unmodifiableMap(result)
    case reference: AnyRef => reference
    case other => other.asInstanceOf[AnyRef]
  }
}

/** Synchronous Java facade delegating HTTP, JSON, and SQL lifecycle to Scala. */
final class KyuubiSqlSessionClientJava private (
  private val delegate: KyuubiSqlSessionClient,
  private val requestTimeoutSeconds: Int
) {
  private implicit val ec: ExecutionContext = ExecutionContext.global

  def this(serverUri: String) =
    this(new KyuubiSqlSessionClient(KyuubiConfig(serverUri)), 30)

  def this(serverUri: String, username: String, password: String, requestTimeoutSeconds: Int) =
    this(
      new KyuubiSqlSessionClient(KyuubiConfig(
        serverUri,
        username,
        password,
        requestTimeoutSeconds)),
      requestTimeoutSeconds)

  def openSession(configs: JMap[String, String]): KyuubiSqlSessionHandleJava = {
    val scalaConfigs = Option(configs).map(_.asScala.toMap).getOrElse(Map.empty[String, String])
    new KyuubiSqlSessionHandleJava(await(
      delegate.openSession(scalaConfigs),
      requestTimeoutSeconds.toLong + 5L))
  }

  def openSession(): KyuubiSqlSessionHandleJava =
    openSession(null)

  def executeSql(
    session: KyuubiSqlSessionHandleJava,
    statement: String
  ): KyuubiSqlExecutionResultJava =
    executeSql(session, statement, 300)

  def executeSql(
    session: KyuubiSqlSessionHandleJava,
    statement: String,
    syncWaitTimeoutSeconds: Int
  ): KyuubiSqlExecutionResultJava = {
    require(session != null, "Kyuubi session handle must not be null")
    val waitSeconds = syncWaitTimeoutSeconds.toLong + requestTimeoutSeconds.toLong * 2L + 5L
    new KyuubiSqlExecutionResultJava(await(
      delegate.executeSql(session.delegate, statement, syncWaitTimeoutSeconds),
      waitSeconds))
  }

  def getOperationStatus(handle: KyuubiSqlOperationHandleJava): KyuubiSqlOperationStatusJava = {
    require(handle != null, "Kyuubi operation handle must not be null")
    new KyuubiSqlOperationStatusJava(await(
      delegate.getOperationStatus(handle.delegate),
      requestTimeoutSeconds.toLong + 5L))
  }

  def getResult(
    handle: KyuubiSqlOperationHandleJava,
    syncWaitTimeoutSeconds: Int
  ): KyuubiSqlExecutionResultJava = {
    require(handle != null, "Kyuubi operation handle must not be null")
    val waitSeconds = syncWaitTimeoutSeconds.toLong + requestTimeoutSeconds.toLong * 2L + 5L
    new KyuubiSqlExecutionResultJava(await(
      delegate.getResult(handle.delegate, syncWaitTimeoutSeconds),
      waitSeconds))
  }

  def getResult(handle: KyuubiSqlOperationHandleJava): KyuubiSqlExecutionResultJava =
    getResult(handle, 300)

  def closeOperation(handle: KyuubiSqlOperationHandleJava): Unit = {
    require(handle != null, "Kyuubi operation handle must not be null")
    await(delegate.closeOperation(handle.delegate), requestTimeoutSeconds.toLong + 5L)
  }

  def closeSession(session: KyuubiSqlSessionHandleJava): Unit = {
    require(session != null, "Kyuubi session handle must not be null")
    await(delegate.closeSession(session.delegate), requestTimeoutSeconds.toLong + 5L)
  }

  private def await[T](future: scala.concurrent.Future[T], timeoutSeconds: Long): T =
    Await.result(future, timeoutSeconds.seconds)
}
