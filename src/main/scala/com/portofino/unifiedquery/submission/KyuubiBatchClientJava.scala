package com.portofino.unifiedquery.submission

import java.util.{ArrayList, Collections, List => JList, Map => JMap}

import scala.concurrent.duration.{Duration, SECONDS}
import scala.concurrent.{Await, ExecutionContext}
import scala.jdk.CollectionConverters._

/** Java DTO for a Kyuubi Batch response. Optional values are exposed as null. */
final class KyuubiBatchJava private[submission] (private val delegate: KyuubiBatch) {
  def getId: String = delegate.id
  def getUser: String = delegate.user.orNull
  def getBatchType: String = delegate.batchType.orNull
  def getName: String = delegate.name.orNull
  def getAppStartTime: java.lang.Long = delegate.appStartTime.map(Long.box).orNull
  def getAppId: String = delegate.appId.orNull
  def getAppUrl: String = delegate.appUrl.orNull
  def getAppState: String = delegate.appState.orNull
  def getAppDiagnostic: String = delegate.appDiagnostic.orNull
  def getKyuubiInstance: String = delegate.kyuubiInstance.orNull
  def getState: String = delegate.state.orNull
  def getCreateTime: java.lang.Long = delegate.createTime.map(Long.box).orNull
  def getEndTime: java.lang.Long = delegate.endTime.map(Long.box).orNull
}

/** Java DTO for Kyuubi local log lines. */
final class KyuubiBatchLogJava private[submission] (private val delegate: KyuubiBatchLog) {
  def getLogRowSet: JList[String] =
    Collections.unmodifiableList(new ArrayList[String](delegate.logRowSet.asJava))

  def getRowCount: Int = delegate.rowCount
}

/** Java DTO for a Kyuubi cancellation response. */
final class KyuubiCancelResultJava private[submission] (private val delegate: KyuubiCancelResult) {
  def isSuccess: Boolean = delegate.success
  def getMsg: String = delegate.msg.orNull
}

/** Java-friendly synchronous facade delegating all behavior to the Scala client. */
final class KyuubiBatchClientJava private (
  private val delegate: KyuubiBatchClient,
  private val timeoutSeconds: Int
) {
  private implicit val ec: ExecutionContext = ExecutionContext.global

  def this(serverUri: String) =
    this(new KyuubiBatchClient(KyuubiConfig(serverUri)), 30)

  def this(serverUri: String, username: String, password: String, timeoutSeconds: Int) =
    this(new KyuubiBatchClient(KyuubiConfig(serverUri, username, password, timeoutSeconds)), timeoutSeconds)

  def submit(
    resource: String,
    className: String,
    name: String,
    conf: JMap[String, String],
    args: JList[String]
  ): KyuubiBatchJava =
    new KyuubiBatchJava(await(delegate.submit(KyuubiBatchRequest(
      resource,
      className,
      Option(name).getOrElse(""),
      Option(conf).map(_.asScala.toMap).getOrElse(Map.empty),
      Option(args).map(_.asScala.toSeq).getOrElse(Seq.empty)))))

  def getBatch(batchId: String): KyuubiBatchJava =
    new KyuubiBatchJava(await(delegate.getBatch(batchId)))

  def getLocalLog(batchId: String, from: Int, size: Int): KyuubiBatchLogJava =
    new KyuubiBatchLogJava(await(delegate.getLocalLog(batchId, from, size)))

  def cancel(batchId: String): KyuubiCancelResultJava =
    new KyuubiCancelResultJava(await(delegate.cancel(batchId)))

  private def await[T](future: scala.concurrent.Future[T]): T =
    Await.result(future, Duration(timeoutSeconds.toLong, SECONDS))
}
