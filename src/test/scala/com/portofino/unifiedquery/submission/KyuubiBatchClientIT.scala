package com.portofino.unifiedquery.submission

import com.portofino.unifiedquery.utils.JsonUtils
import org.scalatest.BeforeAndAfterAll
import org.scalatest.DoNotDiscover
import org.scalatest.Tag
import org.scalatest.funsuite.AnyFunSuite

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext}
import scala.jdk.CollectionConverters._

/** Real Kyuubi Batch REST tests using the pinned image or an explicit endpoint override. */
@DoNotDiscover
class KyuubiBatchClientIT extends AnyFunSuite with BeforeAndAfterAll {
  private implicit val ec: ExecutionContext = ExecutionContext.global
  private val terminalStates = Set("FINISHED", "ERROR", "CANCELED")
  private val sparkExamplesResource =
    "local:///opt/spark/examples/jars/spark-examples_2.12-3.5.8.jar"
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

  test("real Kyuubi success exposes status, application ID, and local log", Tag("integration")) {
    val client = newClient()
    val submitted = Await.result(client.submit(request("SUCCESS")), operationTimeout)
    assert(submitted.id.nonEmpty)

    val completed = waitForTerminal(client, submitted.id)
    assert(completed.state.contains("FINISHED"))
    assert(completed.appId.forall(_.nonEmpty))
    assert(completed.appState.forall(value => Set("SUCCEEDED", "FINISHED", "NOT_FOUND").contains(value)))

    val log = Await.result(client.getLocalLog(submitted.id), operationTimeout)
    assert(log.rowCount >= log.logRowSet.size)
  }

  test("real Kyuubi failure exposes a non-success state and diagnostic", Tag("integration")) {
    val client = newClient()
    val submitted = Await.result(client.submit(request("FAILURE")), operationTimeout)
    val completed = waitForTerminal(client, submitted.id)

    assert(completed.state.contains("ERROR"))
    val log = Await.result(client.getLocalLog(submitted.id), operationTimeout)
    assert(log.logRowSet.nonEmpty)
  }

  test("real Kyuubi cancellation reaches a canceled terminal state", Tag("integration")) {
    val client = newClient()
    val submitted = Await.result(client.submit(request("CANCEL")), operationTimeout)
    val canceled = Await.result(client.cancel(submitted.id), operationTimeout)

    assert(canceled.success)
    assert(waitForTerminal(client, submitted.id).state.contains("CANCELED"))
  }

  test("real Kyuubi HTTP rejection propagates", Tag("integration")) {
    val client = newClient()
    val rejected = intercept[KyuubiHttpException](Await.result(
      client.getBatch(unknownBatchId), operationTimeout))
    assert(rejected.statusCode == 404)
  }

  private def newClient(): KyuubiBatchClient = {
    val username = sys.env.getOrElse("UQ_KYUUBI_USERNAME", "")
    val password = sys.env.getOrElse("UQ_KYUUBI_PASSWORD", "")
    val timeout = sys.env.get("UQ_KYUUBI_REQUEST_TIMEOUT_SECONDS").map(_.toInt).getOrElse(30)
    new KyuubiBatchClient(
      KyuubiConfig(kyuubiUri, Option(username).filter(_.nonEmpty), Option(password), timeout))
  }

  private def request(prefix: String): KyuubiBatchRequest =
    KyuubiBatchRequest(
      resource = optional(s"UQ_KYUUBI_${prefix}_RESOURCE").getOrElse(sparkExamplesResource),
      className = optional(s"UQ_KYUUBI_${prefix}_CLASS").getOrElse(defaultClass(prefix)),
      name = sys.env.getOrElse(s"UQ_KYUUBI_${prefix}_NAME", s"unified-query-${prefix.toLowerCase}"),
      conf = readStringMap("UQ_KYUUBI_CONF_JSON"),
      args = readStringSeq(
        s"UQ_KYUUBI_${prefix}_ARGS_JSON", "UQ_KYUUBI_ARGS_JSON", defaultArgs(prefix)))

  private def defaultClass(prefix: String): String =
    if (prefix == "FAILURE") "org.apache.spark.examples.DoesNotExist"
    else "org.apache.spark.examples.SparkPi"

  private def defaultArgs(prefix: String): Seq[String] =
    if (prefix == "SUCCESS") Seq("1")
    else if (prefix == "CANCEL") Seq("1000")
    else Seq.empty

  private def unknownBatchId: String =
    optional("UQ_KYUUBI_UNKNOWN_BATCH_ID")
      .getOrElse("uq-unknown-" + java.util.UUID.randomUUID().toString.replace("-", ""))

  private def waitForTerminal(client: KyuubiBatchClient, batchId: String): KyuubiBatch = {
    val timeoutSeconds = sys.env.get("UQ_KYUUBI_IT_TIMEOUT_SECONDS").map(_.toLong).getOrElse(300L)
    val deadline = System.nanoTime() + timeoutSeconds.seconds.toNanos
    var latest = Await.result(client.getBatch(batchId), operationTimeout)
    while (!latest.state.exists(terminalStates.contains) && System.nanoTime() < deadline) {
      Thread.sleep(2000L)
      latest = Await.result(client.getBatch(batchId), operationTimeout)
    }
    assert(latest.state.exists(terminalStates.contains),
      s"Kyuubi batch $batchId did not finish within ${timeoutSeconds}s")
    latest
  }

  private def operationTimeout: FiniteDuration =
    sys.env.get("UQ_KYUUBI_REQUEST_TIMEOUT_SECONDS").map(_.toLong.seconds).getOrElse(30.seconds)

  private def optional(name: String): Option[String] =
    sys.env.get(name).map(_.trim).filter(_.nonEmpty)

  private def readStringMap(name: String): Map[String, String] = {
    val root = JsonUtils.mapper.readTree(sys.env.getOrElse(name, "{}"))
    if (!root.isObject) fail(s"$name must be a JSON object")
    root.fields().asScala.map { entry =>
      if (!entry.getValue.isTextual) fail(s"$name must contain only string values")
      entry.getKey -> entry.getValue.asText()
    }.toMap
  }

  private def readStringSeq(
    primaryName: String,
    fallbackName: String,
    default: Seq[String]
  ): Seq[String] = {
    val defaultJson = JsonUtils.mapper.writeValueAsString(default.asJava)
    val root = JsonUtils.mapper.readTree(
      sys.env.get(primaryName).orElse(sys.env.get(fallbackName)).getOrElse(defaultJson))
    if (!root.isArray || !root.elements().asScala.forall(_.isTextual))
      fail(s"$primaryName/$fallbackName must be a JSON array of strings")
    root.elements().asScala.map(_.asText()).toSeq
  }
}
