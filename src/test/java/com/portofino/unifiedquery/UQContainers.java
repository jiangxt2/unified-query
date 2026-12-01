package com.portofino.unifiedquery;

import static org.awaitility.Awaitility.await;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * Singleton container manager for unified-query integration tests.
 * <p>
 * Manages six Docker containers (Doris FE/BE, ClickHouse, MySQL, PostgreSQL, Gravitino)
 * using Testcontainers,
 * with dynamic port allocation and automatic lifecycle management.
 * Starts each container with an engine-specific readiness check.
 * <p>
 * Usage:
 * <pre>{@code
 *   UQContainers uq = UQContainers.getInstance();
 *   uq.start();
 *   int dorisPort = uq.getDorisPort();
 *   // ... run tests ...
 *   uq.close();
 * }</pre>
 * <p>
 * Reference: Apache Gravitino {@code ContainerSuite.java}
 */
public class UQContainers implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(UQContainers.class);

  private static final ITVersions VERSIONS = ITVersions.getInstance();
  private static final String DORIS_COMPONENT =
      ITVersions.dorisComponent(System.getenv("UQ_DORIS_IT_COMPONENT"));
  private static final String DORIS_VERSION = VERSIONS.version(DORIS_COMPONENT);
  private static final String DORIS_FE_IMAGE = VERSIONS.image(DORIS_COMPONENT, "fe");
  private static final String DORIS_BE_IMAGE = VERSIONS.image(DORIS_COMPONENT, "be");
  private static final String CLICKHOUSE_IMAGE = VERSIONS.image("clickhouse");
  private static final String MYSQL_IMAGE = VERSIONS.image("mysql");
  private static final String POSTGRESQL_IMAGE = VERSIONS.image("postgresql");
  private static final String GRAVITINO_IMAGE = VERSIONS.image("gravitino");

  // ── Internal container ports ──
  private static final int DORIS_MYSQL_PORT = 9030;
  private static final int DORIS_BE_HTTP_PORT = 8040;
  private static final int DORIS_BE_HEARTBEAT_PORT = 9050;
  private static final int CLICKHOUSE_HTTP_PORT = 8123;
  // ClickHouse native TCP port (HTTP 8123 / native 9000 / MySQL 9004).
  private static final int CLICKHOUSE_NATIVE_PORT = 9000;
  private static final int MYSQL_PORT = 3306;
  private static final int POSTGRESQL_PORT = 5432;
  private static final int GRAVITINO_API_PORT = 8090;

  // ── Public credentials (shared with BaseIT / ConnectionPoolIT) ──
  public static final String DORIS_USER = "root";
  public static final String DORIS_PASSWORD = "";
  public static final String DORIS_DATABASE = "test";
  public static final String CLICKHOUSE_USER = "default";
  public static final String CLICKHOUSE_PASSWORD = "clickhouse";
  public static final String MYSQL_USER = "unified_query";
  public static final String MYSQL_PASSWORD = "unified-query-mysql-it";
  public static final String MYSQL_DATABASE = "unified_query_test";
  public static final String POSTGRESQL_USER = "unified_query";
  public static final String POSTGRESQL_PASSWORD = "unified-query-postgresql-it";
  public static final String POSTGRESQL_DATABASE = "unified_query_test";

  // ── Timeout constants ──
  private static final long DORIS_STARTUP_SECONDS = 120;
  private static final long CLICKHOUSE_STARTUP_SECONDS = 60;
  private static final long MYSQL_STARTUP_SECONDS = 90;
  private static final long POSTGRESQL_STARTUP_SECONDS = 90;
  private static final long GRAVITINO_STARTUP_SECONDS = 60;
  // ── Singleton ──
  private static volatile UQContainers instance;

  // ── Container instances ──
  private Network dorisNetwork;
  private GenericContainer<?> dorisFe;
  private GenericContainer<?> dorisBe;
  private GenericContainer<?> clickhouse;
  private GenericContainer<?> mysql;
  private GenericContainer<?> postgresql;
  private GenericContainer<?> gravitino;

  // ── Dynamic ports (assigned by Testcontainers) ──
  private int dorisPort;
  private int clickhousePort;
  private int clickhouseNativePort;
  private int mysqlPort;
  private int postgresqlPort;
  private int gravitinoPort;

  private volatile boolean started = false;
  private volatile boolean closed = false;

  private UQContainers() {
    // private constructor for singleton
  }

  /**
   * Returns the singleton instance. Containers are started lazily on first call to {@link #start()}.
   */
  public static UQContainers getInstance() {
    UQContainers current = instance;
    if (current == null) {
      synchronized (UQContainers.class) {
        current = instance;
        if (current == null) {
          current = new UQContainers();
          instance = current;
          final UQContainers capturedInstance = current;
          Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            if (capturedInstance.started && !capturedInstance.closed) {
              LOG.warn("UQContainers shutdown hook triggered — cleaning up containers");
              try {
                capturedInstance.close();
              } catch (Exception e) {
                LOG.error("Failed to close containers in shutdown hook", e);
              }
            }
          }));
        }
      }
    }
    return instance;
  }

  /**
   * Starts all six containers with health checks and dynamic port detection.
   * Idempotent — subsequent calls are no-ops.
   */
  public synchronized void start() {
    start(false);
  }

  /** Starts the shared fixture with only Doris and its Gravitino catalog when requested. */
  public synchronized void start(boolean dorisOnly) {
    if (started) {
      if (!dorisOnly && clickhouse == null) {
        throw new IllegalStateException("Doris-only containers cannot serve the full integration suite");
      }
      LOG.info("UQContainers already started, skipping");
      return;
    }
    if (closed) {
      throw new IllegalStateException("UQContainers has been closed and cannot be restarted. " +
          "Create a new JVM process to restart containers.");
    }
    try {
      if (!dorisOnly) {
        startClickHouse();
      }
      startDoris();
      if (!dorisOnly) {
        startMySQL();
        startPostgreSQL();
      }
      startGravitino();
      if (!dorisOnly) {
        createClickHouseTestDatabase();
        writeEnvFile();
      }

      started = true;
      closed = false;
    } catch (Exception e) {
      LOG.error("Failed to start UQContainers", e);
      try {
        close();
      } catch (Exception ex) {
        LOG.error("Failed to clean up after startup failure", ex);
      }
      throw new RuntimeException("UQContainers startup failed", e);
    }
  }

  // ── Container startup helpers ──

  private void startDoris() throws IOException, InterruptedException {
    LOG.info("Starting Doris FE/BE containers (images: {}, {})...",
        DORIS_FE_IMAGE, DORIS_BE_IMAGE);
    dorisNetwork = Network.newNetwork();
    dorisFe = new GenericContainer<>(DockerImageName.parse(DORIS_FE_IMAGE))
        .withNetwork(dorisNetwork)
        .withNetworkAliases("doris-fe")
        .withExposedPorts(DORIS_MYSQL_PORT)
        .withCreateContainerCmdModifier(command -> {
          command.withEntrypoint("bash", "-lc");
          command.withCmd(
              "echo 'enable_fqdn_mode = true' >> /opt/apache-doris/fe/conf/fe.conf; " +
                  "exec /opt/apache-doris/fe/bin/start_fe.sh --console");
        })
        .waitingFor(Wait.forListeningPort())
        .withStartupTimeout(Duration.ofSeconds(DORIS_STARTUP_SECONDS));
    dorisFe.start();

    dorisBe = new GenericContainer<>(DockerImageName.parse(DORIS_BE_IMAGE))
        .withNetwork(dorisNetwork)
        .withNetworkAliases("doris-be")
        .withExposedPorts(DORIS_BE_HTTP_PORT)
        .withEnv("SKIP_CHECK_ULIMIT", "true")
        .withCreateContainerCmdModifier(command -> {
          command.withEntrypoint("bash", "-lc");
          command.withCmd(
              "echo 'max_sys_mem_available_low_water_mark_bytes = 268435456' " +
                  ">> /opt/apache-doris/be/conf/be.conf; " +
                  "exec /opt/apache-doris/be/bin/start_be.sh --console");
        })
        .waitingFor(Wait.forListeningPort())
        .withStartupTimeout(Duration.ofSeconds(DORIS_STARTUP_SECONDS));
    dorisBe.start();

    dorisPort = dorisFe.getMappedPort(DORIS_MYSQL_PORT);
    LOG.info("Doris containers started, FE host={}, queryPort={}",
        dorisFe.getHost(), dorisPort);

    registerDorisBackend();
    waitForDorisReady();
  }

  private void registerDorisBackend() throws IOException, InterruptedException {
    // Connector/J reads server variables with SELECT during connect. Doris 4.0.6 needs a BE
    // even for that query, so register the backend with the FE image's MySQL client first.
    var result = dorisFe.execInContainer(
        "mysql", "--protocol=TCP", "--host=127.0.0.1", "--port=" + DORIS_MYSQL_PORT,
        "--user=" + DORIS_USER, "--connect-timeout=3",
        "--execute=ALTER SYSTEM ADD BACKEND 'doris-be:" + DORIS_BE_HEARTBEAT_PORT + "'");
    if (result.getExitCode() != 0) {
      throw new IllegalStateException("Failed to register Doris BE: " + result.getStderr());
    }
    LOG.info("Registered Doris BE in FE metadata");
  }

  private void waitForDorisReady() {
    String jdbcUrl = String.format("jdbc:mysql://%s:%d/", dorisFe.getHost(), dorisPort);
    await()
        .atMost(DORIS_STARTUP_SECONDS, TimeUnit.SECONDS)
        .pollInterval(2, TimeUnit.SECONDS)
        .pollDelay(500, TimeUnit.MILLISECONDS)
        .until(() -> {
          try (Connection conn = DriverManager.getConnection(jdbcUrl, DORIS_USER, DORIS_PASSWORD);
               Statement stmt = conn.createStatement()) {
            int aliveCount = 0;
            String backendVersion = "";
            try (ResultSet rs = stmt.executeQuery("SHOW PROC '/backends'")) {
              while (rs.next()) {
              // Based on Apache Gravitino DorisContainer.checkContainerStatus:
              // A BE is schedulable only when Alive=true and TotalCapacity > 0.
              // An alive BE may not have reported capacity; table creation or loading can fail with
              // "Failed to find N backends for policy".
                if ("true".equalsIgnoreCase(rs.getString("Alive"))) {
                  backendVersion = rs.getString("Version");
                  String totalCapacity = rs.getString("TotalCapacity");
                  try {
                    float capacity = Float.parseFloat(totalCapacity.split(" ")[0]);
                    if (capacity > 0.0f) {
                      aliveCount++;
                    }
                  } catch (Exception e) {
                    LOG.warn("Doris backend alive but TotalCapacity unparseable: \"{}\"",
                        totalCapacity);
                  }
                }
              }
            }
            if (aliveCount > 0) {
              assertDorisVersion("BE", backendVersion);
              try (ResultSet frontends = stmt.executeQuery("SHOW FRONTENDS")) {
                if (!frontends.next()) {
                  throw new IllegalStateException("Doris FE metadata is empty");
                }
                String frontendVersion = frontends.getString("Version");
                assertDorisVersion("FE", frontendVersion);
                LOG.info("Doris runtime versions — FE: {}, BE: {}", frontendVersion, backendVersion);
              }
              LOG.info("Doris health check passed: {} backends alive with capacity", aliveCount);
              // Create test database (fresh container doesn't have it)
              stmt.execute("CREATE DATABASE IF NOT EXISTS test");
              LOG.info("Doris test database created");
              return true;
            }
            LOG.info("Doris not ready yet: {} backends alive with capacity", aliveCount);
            return false;
          } catch (Exception e) {
            LOG.info("Doris health check: {}", e.getMessage());
            return false;
          }
        });
  }

  private void startClickHouse() {
    LOG.info("Starting ClickHouse container (image: {})...", CLICKHOUSE_IMAGE);
    clickhouse = new GenericContainer<>(DockerImageName.parse(CLICKHOUSE_IMAGE))
        .withExposedPorts(CLICKHOUSE_HTTP_PORT, CLICKHOUSE_NATIVE_PORT)
        .withEnv("CLICKHOUSE_USER", CLICKHOUSE_USER)
        .withEnv("CLICKHOUSE_PASSWORD", CLICKHOUSE_PASSWORD)
        .withEnv("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1")
        .withCopyFileToContainer(
            MountableFile.forClasspathResource("clickhouse/cluster.xml"),
            "/etc/clickhouse-server/config.d/uq-test-cluster.xml")
        .waitingFor(Wait.forListeningPort())
        .withStartupTimeout(Duration.ofSeconds(CLICKHOUSE_STARTUP_SECONDS));
    clickhouse.start();

    clickhousePort = clickhouse.getMappedPort(CLICKHOUSE_HTTP_PORT);
    clickhouseNativePort = clickhouse.getMappedPort(CLICKHOUSE_NATIVE_PORT);
    LOG.info("ClickHouse container started, host={}, httpPort={}, nativePort={}",
        clickhouse.getHost(), clickhousePort, clickhouseNativePort);

    waitForClickHouseReady();
  }

  private void waitForClickHouseReady() {
    String jdbcUrl = String.format("jdbc:clickhouse://%s:%d", clickhouse.getHost(), clickhousePort);
    await()
        .atMost(CLICKHOUSE_STARTUP_SECONDS, TimeUnit.SECONDS)
        .pollInterval(2, TimeUnit.SECONDS)
        .pollDelay(500, TimeUnit.MILLISECONDS)
        .until(() -> {
          try (Connection conn = DriverManager.getConnection(jdbcUrl, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD);
               Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery("SELECT version()")) {
              rs.next();
              assertVersion("ClickHouse", rs.getString(1), VERSIONS.version("clickhouse"));
            }
            LOG.info("ClickHouse health check passed, version={}", VERSIONS.version("clickhouse"));
            return true;
          } catch (Exception e) {
            LOG.info("ClickHouse health check: {}", e.getMessage());
            return false;
          }
        });
  }

  private void startMySQL() {
    LOG.info("Starting MySQL container (image: {})...", MYSQL_IMAGE);
    mysql = new GenericContainer<>(DockerImageName.parse(MYSQL_IMAGE))
        .withExposedPorts(MYSQL_PORT)
        .withEnv("MYSQL_ROOT_PASSWORD", "unified-query-root-it")
        .withEnv("MYSQL_DATABASE", MYSQL_DATABASE)
        .withEnv("MYSQL_USER", MYSQL_USER)
        .withEnv("MYSQL_PASSWORD", MYSQL_PASSWORD)
        .waitingFor(Wait.forListeningPort())
        .withStartupTimeout(Duration.ofSeconds(MYSQL_STARTUP_SECONDS));
    mysql.start();

    mysqlPort = mysql.getMappedPort(MYSQL_PORT);
    LOG.info("MySQL container started, host={}, port={}", mysql.getHost(), mysqlPort);
    waitForMySQLReady();
  }

  private void waitForMySQLReady() {
    String jdbcUrl = String.format(
        "jdbc:mysql://%s:%d/%s?sslMode=DISABLED&allowPublicKeyRetrieval=true",
        mysql.getHost(), mysqlPort, MYSQL_DATABASE);
    await()
        .atMost(MYSQL_STARTUP_SECONDS, TimeUnit.SECONDS)
        .pollInterval(2, TimeUnit.SECONDS)
        .pollDelay(500, TimeUnit.MILLISECONDS)
        .until(() -> {
          try (Connection conn = DriverManager.getConnection(jdbcUrl, MYSQL_USER, MYSQL_PASSWORD);
               Statement stmt = conn.createStatement();
               ResultSet rs = stmt.executeQuery("SELECT VERSION()")) {
            rs.next();
            assertVersion("MySQL", rs.getString(1), VERSIONS.version("mysql"));
            LOG.info("MySQL health check passed, version={}", rs.getString(1));
            return true;
          } catch (Exception e) {
            LOG.info("MySQL health check: {}", e.getMessage());
            return false;
          }
        });
  }

  private void startPostgreSQL() {
    LOG.info("Starting PostgreSQL container (image: {})...", POSTGRESQL_IMAGE);
    postgresql = new GenericContainer<>(DockerImageName.parse(POSTGRESQL_IMAGE))
        .withExposedPorts(POSTGRESQL_PORT)
        .withEnv("POSTGRES_DB", POSTGRESQL_DATABASE)
        .withEnv("POSTGRES_USER", POSTGRESQL_USER)
        .withEnv("POSTGRES_PASSWORD", POSTGRESQL_PASSWORD)
        .waitingFor(Wait.forListeningPort())
        .withStartupTimeout(Duration.ofSeconds(POSTGRESQL_STARTUP_SECONDS));
    postgresql.start();

    postgresqlPort = postgresql.getMappedPort(POSTGRESQL_PORT);
    LOG.info("PostgreSQL container started, host={}, port={}",
        postgresql.getHost(), postgresqlPort);
    waitForPostgreSQLReady();
  }

  private void waitForPostgreSQLReady() {
    String jdbcUrl = String.format("jdbc:postgresql://%s:%d/%s?sslmode=disable",
        postgresql.getHost(), postgresqlPort, POSTGRESQL_DATABASE);
    await()
        .atMost(POSTGRESQL_STARTUP_SECONDS, TimeUnit.SECONDS)
        .pollInterval(2, TimeUnit.SECONDS)
        .pollDelay(500, TimeUnit.MILLISECONDS)
        .until(() -> {
          try (Connection conn = DriverManager.getConnection(
                   jdbcUrl, POSTGRESQL_USER, POSTGRESQL_PASSWORD);
               Statement stmt = conn.createStatement();
               ResultSet rs = stmt.executeQuery("SELECT VERSION()")) {
            rs.next();
            assertVersion("PostgreSQL", rs.getString(1), VERSIONS.version("postgresql"));
            LOG.info("PostgreSQL health check passed, version={}", rs.getString(1));
            return true;
          } catch (Exception e) {
            LOG.info("PostgreSQL health check: {}", e.getMessage());
            return false;
          }
        });
  }

  private void startGravitino() {
    LOG.info("Starting Gravitino container (image: {})...", GRAVITINO_IMAGE);
    gravitino = new GenericContainer<>(DockerImageName.parse(GRAVITINO_IMAGE))
        .withNetwork(dorisNetwork)
        .withExposedPorts(GRAVITINO_API_PORT)
        .waitingFor(Wait.forHttp("/api/metalakes")
            .forPort(GRAVITINO_API_PORT)
            .forStatusCode(200)
            .withStartupTimeout(Duration.ofSeconds(GRAVITINO_STARTUP_SECONDS)))
        .withStartupTimeout(Duration.ofSeconds(GRAVITINO_STARTUP_SECONDS));
    gravitino.start();

    gravitinoPort = gravitino.getMappedPort(GRAVITINO_API_PORT);
    LOG.info("Gravitino container started, host={}, port={}", gravitino.getHost(), gravitinoPort);

    try {
      String distribution = String.format(
          "/opt/gravitino/libs/gravitino-server-%s.jar", VERSIONS.version("gravitino"));
      var result = gravitino.execInContainer("test", "-f", distribution);
      if (result.getExitCode() != 0) {
        throw new IllegalStateException("Gravitino runtime distribution lacks " + distribution);
      }
    } catch (Exception error) {
      throw new IllegalStateException("Cannot verify Gravitino runtime version", error);
    }

    // Create metalake and register the built-in Doris catalog for integration tests.
    // The standard Gravitino image does not package the optional ClickHouse catalog.
    waitForGravitinoReady();
    createMetalake("it_test_metalake");
    registerDorisCatalog("it_test_metalake", "doris");
  }

  private void waitForGravitinoReady() {
    String baseUrl = String.format("http://%s:%d", gravitino.getHost(), gravitinoPort);
    await()
        .atMost(GRAVITINO_STARTUP_SECONDS, TimeUnit.SECONDS)
        .pollInterval(2, TimeUnit.SECONDS)
        .until(() -> {
          try {
            var url = java.net.URI.create(baseUrl + "/api/metalakes").toURL();
            var conn = (java.net.HttpURLConnection) url.openConnection();
            conn.setConnectTimeout(5000);
            conn.setReadTimeout(5000);
            int code = conn.getResponseCode();
            conn.disconnect();
            return code == 200;
          } catch (Exception e) {
            return false;
          }
        });
    LOG.info("Gravitino API ready");
  }

  private void createMetalake(String metalakeName) {
    String baseUrl = String.format("http://%s:%d", gravitino.getHost(), gravitinoPort);
    try {
      var url = java.net.URI.create(baseUrl + "/api/metalakes").toURL();
      var conn = (java.net.HttpURLConnection) url.openConnection();
      conn.setRequestMethod("POST");
      conn.setRequestProperty("Content-Type", "application/json");
      conn.setRequestProperty("Accept", "application/vnd.gravitino.v1+json");
      conn.setDoOutput(true);
      String body = String.format("{\"name\":\"%s\",\"comment\":\"IT test metalake\"}", metalakeName);
      conn.getOutputStream().write(body.getBytes(java.nio.charset.StandardCharsets.UTF_8));
      int code = conn.getResponseCode();
      if (code == 200) {
        LOG.info("Metalake '{}' created", metalakeName);
      } else {
        LOG.warn("Metalake creation returned code {}: may already exist", code);
      }
      conn.disconnect();
    } catch (Exception e) {
      LOG.warn("Failed to create metalake '{}': {}", metalakeName, e.getMessage());
    }
  }

  private void registerDorisCatalog(String metalake, String catalogName) {
    // Gravitino and Doris share the test network and its Doris FE alias.
    String baseUrl = String.format("http://%s:%d", gravitino.getHost(), gravitinoPort);
    try {
      var url = java.net.URI.create(
          String.format("%s/api/metalakes/%s/catalogs", baseUrl, metalake)).toURL();
      var conn = (java.net.HttpURLConnection) url.openConnection();
      conn.setRequestMethod("POST");
      conn.setRequestProperty("Content-Type", "application/json");
      conn.setRequestProperty("Accept", "application/vnd.gravitino.v1+json");
      conn.setDoOutput(true);
      String body = String.format(
          "{\"name\":\"%s\",\"type\":\"RELATIONAL\",\"provider\":\"jdbc-doris\"," +
          "\"comment\":\"IT test Doris catalog\"," +
          "\"properties\":{\"jdbc-url\":\"jdbc:mysql://doris-fe:%d\"," +
          "\"jdbc-driver\":\"com.mysql.cj.jdbc.Driver\"," +
          "\"jdbc-user\":\"%s\",\"jdbc-password\":\"%s\"}}",
          catalogName, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASSWORD);
      conn.getOutputStream().write(body.getBytes(java.nio.charset.StandardCharsets.UTF_8));
      int code = conn.getResponseCode();
      if (code == 200) {
        LOG.info("Catalog '{}' registered in metalake '{}'", catalogName, metalake);
      } else {
        String response;
        try (var stream = conn.getErrorStream()) {
          response = stream == null
              ? ""
              : new String(stream.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
        }
        LOG.warn("Catalog registration returned code {}: {}", code, response);
      }
      conn.disconnect();
    } catch (Exception e) {
      LOG.warn("Failed to register catalog '{}': {}", catalogName, e.getMessage());
    }
  }

  private void createClickHouseTestDatabase() {
    String jdbcUrl = String.format("jdbc:clickhouse://%s:%d", clickhouse.getHost(), clickhousePort);
    try (Connection conn = DriverManager.getConnection(jdbcUrl, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD);
         Statement stmt = conn.createStatement()) {
      stmt.execute("CREATE DATABASE IF NOT EXISTS test");
      stmt.execute(
          "CREATE TABLE IF NOT EXISTS test.metadata_test_table " +
              "(id UInt32, name String) ENGINE = MergeTree() ORDER BY id");
      LOG.info("ClickHouse test database and metadata seed table created");
    } catch (Exception e) {
      LOG.warn("Failed to create ClickHouse test database or metadata seed: {}", e.getMessage());
    }
  }

  // ── Python bridge: write dynamic ports to .env.test ──

  private void writeEnvFile() {
    Path envFile = Paths.get(System.getProperty("user.dir"),
        "python/tests/integration/.env.test");
    String content = String.format(
        "# IT test configuration — auto-generated by UQContainers Testcontainers\n" +
        "# DO NOT EDIT: ports are dynamically assigned\n" +
        "CLICKHOUSE_HOST=%s\n" +
        "CLICKHOUSE_PORT=%d\n" +
        "CLICKHOUSE_NATIVE_PORT=%d\n" +
        "CLICKHOUSE_USERNAME=%s\n" +
        "CLICKHOUSE_PASSWORD=%s\n" +
        "CLICKHOUSE_DATABASE=default\n" +
        "CLICKHOUSE_PROTOCOL=clickhouse\n" +
        "DORIS_HOST=%s\n" +
        "DORIS_PORT=%d\n" +
        "DORIS_USERNAME=%s\n" +
        "DORIS_PASSWORD=%s\n" +
        "DORIS_DATABASE=%s\n" +
        "MYSQL_HOST=%s\n" +
        "MYSQL_PORT=%d\n" +
        "MYSQL_USERNAME=%s\n" +
        "MYSQL_PASSWORD=%s\n" +
        "MYSQL_DATABASE=%s\n" +
        "POSTGRESQL_HOST=%s\n" +
        "POSTGRESQL_PORT=%d\n" +
        "POSTGRESQL_USERNAME=%s\n" +
        "POSTGRESQL_PASSWORD=%s\n" +
        "POSTGRESQL_DATABASE=%s\n" +
        "GRAVITINO_HOST=%s\n" +
        "GRAVITINO_PORT=%d\n" +
        "GRAVITINO_METALAKE=it_test_metalake\n",
        clickhouse.getHost(), clickhousePort, clickhouseNativePort,
        CLICKHOUSE_USER, CLICKHOUSE_PASSWORD,
        dorisFe.getHost(), dorisPort, DORIS_USER, DORIS_PASSWORD, DORIS_DATABASE,
        mysql.getHost(), mysqlPort, MYSQL_USER, MYSQL_PASSWORD, MYSQL_DATABASE,
        postgresql.getHost(), postgresqlPort, POSTGRESQL_USER, POSTGRESQL_PASSWORD,
        POSTGRESQL_DATABASE,
        gravitino.getHost(), gravitinoPort
    );
    try {
      Files.createDirectories(envFile.getParent());
      Files.writeString(envFile, content);
      LOG.info("Python .env.test written to {}", envFile.toAbsolutePath());
    } catch (IOException e) {
      throw new RuntimeException("Failed to write Python .env.test", e);
    }
  }

  // ── Accessors ──

  public String getDorisHost() {
    return dorisFe.getHost();
  }

  public int getDorisPort() {
    return dorisPort;
  }

  public String getClickHouseHost() {
    return clickhouse.getHost();
  }

  public int getClickHousePort() {
    return clickhousePort;
  }

  public int getClickHouseNativePort() {
    return clickhouseNativePort;
  }

  public String getMySQLHost() {
    return mysql.getHost();
  }

  public int getMySQLPort() {
    return mysqlPort;
  }

  public String getPostgreSQLHost() {
    return postgresql.getHost();
  }

  public int getPostgreSQLPort() {
    return postgresqlPort;
  }

  public String getGravitinoHost() {
    return gravitino.getHost();
  }

  public int getGravitinoPort() {
    return gravitinoPort;
  }

  /** Stops only Gravitino so fallback IT can exercise an actual service outage. */
  public synchronized void stopGravitinoForTest() {
    if (!started || gravitino == null) {
      throw new IllegalStateException("UQContainers or Gravitino is not started");
    }
    LOG.info("Stopping Gravitino for fallback test...");
    gravitino.getDockerClient().stopContainerCmd(gravitino.getContainerId())
        .withTimeout(10)
        .exec();
    await()
        .atMost(20, TimeUnit.SECONDS)
        .pollInterval(250, TimeUnit.MILLISECONDS)
        .until(() -> !gravitino.isRunning());
    LOG.info("Gravitino stopped for fallback test");
  }

  // ── Lifecycle ──

  @Override
  public synchronized void close() {
    if (closed) {
      return;
    }
    closed = true;
    LOG.info("Stopping UQContainers...");

    closeContainer(dorisBe, "Doris BE");
    closeContainer(dorisFe, "Doris FE");
    closeContainer(clickhouse, "ClickHouse");
    closeContainer(mysql, "MySQL");
    closeContainer(postgresql, "PostgreSQL");
    closeContainer(gravitino, "Gravitino");

    dorisBe = null;
    dorisFe = null;
    if (dorisNetwork != null) {
      try {
        dorisNetwork.close();
      } catch (Exception e) {
        LOG.error("Failed to close Doris test network", e);
      }
      dorisNetwork = null;
    }
    clickhouse = null;
    mysql = null;
    postgresql = null;
    gravitino = null;
    started = false;
    LOG.info("All UQContainers stopped");
  }

  private void closeContainer(GenericContainer<?> container, String name) {
    if (container == null) {
      return;
    }
    persistContainerLogs(container, name);
    if (container.isRunning()) {
      try {
        container.stop();
        LOG.info("{} container stopped", name);
      } catch (Exception e) {
        LOG.error("Failed to stop {} container", name, e);
      }
    }
  }

  private void persistContainerLogs(GenericContainer<?> container, String name) {
    try {
      Path directory = Paths.get("target", "it-logs");
      Files.createDirectories(directory);
      String fileName = name.toLowerCase().replaceAll("[^a-z0-9]+", "-") + ".log";
      Files.writeString(directory.resolve(fileName), container.getLogs());
    } catch (Exception error) {
      LOG.warn("Failed to persist {} container logs: {}", name, error.getMessage());
    }
  }

  private static void assertVersion(String component, String actual, String expected) {
    String normalized = actual == null ? "" : actual.trim();
    if (!normalized.contains(expected)) {
      throw new IllegalStateException(
          component + " runtime version '" + normalized + "' does not match " + expected);
    }
  }

  private static void assertDorisVersion(String role, String actual) {
    if (!ITVersions.matchesDorisVersion(actual, DORIS_VERSION)) {
      throw new IllegalStateException(
          "Doris " + role + " runtime version '" + actual + "' does not match " + DORIS_VERSION);
    }
  }
}
