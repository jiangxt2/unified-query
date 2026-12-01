package com.portofino.unifiedquery;

import static org.awaitility.Awaitility.await;

import java.io.ByteArrayInputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

/** Dedicated Hive 4.2.0 + MySQL 8.4.10 infrastructure for the optional Hive profile. */
public final class UQHiveContainer implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(UQHiveContainer.class);
  private static final ITVersions VERSIONS = ITVersions.getInstance();
  private static final String HIVE_IMAGE = VERSIONS.image("hive");
  private static final String GRAVITINO_IMAGE = VERSIONS.image("gravitino");
  private static final String MYSQL_IMAGE = VERSIONS.image("mysql");
  private static final String LDAP_IMAGE = VERSIONS.image("ldap");
  private static final int HS2_PORT = 10000;
  private static final int HMS_PORT = 9083;
  private static final int GRAVITINO_PORT = 8090;
  private static final int METASTORE_DB_PORT = 3306;
  private static final int LDAP_PORT = 389;
  public static final String METASTORE_DB = "metastore_db";
  private static final String LDAP_METASTORE_DB = "metastore_ldap";
  public static final String LDAP_USER = "hiveuser";
  public static final String LDAP_PASSWORD = "hive-password";
  public static final String LDAP_ADMIN_USER = "hiveadmin";
  public static final String LDAP_ADMIN_PASSWORD = "hive-admin-password";
  public static final String GRAVITINO_METALAKE = "jvm_hive_it_metalake";
  public static final String GRAVITINO_CATALOG = "hive_catalog";
  private static final String METASTORE_WRITER = "hive";
  private static final String METASTORE_WRITER_PASSWORD = "hive-metastore-it";
  private static final String MYSQL_ROOT_PASSWORD = "hive-root-it";
  private static final String SERVER_KEYSTORE_PASSWORD = "hive-it-keystore";
  private static final String CLIENT_TRUSTSTORE_PASSWORD = "hive-it-truststore";
  private static final String LDAP_HIVE_BOOTSTRAP =
      "keytool -genkeypair -alias hiveserver2 -keyalg RSA -keysize 2048 " +
      "-validity 2 -storetype JKS -keystore /opt/hive/conf/hs2-keystore.jks " +
      "-storepass " + SERVER_KEYSTORE_PASSWORD + " -keypass " + SERVER_KEYSTORE_PASSWORD + " " +
      "-dname 'CN=localhost,OU=Unified Query IT,O=Example Organization' " +
      "-ext 'SAN=dns:localhost,dns:host.testcontainers.internal,ip:127.0.0.1' -noprompt " +
      "&& exec /entrypoint.sh";
  private static final UQHiveContainer INSTANCE = new UQHiveContainer();

  private Network network;
  private GenericContainer<?> hive;
  private GenericContainer<?> metastore;
  private GenericContainer<?> gravitino;
  private GenericContainer<?> ldapHive;
  private GenericContainer<?> ldap;
  private GenericContainer<?> mysql;
  private String host;
  private int hs2Port;
  private int ldapHs2Port;
  private int gravitinoPort;
  private String gravitinoHost;
  private Path ldapTrustStore;
  private boolean external;
  private int references;

  private UQHiveContainer() {}

  public static UQHiveContainer getInstance() {
    return INSTANCE;
  }

  public synchronized void start() {
    if (host != null) {
      references++;
      return;
    }
    String externalHost = System.getenv("UQ_HIVE_HOST");
    String externalHs2 = System.getenv("UQ_HIVE_HS2_PORT");
    if (externalHost != null && externalHs2 != null) {
      host = externalHost;
      hs2Port = Integer.parseInt(externalHs2);
      String externalLdapHs2 = System.getenv("UQ_HIVE_LDAP_HS2_PORT");
      String externalTrustStore = System.getenv("UQ_HIVE_SSL_TRUST_STORE");
      if (externalLdapHs2 != null && externalTrustStore != null) {
        ldapHs2Port = Integer.parseInt(externalLdapHs2);
        ldapTrustStore = Paths.get(externalTrustStore);
      }
      external = true;
      references = 1;
      return;
    }
    network = Network.builder()
        .createNetworkCmdModifier(command -> command.withName(
            "uq-hive-" + Long.toUnsignedString(System.nanoTime())))
        .build();
    mysql = new GenericContainer<>(DockerImageName.parse(MYSQL_IMAGE))
        .withNetwork(network)
        .withNetworkAliases("hive-mysql")
        .withExposedPorts(METASTORE_DB_PORT)
        .withEnv("MYSQL_ROOT_PASSWORD", MYSQL_ROOT_PASSWORD)
        .withEnv("MYSQL_DATABASE", METASTORE_DB)
        .withEnv("MYSQL_USER", METASTORE_WRITER)
        .withEnv("MYSQL_PASSWORD", METASTORE_WRITER_PASSWORD)
        .waitingFor(Wait.forListeningPort())
        .withStartupTimeout(Duration.ofMinutes(3));
    mysql.start();
    waitForMySQL();
    prepareLdapMetastoreDatabase();

    ldap = new GenericContainer<>(DockerImageName.parse(LDAP_IMAGE))
        .withNetwork(network)
        .withNetworkAliases("hive-ldap")
        .withExposedPorts(LDAP_PORT)
        .withEnv("LDAP_ORGANISATION", "Unified Query IT")
        .withEnv("LDAP_DOMAIN", "example.org")
        .withEnv("LDAP_ADMIN_PASSWORD", "ldap-admin-it")
        .withEnv("LDAP_TLS", "false")
        .withCopyFileToContainer(
            MountableFile.forClasspathResource("hive-3.1.3/ldap-user.ldif"),
            "/container/service/slapd/assets/config/bootstrap/ldif/custom/50-hive-user.ldif")
        .withCopyFileToContainer(
            MountableFile.forClasspathResource("hive-3.1.3/ldap-acl.ldif"),
            "/tmp/ldap-acl.ldif")
        .waitingFor(Wait.forListeningPort())
        .withStartupTimeout(Duration.ofMinutes(3));
    ldap.start();
    waitForLdap();
    configureLdapAcl();
    assertLdapVersion();

    metastore = newMetastore();
    metastore.start();

    hive = new GenericContainer<>(DockerImageName.parse(HIVE_IMAGE))
        .withNetwork(network)
        .withNetworkAliases("hive-server")
        .withExposedPorts(HS2_PORT)
        .withEnv("SERVICE_NAME", "hiveserver2")
        .withEnv("DB_DRIVER", "mysql")
        .withEnv("HIVE_CUSTOM_CONF_DIR", "/tmp/uq-hive-conf")
        .withEnv("IS_RESUME", "true")
        .withCopyFileToContainer(
            MountableFile.forClasspathResource("hive-3.1.3/hive-site.xml"),
            "/tmp/uq-hive-conf/hive-site.xml")
        .withCopyFileToContainer(
            MountableFile.forHostPath(mysqlConnectorJar()),
            "/opt/hive/lib/mysql-connector-j.jar")
        .waitingFor(Wait.forListeningPort())
        .withStartupTimeout(Duration.ofMinutes(5));
    hive.start();

    ldapHive = new GenericContainer<>(DockerImageName.parse(HIVE_IMAGE))
        .withNetwork(network)
        .withNetworkAliases("hive-server-ldap")
        .withExposedPorts(HS2_PORT)
        .withEnv("SERVICE_NAME", "hiveserver2")
        .withEnv("DB_DRIVER", "mysql")
        .withEnv("HIVE_CUSTOM_CONF_DIR", "/tmp/uq-hive-conf")
        .withCopyFileToContainer(
            MountableFile.forClasspathResource("hive-3.1.3/hive-site-ldap.xml"),
            "/tmp/uq-hive-conf/hive-site.xml")
        .withCopyFileToContainer(
            MountableFile.forHostPath(mysqlConnectorJar()),
            "/opt/hive/lib/mysql-connector-j.jar")
        .withCreateContainerCmdModifier(command ->
            command.withEntrypoint("sh", "-c").withCmd(LDAP_HIVE_BOOTSTRAP))
        .waitingFor(Wait.forListeningPort())
        .withStartupTimeout(Duration.ofMinutes(5));
    ldapHive.start();
    try {
      assertHiveVersion(metastore);
      assertHiveVersion(hive);
      assertHiveVersion(ldapHive);
      ldapTrustStore = createClientTrustStore();
    } catch (Exception error) {
      persistLogs();
      stopOwnedContainers();
      throw new IllegalStateException("Failed to configure Hive test metastore database", error);
    }
    host = hive.getHost();
    hs2Port = hive.getMappedPort(HS2_PORT);
    ldapHs2Port = ldapHive.getMappedPort(HS2_PORT);
    LOG.info("Hive IT ready: Hive={}, MySQL={}, OpenLDAP={}",
        VERSIONS.version("hive"), VERSIONS.version("mysql"), VERSIONS.version("ldap"));
    references = 1;
  }

  public String getHost() { return host; }
  public int getHiveServer2Port() { return hs2Port; }
  public int getLdapHiveServer2Port() { return ldapHs2Port; }
  public int getGravitinoPort() { return gravitinoPort; }
  public String getGravitinoHost() { return gravitinoHost; }
  public Path getLdapTrustStore() { return ldapTrustStore; }
  public String getLdapTrustStorePassword() { return CLIENT_TRUSTSTORE_PASSWORD; }
  public boolean hasLdapEndpoint() { return ldapHs2Port > 0 && ldapTrustStore != null; }

  public synchronized void startGravitino() {
    if (gravitinoPort > 0) return;
    if (external) {
      gravitinoHost = System.getenv("UQ_GRAVITINO_HOST");
      String port = System.getenv("UQ_GRAVITINO_PORT");
      if (gravitinoHost == null || port == null) {
        throw new IllegalStateException(
            "UQ_GRAVITINO_HOST and UQ_GRAVITINO_PORT are required with an external Hive IT endpoint");
      }
      gravitinoPort = Integer.parseInt(port);
      return;
    }
    if (network == null || metastore == null || hive == null) {
      throw new IllegalStateException("Hive infrastructure must be started before Gravitino");
    }
    try {
      gravitino = new GenericContainer<>(DockerImageName.parse(GRAVITINO_IMAGE))
          .withNetwork(network)
          .withNetworkAliases("gravitino")
          .withExposedPorts(GRAVITINO_PORT)
          .waitingFor(Wait.forHttp("/api/metalakes").forPort(GRAVITINO_PORT))
          .withStartupTimeout(Duration.ofMinutes(3));
      gravitino.start();
      gravitinoHost = gravitino.getHost();
      gravitinoPort = gravitino.getMappedPort(GRAVITINO_PORT);
      var version = gravitino.execInContainer(
          "test", "-f", "/opt/gravitino/libs/gravitino-server-" +
              VERSIONS.version("gravitino") + ".jar");
      if (version.getExitCode() != 0) {
        throw new IllegalStateException("Unexpected Gravitino runtime distribution");
      }
      String metastoreAddress = metastore.getCurrentContainerInfo().getNetworkSettings()
          .getNetworks().values().stream()
          .map(value -> value.getIpAddress())
          .filter(value -> value != null && !value.isBlank())
          .findFirst()
          .orElseThrow(() -> new IllegalStateException("Hive Metastore has no Docker network address"));
      postJson("/api/metalakes",
          "{\"name\":\"" + GRAVITINO_METALAKE + "\",\"comment\":\"JVM Hive metadata IT\"}");
      postJson("/api/metalakes/" + GRAVITINO_METALAKE + "/catalogs",
          "{\"name\":\"" + GRAVITINO_CATALOG + "\",\"type\":\"RELATIONAL\"," +
              "\"provider\":\"hive\",\"comment\":\"JVM Hive metadata IT catalog\"," +
              "\"properties\":{\"metastore.uris\":\"thrift://" + metastoreAddress + ":9083\"," +
              "\"impersonation-enable\":\"false\"," +
              "\"gravitino.bypass.hive.metastore.client.capability.check\":\"false\"}}");
    } catch (Exception error) {
      persistLogs();
      if (gravitino != null && gravitino.isRunning()) gravitino.stop();
      gravitino = null;
      gravitinoHost = null;
      gravitinoPort = 0;
      throw new IllegalStateException("Failed to start Gravitino Hive metadata IT", error);
    }
  }

  @Override
  public synchronized void close() {
    if (references == 0) return;
    references--;
    if (references > 0) return;
    if (!external) persistLogs();
    if (!external) stopOwnedContainers();
    hive = null;
    metastore = null;
    gravitino = null;
    ldapHive = null;
    ldap = null;
    mysql = null;
    if (network != null) network.close();
    network = null;
    host = null;
    ldapHs2Port = 0;
    gravitinoPort = 0;
    gravitinoHost = null;
    ldapTrustStore = null;
    external = false;
  }

  private void assertHiveVersion(GenericContainer<?> container) throws Exception {
    var version = container.execInContainer("sh", "-lc", "/opt/hive/bin/hive --version");
    String versionOutput = version.getStdout() + version.getStderr();
    if (version.getExitCode() != 0 || !versionOutput.contains(VERSIONS.version("hive"))) {
      throw new IllegalStateException("Unexpected Hive runtime version: " + versionOutput);
    }
  }

  private GenericContainer<?> newMetastore() {
    return new GenericContainer<>(DockerImageName.parse(HIVE_IMAGE))
        .withNetwork(network)
        .withNetworkAliases("hive-metastore")
        .withExposedPorts(HMS_PORT)
        .withEnv("SERVICE_NAME", "metastore")
        .withEnv("DB_DRIVER", "mysql")
        .withEnv("HIVE_CUSTOM_CONF_DIR", "/tmp/uq-hive-conf")
        .withEnv("SERVICE_OPTS", "-Dhive.metastore.event.db.notification.api.auth=false")
        .withCopyFileToContainer(
            MountableFile.forClasspathResource("hive-3.1.3/hive-site.xml"),
            "/tmp/uq-hive-conf/hive-site.xml")
        .withCopyFileToContainer(
            MountableFile.forHostPath(mysqlConnectorJar()),
            "/opt/hive/lib/mysql-connector-j.jar")
        .withCreateContainerCmdModifier(command -> command.withName(
            "uq-hive-metastore-" + Long.toUnsignedString(System.nanoTime())))
        .waitingFor(Wait.forListeningPort())
        .withStartupTimeout(Duration.ofMinutes(5));
  }

  private void waitForLdap() {
    await().atMost(3, TimeUnit.MINUTES).pollInterval(1, TimeUnit.SECONDS).until(() -> {
      try {
        var result = ldap.execInContainer(
            "ldapwhoami", "-x", "-H", "ldap://127.0.0.1:389",
            "-D", "uid=" + LDAP_USER + ",ou=people,dc=example,dc=org",
            "-w", LDAP_PASSWORD);
        return result.getExitCode() == 0;
      } catch (Exception error) {
        LOG.debug("Waiting for Hive LDAP: {}", error.getMessage());
        return false;
      }
    });
  }

  private void configureLdapAcl() {
    try {
      var result = ldap.execInContainer(
          "ldapmodify", "-Y", "EXTERNAL", "-H", "ldapi:///", "-f", "/tmp/ldap-acl.ldif");
      if (result.getExitCode() != 0) {
        throw new IllegalStateException("Failed to configure OpenLDAP test ACL: " +
            result.getStdout() + result.getStderr());
      }
    } catch (Exception error) {
      throw new IllegalStateException("Failed to configure OpenLDAP test ACL", error);
    }
  }

  private void assertLdapVersion() {
    try {
      var result = ldap.execInContainer("slapd", "-VV");
      String output = result.getStdout() + result.getStderr();
      // slapd -VV prints its build version and exits with 1 because it does not start the daemon.
      if (!output.contains(VERSIONS.version("ldap"))) {
        throw new IllegalStateException("Unexpected OpenLDAP runtime version: " + output);
      }
    } catch (Exception error) {
      throw new IllegalStateException("Failed to assert OpenLDAP runtime version", error);
    }
  }

  private void waitForMySQL() {
    String jdbcUrl = String.format(
        "jdbc:mysql://%s:%d/%s?sslMode=DISABLED&allowPublicKeyRetrieval=true",
        mysql.getHost(), mysql.getMappedPort(METASTORE_DB_PORT), METASTORE_DB);
    await().atMost(3, TimeUnit.MINUTES).pollInterval(1, TimeUnit.SECONDS).until(() -> {
      try (Connection connection = DriverManager.getConnection(
          jdbcUrl, METASTORE_WRITER, METASTORE_WRITER_PASSWORD);
           Statement statement = connection.createStatement();
           ResultSet result = statement.executeQuery("SELECT VERSION()")) {
        result.next();
        String actual = result.getString(1);
        if (!actual.contains(VERSIONS.version("mysql"))) {
          throw new IllegalStateException("Unexpected MySQL runtime version: " + actual);
        }
        return true;
      } catch (Exception error) {
        LOG.debug("Waiting for Hive metastore MySQL: {}", error.getMessage());
        return false;
      }
    });
  }

  private void prepareLdapMetastoreDatabase() {
    String jdbcUrl = String.format(
        "jdbc:mysql://%s:%d/?sslMode=DISABLED&allowPublicKeyRetrieval=true",
        mysql.getHost(), mysql.getMappedPort(METASTORE_DB_PORT));
    try (Connection connection = DriverManager.getConnection(
        jdbcUrl, "root", MYSQL_ROOT_PASSWORD);
         Statement statement = connection.createStatement()) {
      statement.execute("CREATE DATABASE IF NOT EXISTS " + LDAP_METASTORE_DB);
      statement.execute("GRANT ALL PRIVILEGES ON " + LDAP_METASTORE_DB + ".* TO '" +
          METASTORE_WRITER + "'@'%'");
    } catch (Exception error) {
      throw new IllegalStateException("Failed to prepare LDAP Hive metastore database", error);
    }
  }

  private Path createClientTrustStore() throws Exception {
    var exported = ldapHive.execInContainer(
        "keytool", "-exportcert", "-rfc", "-alias", "hiveserver2",
        "-keystore", "/opt/hive/conf/hs2-keystore.jks",
        "-storepass", SERVER_KEYSTORE_PASSWORD);
    if (exported.getExitCode() != 0) {
      throw new IllegalStateException("Failed to export HiveServer2 test certificate: " +
          exported.getStderr());
    }
    CertificateFactory factory = CertificateFactory.getInstance("X.509");
    Certificate certificate = factory.generateCertificate(new ByteArrayInputStream(
        exported.getStdout().getBytes(StandardCharsets.US_ASCII)));
    KeyStore trustStore = KeyStore.getInstance("JKS");
    trustStore.load(null, CLIENT_TRUSTSTORE_PASSWORD.toCharArray());
    trustStore.setCertificateEntry("hiveserver2", certificate);
    Path directory = Paths.get("target", "it-tls");
    Files.createDirectories(directory);
    Path path = directory.resolve("hive-ldap-truststore.jks").toAbsolutePath();
    try (OutputStream output = Files.newOutputStream(path)) {
      trustStore.store(output, CLIENT_TRUSTSTORE_PASSWORD.toCharArray());
    }
    return path;
  }

  private void postJson(String path, String body) throws Exception {
    HttpURLConnection connection = (HttpURLConnection) URI.create(
        "http://" + gravitinoHost + ":" + gravitinoPort + path).toURL().openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Content-Type", "application/json");
    connection.setRequestProperty("Accept", "application/vnd.gravitino.v1+json");
    connection.setConnectTimeout(5000);
    connection.setReadTimeout(15000);
    connection.setDoOutput(true);
    try {
      connection.getOutputStream().write(body.getBytes(StandardCharsets.UTF_8));
      if (connection.getResponseCode() != 200) {
        throw new IllegalStateException("Gravitino POST " + path +
            " returned HTTP " + connection.getResponseCode());
      }
      try (var response = connection.getInputStream()) {
        response.readNBytes(1);
      }
    } finally {
      connection.disconnect();
    }
  }

  private void stopOwnedContainers() {
    if (gravitino != null) gravitino.stop();
    if (metastore != null) metastore.stop();
    if (ldapHive != null) ldapHive.stop();
    if (hive != null) hive.stop();
    if (ldap != null) ldap.stop();
    if (mysql != null) mysql.stop();
  }

  private static Path mysqlConnectorJar() {
    try {
      return Paths.get(com.mysql.cj.jdbc.Driver.class.getProtectionDomain()
          .getCodeSource().getLocation().toURI());
    } catch (URISyntaxException error) {
      throw new IllegalStateException("Cannot locate MySQL Connector/J for Hive IT", error);
    }
  }

  private void persistLogs() {
    Path directory = Paths.get("target", "it-logs");
    try {
      Files.createDirectories(directory);
      if (hive != null) {
        saveHiveLogs(directory.resolve("hive-" + VERSIONS.version("hive") + ".log"), hive);
      }
      if (metastore != null) {
        saveHiveLogs(directory.resolve("hive-metastore-" + VERSIONS.version("hive") + ".log"), metastore);
      }
      if (gravitino != null) {
        saveGravitinoLogs(directory.resolve("gravitino-hive-1.3.1.log"));
      }
      if (ldapHive != null) {
        saveHiveLogs(directory.resolve("hive-" + VERSIONS.version("hive") + "-ldap-tls.log"), ldapHive);
      }
      if (ldap != null) {
        Files.writeString(directory.resolve("openldap-1.5.0.log"), ldap.getLogs(),
            StandardCharsets.UTF_8);
      }
      if (mysql != null) {
        Files.writeString(directory.resolve("hive-mysql-8.4.10.log"), mysql.getLogs(),
            StandardCharsets.UTF_8);
      }
    } catch (Exception error) {
      LOG.warn("Failed to persist Hive IT container logs: {}", error.getMessage());
    }
  }

  private void saveHiveLogs(Path path, GenericContainer<?> container) throws Exception {
    String logs = container.getLogs();
    try {
      var diagnostics = container.execInContainer(
          "sh", "-lc",
          "find /tmp/hive /opt/hive/logs -maxdepth 6 -type f -print " +
              "-exec tail -n 300 {} \\; 2>/dev/null");
      logs += "\n--- Hive diagnostic files ---\n" + diagnostics.getStdout()
          + diagnostics.getStderr();
    } catch (Exception error) {
      logs += "\nUnable to collect Hive diagnostic files: " + error.getMessage();
    }
    Files.writeString(path, logs, StandardCharsets.UTF_8);
  }

  private void saveGravitinoLogs(Path path) throws Exception {
    String logs = gravitino.getLogs();
    try {
      var diagnostics = gravitino.execInContainer(
          "sh", "-lc",
          "find /opt/gravitino/logs -maxdepth 3 -type f -print " +
              "-exec tail -n 500 {} \\; 2>/dev/null");
      logs += "\n--- Gravitino diagnostic files ---\n" + diagnostics.getStdout()
          + diagnostics.getStderr();
    } catch (Exception error) {
      logs += "\nUnable to collect Gravitino diagnostic files: " + error.getMessage();
    }
    Files.writeString(path, logs, StandardCharsets.UTF_8);
  }
}
