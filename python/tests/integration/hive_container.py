"""Self-contained Hive 4.2.0 + MySQL 8.4.10 infrastructure for Python IT."""

from __future__ import annotations

import io
import json
import logging
import os
import socket
import tarfile
import tempfile
import time
import urllib.error
import urllib.request
import uuid
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from pathlib import Path

import docker
import mysql.connector
from impala.dbapi import connect

from tests.integration.it_versions import IT_VERSIONS

logger = logging.getLogger(__name__)

HS2_PORT = 10000
HMS_PORT = 9083
GRAVITINO_PORT = 8090
MYSQL_PORT = 3306
METASTORE_DB = "metastore_db"
LDAP_METASTORE_DB = "metastore_ldap"
LDAP_USER = "hiveuser"
LDAP_PASSWORD = "hive-password"
LDAP_ADMIN_USER = "hiveadmin"
LDAP_ADMIN_PASSWORD = "hive-admin-password"
METASTORE_WRITER = "hive"
METASTORE_WRITER_PASSWORD = "hive-metastore-it"
MYSQL_ROOT_PASSWORD = "hive-root-it"
SERVER_KEYSTORE_PASSWORD = "hive-it-keystore"
LDAP_HIVE_BOOTSTRAP = (
    "keytool -genkeypair -alias hiveserver2 -keyalg RSA -keysize 2048 "
    "-validity 2 -storetype JKS -keystore /opt/hive/conf/hs2-keystore.jks "
    f"-storepass {SERVER_KEYSTORE_PASSWORD} -keypass {SERVER_KEYSTORE_PASSWORD} "
    "-dname 'CN=localhost,OU=Unified Query IT,O=Example Organization' "
    "-ext 'SAN=dns:localhost,dns:host.docker.internal,ip:127.0.0.1' -noprompt "
    "&& exec /entrypoint.sh"
)


class _PermanentStartupError(RuntimeError):
    pass


@dataclass(frozen=True)
class HiveEndpoint:
    host: str
    hs2_port: int
    ldap_hs2_port: int
    ldap_ca_cert: Path
    metastore_container: str


@dataclass(frozen=True)
class HiveGravitinoEndpoint:
    host: str
    port: int
    metalake: str
    catalog: str


class HiveEnvironment:
    def __init__(self, startup_timeout: float = 240.0) -> None:
        self.startup_timeout = startup_timeout
        self._client = None
        self._network = None
        self._mysql = None
        self._hive = None
        self._metastore = None
        self._gravitino = None
        self._gravitino_endpoint = None
        self._ldap = None
        self._ldap_hive = None
        self._ldap_ca_cert = None

    def start(self) -> HiveEndpoint:
        suffix = uuid.uuid4().hex[:12]
        try:
            self._client = docker.from_env()
            self._client.ping()
            self._network = self._client.networks.create(f"uq-py-hive-{suffix}")
            self._mysql = self._client.containers.create(
                IT_VERSIONS.image("mysql"),
                name=f"uq-py-hive-mysql-{suffix}",
                environment={
                    "MYSQL_ROOT_PASSWORD": MYSQL_ROOT_PASSWORD,
                    "MYSQL_DATABASE": METASTORE_DB,
                    "MYSQL_USER": METASTORE_WRITER,
                    "MYSQL_PASSWORD": METASTORE_WRITER_PASSWORD,
                },
                ports={f"{MYSQL_PORT}/tcp": None},
            )
            self._network.connect(self._mysql, aliases=["hive-mysql"])
            self._mysql.start()
            metastore_port = self._mapped_port(self._mysql, MYSQL_PORT)
            self._wait_mysql(metastore_port)
            self._prepare_ldap_metastore_database(metastore_port)

            repository = IT_VERSIONS.path.parent
            hive_site = repository / "src/test/resources/hive-3.1.3/hive-site.xml"
            hive_remote_site = repository / "src/test/resources/hive-3.1.3/hive-site-remote.xml"
            hive_ldap_site = repository / "src/test/resources/hive-3.1.3/hive-site-ldap.xml"
            ldap_user = repository / "src/test/resources/hive-3.1.3/ldap-user.ldif"
            ldap_acl = repository / "src/test/resources/hive-3.1.3/ldap-acl.ldif"
            connector_jar = self._mysql_connector_jar(repository / "pom.xml")
            self._ensure_image(IT_VERSIONS.image("ldap"))

            self._ldap = self._client.containers.create(
                IT_VERSIONS.image("ldap"),
                name=f"uq-py-hive-ldap-{suffix}",
                environment={
                    "LDAP_ORGANISATION": "Unified Query IT",
                    "LDAP_DOMAIN": "example.org",
                    "LDAP_ADMIN_PASSWORD": "ldap-admin-it",
                    "LDAP_TLS": "false",
                },
                ports={"389/tcp": None},
            )
            self._copy_file_to_container(
                self._ldap,
                ldap_user,
                "/container/service/slapd/assets/config/bootstrap/ldif/custom",
                "50-hive-user.ldif",
            )
            self._copy_file_to_container(self._ldap, ldap_acl, "/tmp", "ldap-acl.ldif")
            self._network.connect(self._ldap, aliases=["hive-ldap"])
            self._ldap.start()
            self._wait_ldap()
            self._configure_ldap_acl()
            self._assert_ldap_version()

            self._metastore = self._client.containers.create(
                IT_VERSIONS.image("hive"),
                name=f"uq-py-hive-metastore-{suffix}",
                environment={
                    "SERVICE_NAME": "metastore",
                    "DB_DRIVER": "mysql",
                    "HIVE_CUSTOM_CONF_DIR": "/tmp/uq-hive-conf",
                    "SERVICE_OPTS": "-Dhive.metastore.event.db.notification.api.auth=false",
                },
                ports={f"{HMS_PORT}/tcp": None},
                volumes={
                    str(hive_site): {"bind": "/tmp/uq-hive-conf/hive-site.xml", "mode": "ro"},
                    str(connector_jar): {
                        "bind": "/opt/hive/lib/mysql-connector-j.jar",
                        "mode": "ro",
                    },
                },
            )
            self._network.connect(self._metastore, aliases=["hive-metastore"])
            self._metastore.start()
            metastore_port = self._mapped_port(self._metastore, HMS_PORT)
            self._wait(
                lambda: self._port_is_open("127.0.0.1", metastore_port),
                "Hive Metastore",
            )
            metastore_result = self._metastore.exec_run(["/opt/hive/bin/hive", "--version"])
            metastore_output = (metastore_result.output or b"").decode("utf-8", errors="replace")
            if metastore_result.exit_code != 0 or IT_VERSIONS.version("hive") not in metastore_output:
                raise RuntimeError(f"Unexpected Hive Metastore runtime version: {metastore_output}")

            self._hive = self._client.containers.create(
                IT_VERSIONS.image("hive"),
                name=f"uq-py-hive-{suffix}",
                environment={
                    "SERVICE_NAME": "hiveserver2",
                    "DB_DRIVER": "mysql",
                    "HIVE_CUSTOM_CONF_DIR": "/tmp/uq-hive-conf",
                    "IS_RESUME": "true",
                },
                ports={f"{HS2_PORT}/tcp": None},
                volumes={
                    str(hive_remote_site): {"bind": "/tmp/uq-hive-conf/hive-site.xml", "mode": "ro"},
                },
            )
            self._network.connect(self._hive, aliases=["hive-server"])
            self._hive.start()
            hs2_port = self._mapped_port(self._hive, HS2_PORT)
            self._wait_hiveserver2(hs2_port)

            self._ldap_hive = self._client.containers.create(
                IT_VERSIONS.image("hive"),
                name=f"uq-py-hive-ldap-tls-{suffix}",
                environment={"SERVICE_NAME": "hiveserver2", "DB_DRIVER": "mysql",
                             "HIVE_CUSTOM_CONF_DIR": "/tmp/uq-hive-conf"},
                entrypoint=["sh", "-c"],
                command=[LDAP_HIVE_BOOTSTRAP],
                ports={f"{HS2_PORT}/tcp": None},
                volumes={
                    str(hive_ldap_site): {"bind": "/tmp/uq-hive-conf/hive-site.xml", "mode": "ro"},
                    str(connector_jar): {
                        "bind": "/opt/hive/lib/mysql-connector-j.jar",
                        "mode": "ro",
                    },
                },
            )
            self._network.connect(self._ldap_hive, aliases=["hive-server-ldap"])
            self._ldap_hive.start()
            ldap_hs2_port = self._mapped_port(self._ldap_hive, HS2_PORT)
            self._wait_ldap_hive_keystore()
            self._ldap_ca_cert = self._export_ldap_hive_certificate(suffix)
            self._wait_authenticated_hiveserver2(ldap_hs2_port, self._ldap_ca_cert)

            result = self._hive.exec_run(["/opt/hive/bin/hive", "--version"])
            output = (result.output or b"").decode("utf-8", errors="replace")
            if result.exit_code != 0 or IT_VERSIONS.version("hive") not in output:
                raise RuntimeError(f"Unexpected Hive runtime version: {output}")
            ldap_result = self._ldap_hive.exec_run(["/opt/hive/bin/hive", "--version"])
            ldap_output = (ldap_result.output or b"").decode("utf-8", errors="replace")
            if ldap_result.exit_code != 0 or IT_VERSIONS.version("hive") not in ldap_output:
                raise RuntimeError(f"Unexpected LDAP Hive runtime version: {ldap_output}")
            logger.info(
                "Hive IT ready: Hive=%s MySQL=%s OpenLDAP=%s",
                IT_VERSIONS.version("hive"),
                IT_VERSIONS.version("mysql"),
                IT_VERSIONS.version("ldap"),
            )
            return HiveEndpoint(
                "127.0.0.1",
                hs2_port,
                ldap_hs2_port,
                self._ldap_ca_cert,
                self._mysql.name,
            )
        except Exception:
            self.stop()
            raise

    def start_gravitino(self) -> HiveGravitinoEndpoint:
        if self._gravitino_endpoint is not None:
            return self._gravitino_endpoint
        if self._client is None or self._network is None or self._metastore is None or self._hive is None:
            raise RuntimeError("Hive environment must be started before Gravitino")
        suffix = uuid.uuid4().hex[:12]
        try:
            self._gravitino = self._client.containers.create(
                IT_VERSIONS.image("gravitino"),
                name=f"uq-py-hive-gravitino-{suffix}",
                ports={f"{GRAVITINO_PORT}/tcp": None},
            )
            self._network.connect(self._gravitino, aliases=["gravitino"])
            self._gravitino.start()
            endpoint = HiveGravitinoEndpoint(
                "127.0.0.1",
                self._mapped_port(self._gravitino, GRAVITINO_PORT),
                "python_hive_it_metalake",
                "hive_catalog",
            )
            self._wait(lambda: self._gravitino_is_ready(endpoint), "Gravitino")
            expected_jar = f"/opt/gravitino/libs/gravitino-server-{IT_VERSIONS.version('gravitino')}.jar"
            result = self._gravitino.exec_run(["test", "-f", expected_jar])
            if result.exit_code != 0:
                raise RuntimeError(f"Gravitino runtime distribution lacks {expected_jar}")
            self._post_json(
                f"http://{endpoint.host}:{endpoint.port}/api/metalakes",
                {"name": endpoint.metalake, "comment": "Python Hive metadata IT metalake"},
            )
            self._post_json(
                f"http://{endpoint.host}:{endpoint.port}/api/metalakes/{endpoint.metalake}/catalogs",
                {
                    "name": endpoint.catalog,
                    "type": "RELATIONAL",
                    "provider": "hive",
                    "comment": "Python Hive metadata IT catalog",
                    "properties": {
                        "metastore.uris": "thrift://hive-metastore:9083",
                        "impersonation-enable": "false",
                        "gravitino.bypass.hive.metastore.client.capability.check": "false",
                    },
                },
            )
            self._gravitino_endpoint = endpoint
            return endpoint
        except Exception:
            self._stop_gravitino()
            raise

    def stop(self) -> None:
        self._stop_gravitino()
        for name, container in (
            ("hive-ldap-tls", self._ldap_hive),
            ("hive", self._hive),
            ("metastore", self._metastore),
            ("ldap", self._ldap),
            ("mysql", self._mysql),
        ):
            if container is None:
                continue
            self._save_logs(name, container)
            try:
                container.remove(force=True)
            except Exception:
                logger.exception("Failed to remove owned %s IT container", name)
        self._hive = None
        self._metastore = None
        self._ldap_hive = None
        self._ldap = None
        self._mysql = None
        if self._network is not None:
            try:
                self._network.remove()
            except Exception:
                logger.exception("Failed to remove owned Hive IT network")
        self._network = None
        if self._client is not None:
            self._client.close()
        self._client = None
        self._ldap_ca_cert = None

    def _stop_gravitino(self) -> None:
        for name, container in (("gravitino", self._gravitino),):
            if container is None:
                continue
            self._save_logs(name, container)
            try:
                container.remove(force=True)
            except Exception:
                logger.exception("Failed to remove owned %s IT container", name)
        self._gravitino = None
        self._gravitino_endpoint = None

    @staticmethod
    def _port_is_open(host: str, port: int) -> bool:
        with socket.create_connection((host, port), timeout=3):
            return True

    @staticmethod
    def _gravitino_is_ready(endpoint: HiveGravitinoEndpoint) -> bool:
        with urllib.request.urlopen(f"http://{endpoint.host}:{endpoint.port}/api/metalakes", timeout=3) as response:
            return response.status == 200

    @staticmethod
    def _post_json(url: str, body: dict) -> None:
        request = urllib.request.Request(
            url,
            data=json.dumps(body).encode("utf-8"),
            method="POST",
            headers={
                "Content-Type": "application/json",
                "Accept": "application/vnd.gravitino.v1+json",
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=15) as response:
                if response.status != 200:
                    raise RuntimeError(f"POST {url} returned {response.status}")
        except urllib.error.HTTPError as error:
            detail = error.read(4096).decode("utf-8", errors="replace")
            raise RuntimeError(f"POST {url} failed with {error.code}: {detail}") from error

    def _wait_mysql(self, port: int) -> None:
        def check() -> bool:
            connection = mysql.connector.connect(
                host="127.0.0.1",
                port=port,
                user=METASTORE_WRITER,
                password=METASTORE_WRITER_PASSWORD,
                database=METASTORE_DB,
                connection_timeout=3,
                ssl_disabled=False,
            )
            try:
                cursor = connection.cursor()
                try:
                    cursor.execute("SELECT VERSION()")
                    version = str(cursor.fetchone()[0])
                    if IT_VERSIONS.version("mysql") not in version:
                        raise RuntimeError(f"Unexpected MySQL runtime version: {version}")
                    return True
                finally:
                    cursor.close()
            finally:
                connection.close()

        self._wait(check, "Hive metastore MySQL")

    def _wait_hiveserver2(self, port: int) -> None:
        def check() -> bool:
            connection = connect(
                host="127.0.0.1",
                port=port,
                database="default",
                auth_mechanism="PLAIN",
                user="root",
                password="hive",
                timeout=3,
            )
            try:
                cursor = connection.cursor()
                try:
                    cursor.execute("SELECT 1")
                    cursor.fetchall()
                finally:
                    cursor.close()
            finally:
                connection.close()
            return True

        self._wait(check, "HiveServer2")

    def _wait_authenticated_hiveserver2(self, port: int, ca_cert: Path) -> None:
        def check() -> bool:
            try:
                connection = connect(
                    host="127.0.0.1",
                    port=port,
                    database="default",
                    auth_mechanism="PLAIN",
                    user=LDAP_USER,
                    password=LDAP_PASSWORD,
                    timeout=3,
                    use_ssl=True,
                    ca_cert=str(ca_cert),
                    verify_cert=True,
                )
            except Exception as error:
                if "Error validating the login" in str(error):
                    raise _PermanentStartupError("LDAP HiveServer2 rejected the configured IT identity") from error
                raise
            try:
                cursor = connection.cursor()
                try:
                    cursor.execute("SELECT 1")
                    cursor.fetchall()
                finally:
                    cursor.close()
            finally:
                connection.close()
            return True

        self._wait(check, "LDAP HiveServer2 over TLS")

    def _wait_ldap_hive_keystore(self) -> None:
        def check() -> bool:
            self._ldap_hive.reload()
            if self._ldap_hive.status == "exited":
                logs = self._ldap_hive.logs().decode("utf-8", errors="replace")
                raise RuntimeError(f"LDAP HiveServer2 exited before creating its keystore: {logs}")
            result = self._ldap_hive.exec_run(
                [
                    "sh",
                    "-c",
                    "test -f /opt/hive/conf/hs2-keystore.jks "
                    "&& grep -q 'Service:HiveServer2 is started' /tmp/hive/hive.log",
                ]
            )
            return result.exit_code == 0

        self._wait(check, "LDAP HiveServer2 TLS service")

    def _wait_ldap(self) -> None:
        def check() -> bool:
            result = self._ldap.exec_run(
                [
                    "ldapwhoami",
                    "-x",
                    "-H",
                    "ldap://127.0.0.1:389",
                    "-D",
                    f"uid={LDAP_USER},ou=people,dc=example,dc=org",
                    "-w",
                    LDAP_PASSWORD,
                ]
            )
            return result.exit_code == 0

        self._wait(check, "OpenLDAP")

    def _configure_ldap_acl(self) -> None:
        result = self._ldap.exec_run(["ldapmodify", "-Y", "EXTERNAL", "-H", "ldapi:///", "-f", "/tmp/ldap-acl.ldif"])
        if result.exit_code != 0:
            output = (result.output or b"").decode("utf-8", errors="replace")
            raise RuntimeError(f"Failed to configure OpenLDAP test ACL: {output}")

    def _assert_ldap_version(self) -> None:
        result = self._ldap.exec_run(["slapd", "-VV"])
        output = (result.output or b"").decode("utf-8", errors="replace")
        # slapd -VV prints its build version and exits with 1 because it does not start the daemon.
        if IT_VERSIONS.version("ldap") not in output:
            raise RuntimeError(f"Unexpected OpenLDAP runtime version: {output}")

    def _wait(self, check, service: str) -> None:
        deadline = time.monotonic() + self.startup_timeout
        last_error = None
        while time.monotonic() < deadline:
            try:
                if check():
                    return
            except _PermanentStartupError:
                raise
            except Exception as error:
                last_error = error
            time.sleep(1)
        raise RuntimeError(f"{service} did not become ready: {last_error}")

    @staticmethod
    def _prepare_ldap_metastore_database(port: int) -> None:
        connection = mysql.connector.connect(
            host="127.0.0.1",
            port=port,
            user="root",
            password=MYSQL_ROOT_PASSWORD,
            connection_timeout=5,
            ssl_disabled=False,
        )
        try:
            cursor = connection.cursor()
            try:
                cursor.execute(f"CREATE DATABASE IF NOT EXISTS {LDAP_METASTORE_DB}")
                cursor.execute(f"GRANT ALL PRIVILEGES ON {LDAP_METASTORE_DB}.* TO '{METASTORE_WRITER}'@'%'")
            finally:
                cursor.close()
        finally:
            connection.close()

    def _export_ldap_hive_certificate(self, suffix: str) -> Path:
        result = self._ldap_hive.exec_run(
            [
                "keytool",
                "-exportcert",
                "-rfc",
                "-alias",
                "hiveserver2",
                "-keystore",
                "/opt/hive/conf/hs2-keystore.jks",
                "-storepass",
                SERVER_KEYSTORE_PASSWORD,
            ]
        )
        if result.exit_code != 0:
            output = (result.output or b"").decode("utf-8", errors="replace")
            raise RuntimeError(f"Failed to export HiveServer2 test certificate: {output}")
        path = Path(tempfile.gettempdir()) / f"unified-query-hive-ca-{suffix}.pem"
        path.write_bytes(result.output)
        return path

    @staticmethod
    def _mysql_connector_jar(pom: Path) -> Path:
        root = ET.parse(pom).getroot()
        namespace = {"m": "http://maven.apache.org/POM/4.0.0"}
        version = root.findtext("m:properties/m:mysql.version", namespaces=namespace)
        if not version:
            raise RuntimeError(f"Cannot resolve mysql.version from {pom}")
        jar = Path.home() / ".m2/repository/com/mysql/mysql-connector-j" / version / f"mysql-connector-j-{version}.jar"
        if not jar.is_file():
            raise RuntimeError(f"MySQL Connector/J is missing; run Maven dependency resolution: {jar}")
        return jar

    @staticmethod
    def _mapped_port(container, port: int) -> int:
        container.reload()
        mapping = container.attrs["NetworkSettings"]["Ports"][f"{port}/tcp"]
        return int(mapping[0]["HostPort"])

    def _ensure_image(self, image: str) -> None:
        try:
            self._client.images.get(image)
        except docker.errors.ImageNotFound:
            logger.info("Pulling missing IT image %s", image)
            self._client.images.pull(image)

    @staticmethod
    def _copy_file_to_container(container, source: Path, destination: str, name: str) -> None:
        payload = source.read_bytes()
        archive = io.BytesIO()
        with tarfile.open(fileobj=archive, mode="w") as bundle:
            member = tarfile.TarInfo(name)
            member.size = len(payload)
            member.mode = 0o644
            bundle.addfile(member, io.BytesIO(payload))
        archive.seek(0)
        if not container.put_archive(destination, archive.read()):
            raise RuntimeError(f"Failed to copy {source} into {container.name}")

    @staticmethod
    def _save_logs(name: str, container) -> None:
        try:
            directory = Path(os.getenv("UQ_IT_LOG_DIR", "/tmp/unified-query-it-logs"))
            directory.mkdir(parents=True, exist_ok=True)
            (directory / f"python-hive-{name}.log").write_bytes(container.logs())
        except Exception:
            logger.exception("Failed to save %s logs", name)


__all__ = [
    "HiveEndpoint",
    "HiveEnvironment",
    "HiveGravitinoEndpoint",
    "LDAP_PASSWORD",
    "LDAP_ADMIN_PASSWORD",
    "LDAP_ADMIN_USER",
    "LDAP_USER",
    "METASTORE_DB",
]
