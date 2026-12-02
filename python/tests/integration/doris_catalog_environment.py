"""Provision one Doris instance with real Hive and Iceberg tables for all SDKs."""

from __future__ import annotations

import logging
import secrets
from contextlib import closing, contextmanager

import docker

from .doris_container import DorisEnvironment
from .it_versions import IT_VERSIONS

logger = logging.getLogger(__name__)

HIVE_CATALOG = "hive_lake"
ICEBERG_CATALOG = "iceberg_lake"
TABLE = "customer_profile"
READER = "uq_catalog_reader"


def _start_metastore(client, network: str):
    image = IT_VERSIONS.image("hive")
    container = client.containers.create(
        image,
        name=f"uq-doris-catalog-hms-{secrets.token_hex(6)}",
        network=network,
        environment={
            "SERVICE_NAME": "metastore",
            "DB_DRIVER": "derby",
            "SERVICE_OPTS": "-Dhive.metastore.warehouse.dir=file:/tmp/uq_hms_warehouse",
        },
    )
    try:
        container.start()
    except Exception:
        container.remove(force=True, v=True)
        raise
    return container


def _prepare_catalogs(connection, metastore: str, password: str) -> None:
    with connection.cursor() as cursor:
        cursor.execute(
            "CREATE TABLE internal.test.customer_profile (id INT) "
            "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')"
        )
        for catalog, kind, prefix in (
            (HIVE_CATALOG, "hms", "hive"),
            (ICEBERG_CATALOG, "iceberg", "ice"),
        ):
            databases = (f"{prefix}_ads", f"{prefix}_dwd")
            iceberg = ", 'iceberg.catalog.type'='hms'" if kind == "iceberg" else ""
            warehouse = f"file:/tmp/uq_{prefix}_warehouse"
            cursor.execute(
                f"CREATE CATALOG {catalog} PROPERTIES ("
                f"'type'='{kind}', 'hive.metastore.uris'='thrift://{metastore}:9083', "
                f"'include_database_list'='{','.join(databases)}', 'warehouse'='{warehouse}'{iceberg})"
            )
            for database in databases:
                cursor.execute(
                    f"CREATE DATABASE {catalog}.{database} PROPERTIES ('location'='{warehouse}/{database}')"
                )
                cursor.execute(f"CREATE TABLE {catalog}.{database}.{TABLE} (id INT)")
            cursor.execute(f"CREATE TABLE {catalog}.{databases[0]}.customerxprofile (id INT)")
            cursor.execute(f"REFRESH CATALOG {catalog}")

        cursor.execute(f"CREATE USER '{READER}'@'%' IDENTIFIED BY %s", (password,))
        cursor.execute(f"GRANT SELECT_PRIV ON {HIVE_CATALOG}.hive_dwd.{TABLE} TO '{READER}'@'%'")
        cursor.execute(f"GRANT SELECT_PRIV ON {ICEBERG_CATALOG}.ice_dwd.{TABLE} TO '{READER}'@'%'")


@contextmanager
def doris_catalog_environment():
    environment = DorisEnvironment(local_images_only=True)
    password = secrets.token_urlsafe(24)
    try:
        endpoint = environment.start()
        with closing(docker.from_env()) as client:
            metastore = _start_metastore(client, environment.network_name)
            try:
                def ready() -> bool:
                    return metastore.exec_run(["bash", "-c", ": < /dev/tcp/127.0.0.1/9083"]).exit_code == 0

                environment._wait(ready, "Hive Metastore")
                with environment._connect(endpoint) as connection:
                    _prepare_catalogs(connection, metastore.name, password)
                logger.info("Created Doris internal, Hive and Iceberg table fixtures")
                yield {
                    "UQ_DORIS_CATALOG_IT_PORT": str(endpoint.port),
                    "UQ_DORIS_CATALOG_IT_PASSWORD": password,
                }
            finally:
                environment._save_logs("hms", metastore)
                metastore.remove(force=True, v=True)
    finally:
        environment.stop()
