ARG GRAVITINO_VERSION=1.3.1
FROM apache/gravitino:${GRAVITINO_VERSION}
ARG GRAVITINO_VERSION

USER root
RUN mkdir -p /opt/gravitino/catalogs/jdbc-clickhouse/libs /opt/gravitino/catalogs/jdbc-clickhouse/conf \
    && for file in /opt/gravitino/catalogs/jdbc-mysql/libs/*; do \
      case "${file##*/}" in *jdbc-mysql*) ;; *) cp "$file" /opt/gravitino/catalogs/jdbc-clickhouse/libs/ ;; esac; \
    done
COPY gravitino-catalog-jdbc-clickhouse-${GRAVITINO_VERSION}.jar /opt/gravitino/catalogs/jdbc-clickhouse/libs/
COPY clickhouse-jdbc-0.7.1-all.jar /opt/gravitino/catalogs/jdbc-clickhouse/libs/
