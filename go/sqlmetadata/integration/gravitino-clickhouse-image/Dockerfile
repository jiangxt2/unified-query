FROM maven:3.9.11-eclipse-temurin-17 AS plugin

ARG GRAVITINO_VERSION=1.2.0
ARG CLICKHOUSE_JDBC_VERSION=0.7.1

COPY pom.xml /build/pom.xml
RUN mvn -q -f /build/pom.xml dependency:copy-dependencies \
    -Dgravitino.version=${GRAVITINO_VERSION} \
    -Dclickhouse.jdbc.version=${CLICKHOUSE_JDBC_VERSION} \
    -DoutputDirectory=/plugin-libs

FROM apache/gravitino:1.2.0

USER root
RUN mkdir -p \
    /root/gravitino/catalogs/jdbc-clickhouse/libs \
    /root/gravitino/catalogs/jdbc-clickhouse/conf
COPY --from=plugin /plugin-libs/ /root/gravitino/catalogs/jdbc-clickhouse/libs/
