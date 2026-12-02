#!/usr/bin/env bash
set -euo pipefail

repository="$HOME/.m2/repository"

resolve_jar() {
    mvn --batch-mode --no-transfer-progress \
        org.apache.maven.plugins:maven-dependency-plugin:3.6.1:get \
        -Dartifact="$1" -Dtransitive=false
    test -s "$repository/$2"
}

case "${1:-}" in
    hive-mysql)
        version="$(python3 -c '
import xml.etree.ElementTree as ET

root = ET.parse("pom.xml")
print(root.findtext("m:properties/m:mysql.version", "", {"m": "http://maven.apache.org/POM/4.0.0"}).strip())
')"
        test -n "$version"
        resolve_jar "com.mysql:mysql-connector-j:$version" \
            "com/mysql/mysql-connector-j/$version/mysql-connector-j-$version.jar"
        ;;
    gravitino-clickhouse)
        version="$(python3 -c 'import json; print(json.load(open("it-versions.json"))["gravitino"]["version"])')"
        gravitino_jar="org/apache/gravitino/gravitino-catalog-jdbc-clickhouse/$version/gravitino-catalog-jdbc-clickhouse-$version.jar"
        clickhouse_version=0.7.1
        clickhouse_jar="com/clickhouse/clickhouse-jdbc/$clickhouse_version/clickhouse-jdbc-$clickhouse_version-all.jar"
        resolve_jar "org.apache.gravitino:gravitino-catalog-jdbc-clickhouse:$version" "$gravitino_jar"
        resolve_jar "com.clickhouse:clickhouse-jdbc:$clickhouse_version:jar:all" "$clickhouse_jar"
        if [[ -n "${2:-}" ]]; then
            mkdir -p "$2"
            cp "$repository/$gravitino_jar" "$repository/$clickhouse_jar" "$2/"
        fi
        ;;
    lakehouse-postgres)
        version=42.7.3
        resolve_jar "org.postgresql:postgresql:$version" \
            "org/postgresql/postgresql/$version/postgresql-$version.jar"
        ;;
    *)
        echo "Usage: $0 {hive-mysql|gravitino-clickhouse [destination]|lakehouse-postgres}" >&2
        exit 2
        ;;
esac
