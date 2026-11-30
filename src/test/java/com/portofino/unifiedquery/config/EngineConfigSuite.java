package com.portofino.unifiedquery.config;

import com.portofino.unifiedquery.connector.Engines;
import org.yaml.snakeyaml.Yaml;

import java.io.InputStream;
import java.util.Map;

/**
 * Engine configuration test suite.
 *
 */
public class EngineConfigSuite {
    public static void main(String[] args) {
        System.out.println(Engines.fromString("clickhouse"));

        Yaml yaml = new Yaml();
        InputStream input = EngineConfigSuite.class.getResourceAsStream("/application.yml");
        if (input == null) {
            throw new IllegalArgumentException("application.yml not found on classpath");
        }

        Map<String, Object> root = yaml.load(input);
        Map<String, Object> ck = (Map<String, Object>) root.get("clickhouse");

        ClickHouseConfig config = ClickHouseConfig$.MODULE$.apply(
            ck.get("host").toString(),
            ck.get("port").toString(),
            ck.get("username").toString(),
            ck.getOrDefault("password", "").toString(),
            ck.getOrDefault("protocol", "clickhouse").toString(),
            ck.getOrDefault("database", "default").toString()
        );

        System.out.println(DBConfigImplicits.toHikari(config));
    }
}
