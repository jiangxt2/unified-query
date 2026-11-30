package com.portofino.unifiedquery.metadata;

import scala.Option;

/** Compile-time coverage for the public metadata resolver API from Java. */
public final class MetadataResolverJavaCompatibility {
    private MetadataResolverJavaCompatibility() {
    }

    static MetadataResolver createDirectHiveResolver() {
        DirectMetadataConfig direct = new DirectMetadataConfig(
            "hive",
            "127.0.0.1",
            10000,
            "reader",
            "secret",
            Option.apply("default"),
            Option.apply("hive")
        );
        MetadataResolverConfig config = new MetadataResolverConfig(
            DirectOnly$.MODULE$,
            Option.apply(direct),
            Option.empty()
        );
        return MetadataResolverFactory.newResolver(config);
    }

    static void exercisePublicApi(MetadataResolver resolver) {
        resolver.listCatalogs();
        resolver.listSchemas("hive");
        resolver.listSchemas("hive", false);
        resolver.listTables("hive", "default");
        resolver.loadTable("hive", "default", "events");
        resolver.listColumns("hive", "default", "events");
        resolver.getCatalogProperties("hive");
        resolver.listDatabasePrivileges("hive");
        resolver.listPartitions("hive", "default", "events", 100);
        resolver.close();
    }
}
