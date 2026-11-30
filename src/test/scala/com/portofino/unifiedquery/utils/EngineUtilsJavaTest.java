package com.portofino.unifiedquery.utils;

import com.portofino.unifiedquery.connector.ClickHouseEngine$;

public class EngineUtilsJavaTest {

    private static final String TEST_DB = "test";
    private static final String TEST_TABLE = "test_java_suite";

    public static void main(String[] args) {
        System.out.println("========== EngineUtilsJava Java Test ==========");

        try {
            testQuery();
            testQueryWithParams();
            testExecuteDDL();
            testInsert();
            testInsertLarge();
            testVerifyInsert();
            testQueryWithParamFilter();
            testExecuteDrop();
        } finally {
            EngineUtilsJava.execute(ClickHouseEngine$.MODULE$,
                "DROP TABLE IF EXISTS " + TEST_DB + "." + TEST_TABLE);
            System.out.println("========== Done ==========");
        }
    }

    static void testQuery() {
        System.out.println("\n[1] query - test");
        long t0 = System.currentTimeMillis();
        String json = EngineUtilsJava.query(ClickHouseEngine$.MODULE$, "SELECT 1 AS num");
        System.out.println("[" + (System.currentTimeMillis() - t0) + "ms] " + json);
    }

    static void testQueryWithParams() {
        System.out.println("\n[2] query - test");
        String json = EngineUtilsJava.query(ClickHouseEngine$.MODULE$,
            "SELECT ? AS col1, ? AS col2",
            new Object[]{42, "hello"});
        System.out.println(json);
    }

    static void testExecuteDDL() {
        System.out.println("\n[3] execute - createtable");
        EngineUtilsJava.execute(ClickHouseEngine$.MODULE$,
            "DROP TABLE IF EXISTS " + TEST_DB + "." + TEST_TABLE);
        int rows = EngineUtilsJava.execute(ClickHouseEngine$.MODULE$,
            "CREATE TABLE IF NOT EXISTS " + TEST_DB + "." + TEST_TABLE
                + " (id UInt32, name String, age UInt32) ENGINE = MergeTree() ORDER BY id");
        System.out.println("CREATE TABLE affected: " + rows);
    }

    static void testInsert() {
        System.out.println("\n[4] insert - batchless");
        long t0 = System.currentTimeMillis();
        long count = EngineUtilsJava.insert(ClickHouseEngine$.MODULE$, TEST_DB, TEST_TABLE,
            new String[]{"id", "name", "age"},
            new Object[][]{
                {1, "cust_1", 25},
                {2, "cust_2", 30},
                {3, "cust_3", 28},
                {4, "cust_4", 35},
                {5, "cust_5", 22}
            });
        System.out.println("[" + (System.currentTimeMillis() - t0) + "ms] Inserted: " + count);
    }

    static void testInsertLarge() {
        System.out.println("\n[5] insert - batchbig");
        Object[][] data = new Object[10000][3];
        for (int i = 0; i < 10000; i++) {
            data[i] = new Object[]{i + 100, "user_" + i, 20 + (i % 50)};
        }
        long t0 = System.currentTimeMillis();
        long count = EngineUtilsJava.insert(ClickHouseEngine$.MODULE$, TEST_DB, TEST_TABLE,
            new String[]{"id", "name", "age"},
            data, 2000, 4);
        System.out.println("[" + (System.currentTimeMillis() - t0) + "ms] Inserted (10000 rows): " + count);
    }

    static void testVerifyInsert() {
        System.out.println("\n[6] query - verity");
        long t0 = System.currentTimeMillis();
        String countJson = EngineUtilsJava.query(ClickHouseEngine$.MODULE$,
            "SELECT count(*) AS cnt FROM " + TEST_DB + "." + TEST_TABLE);
        System.out.println("[" + (System.currentTimeMillis() - t0) + "ms] " + countJson);

        String rowsJson = EngineUtilsJava.query(ClickHouseEngine$.MODULE$,
            "SELECT * FROM " + TEST_DB + "." + TEST_TABLE + " LIMIT 5");
        System.out.println("First 5 rows: " + rowsJson);
    }

    static void testQueryWithParamFilter() {
        System.out.println("\n[7] query - verity");
        String json = EngineUtilsJava.query(ClickHouseEngine$.MODULE$,
            "SELECT * FROM " + TEST_DB + "." + TEST_TABLE + " WHERE age > ? LIMIT 3",
            new Object[]{30});
        System.out.println(json);
    }

    static void testExecuteDrop() {
        System.out.println("\n[8] execute - createtable and drop");
        EngineUtilsJava.execute(ClickHouseEngine$.MODULE$,
            "CREATE TABLE IF NOT EXISTS " + TEST_DB + "." + TEST_TABLE + "_tmp (id UInt32) ENGINE = MergeTree() ORDER BY id");
        System.out.println(TEST_TABLE + "_tmp created");

        int rows = EngineUtilsJava.execute(ClickHouseEngine$.MODULE$,
            "DROP TABLE IF EXISTS " + TEST_DB + "." + TEST_TABLE + "_tmp");
        System.out.println(TEST_TABLE + "_tmp dropped, affected: " + rows);
        int row2s = EngineUtilsJava.execute(ClickHouseEngine$.MODULE$,
                "DROP TABLE IF EXISTS " + TEST_DB + "." + TEST_TABLE);
        System.out.println(TEST_TABLE + " dropped, affected: " + row2s);
    }
}
