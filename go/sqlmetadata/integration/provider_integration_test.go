//go:build integration

package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/ClickHouse/clickhouse-go/v2"
	chproto "github.com/ClickHouse/clickhouse-go/v2/lib/proto"
	"github.com/docker/go-connections/nat"
	_ "github.com/go-sql-driver/mysql"
	uq "github.com/jiangxt2/unified-query/go/v2"
	"github.com/jiangxt2/unified-query/go/v2/internal/itversions"
	"github.com/jiangxt2/unified-query/go/v2/metadatafactory"
	"github.com/jiangxt2/unified-query/go/v2/sqlmetadata"
	_ "github.com/lib/pq"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	testDatabase = "unified_query_test"
	testUser     = "unified_query"
)

type databaseResource struct {
	db                    *sql.DB
	host                  string
	port                  int
	username              string
	password              string
	database              string
	containers            []testcontainers.Container
	network               testcontainers.Network
	gravitino             testcontainers.Container
	gravitinoEndpoint     string
	gravitinoAuthEndpoint string
	gravitinoMetalake     string
	gravitinoCatalog      string
	once                  sync.Once
}

func (r *databaseResource) close(t *testing.T, name string) {
	t.Helper()
	r.once.Do(func() {
		if r.db != nil {
			_ = r.db.Close()
		}
		for index := len(r.containers) - 1; index >= 0; index-- {
			container := r.containers[index]
			saveLogs(context.Background(), t, fmt.Sprintf("%s-%d", name, index), container)
			_ = container.Terminate(context.Background())
		}
		if r.network != nil {
			_ = r.network.Remove(context.Background())
		}
	})
}

type databaseCase struct {
	name        string
	engine      string
	schema      string
	createTable string
	dropTable   string
	start       func(context.Context, *testing.T, *itversions.Manifest) *databaseResource
}

func TestRealSQLMetadataProviders(t *testing.T) {
	versions, err := itversions.Load()
	if err != nil {
		t.Fatal(err)
	}
	cases := []databaseCase{
		{
			name: "clickhouse", engine: sqlmetadata.EngineClickHouse, schema: "default",
			createTable: "CREATE TABLE uq_go_metadata (id UInt64 COMMENT 'identifier', name Nullable(String)) " +
				"ENGINE=MergeTree ORDER BY id COMMENT 'people'",
			dropTable: "DROP TABLE IF EXISTS uq_go_metadata", start: startClickHouse,
		},
		{
			name: "doris", engine: sqlmetadata.EngineDoris, schema: "test",
			createTable: "CREATE TABLE uq_go_metadata (id BIGINT NOT NULL COMMENT 'identifier', name VARCHAR(64)) " +
				"DUPLICATE KEY(id) COMMENT 'people' DISTRIBUTED BY HASH(id) BUCKETS 1 " +
				"PROPERTIES ('replication_num'='1')",
			dropTable: "DROP TABLE IF EXISTS uq_go_metadata", start: startDoris,
		},
		{
			name: "mysql", engine: sqlmetadata.EngineMySQL, schema: testDatabase,
			createTable: "CREATE TABLE uq_go_metadata (id BIGINT PRIMARY KEY COMMENT 'identifier', name VARCHAR(64)) COMMENT='people'",
			dropTable:   "DROP TABLE IF EXISTS uq_go_metadata", start: startMySQL,
		},
		{
			name: "postgresql", engine: sqlmetadata.EnginePostgreSQL, schema: "public",
			createTable: "CREATE TABLE uq_go_metadata (id BIGINT PRIMARY KEY, name VARCHAR(64)); " +
				"COMMENT ON TABLE uq_go_metadata IS 'people'; COMMENT ON COLUMN uq_go_metadata.id IS 'identifier'",
			dropTable: "DROP TABLE IF EXISTS uq_go_metadata", start: startPostgreSQL,
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer cancel()
			resource := testCase.start(ctx, t, versions)
			t.Cleanup(func() { resource.close(t, testCase.name) })
			if _, err := resource.db.ExecContext(ctx, testCase.dropTable); err != nil {
				t.Fatal(err)
			}
			if _, err := resource.db.ExecContext(ctx, testCase.createTable); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _, _ = resource.db.Exec(testCase.dropTable) })

			if testCase.engine == sqlmetadata.EngineMySQL || testCase.engine == sqlmetadata.EngineDoris {
				detected, err := sqlmetadata.New(resource.db, sqlmetadata.Config{
					Engine: testCase.engine, LogicalCatalog: "detected_catalog",
				})
				if err != nil {
					t.Fatal(err)
				}
				schemas, err := detected.ListSchemas(ctx, "detected_catalog")
				if err != nil || !hasSchemaNamed(schemas, testCase.schema) {
					t.Fatalf("unexpected detected schema: %#v, error=%v", schemas, err)
				}
			}

			provider, err := sqlmetadata.New(resource.db, sqlmetadata.Config{
				Engine: testCase.engine, LogicalCatalog: "catalog", DefaultSchema: testCase.schema,
			})
			if err != nil {
				t.Fatal(err)
			}
			catalogs, err := provider.ListCatalogs(ctx)
			if err != nil || len(catalogs) != 1 {
				t.Fatalf("unexpected catalogs: %#v, error=%v", catalogs, err)
			}
			if catalogs[0].Properties["engine"] != testCase.engine ||
				catalogs[0].Properties["metadataTransport"] != "sql" {
				t.Fatalf("unexpected direct catalog properties: %#v", catalogs[0].Properties)
			}
			schemas, err := provider.ListSchemas(ctx, "catalog")
			if err != nil || !hasSchemaNamed(schemas, testCase.schema) {
				t.Fatalf("unexpected schemas: %#v, error=%v", schemas, err)
			}
			businessSchemas, err := provider.ListSchemas(ctx, "catalog", false)
			if err != nil || !hasSchemaNamed(businessSchemas, testCase.schema) {
				t.Fatalf("unexpected non-system schemas: %#v, error=%v", businessSchemas, err)
			}
			for _, schema := range businessSchemas {
				if isKnownSystemSchema(testCase.engine, schema.Name) {
					t.Fatalf("system schema %q was returned when excluded", schema.Name)
				}
			}
			tables, err := provider.ListTables(ctx, "catalog", testCase.schema)
			if err != nil || !containsTable(tables, "uq_go_metadata") {
				t.Fatalf("unexpected tables: %#v, error=%v", tables, err)
			}
			table, err := provider.LoadTable(ctx, "catalog", testCase.schema, "uq_go_metadata")
			if err != nil {
				t.Fatal(err)
			}
			if table.Comment != "people" || len(table.Columns) != 2 || table.Columns[0].Name != "id" {
				t.Fatalf("unexpected table metadata: %#v", table)
			}
			if table.Columns[0].Comment != "identifier" ||
				(testCase.engine != sqlmetadata.EngineDoris && !table.Columns[0].PrimaryKey) {
				t.Fatalf("unexpected primary key metadata: %#v", table.Columns[0])
			}

			if testCase.engine == sqlmetadata.EngineClickHouse {
				assertClickHousePrivilegeMatrix(ctx, t, versions, resource)
				assertClickHouseGravitinoConsistency(ctx, t, testCase, resource)
			}
			if testCase.engine == sqlmetadata.EngineDoris {
				assertDorisMetadataContract(ctx, t, resource)
				assertDorisFEFailover(ctx, t, resource)
			}
			if testCase.engine == sqlmetadata.EngineMySQL {
				assertMySQLLowPrivilegeMetadata(ctx, t, resource)
			}
			assertFactoryFallback(ctx, t, testCase, resource)
		})
	}
}

func assertDorisFEFailover(ctx context.Context, t *testing.T, resource *databaseResource) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	unavailable := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	available := net.JoinHostPort(resource.host, strconv.Itoa(resource.port))
	for _, test := range []struct {
		name, host, user, database string
		class                      uq.MetadataErrorClass
	}{
		{"fallback", unavailable + "," + available, resource.username, resource.database, ""},
		{"all_unavailable", unavailable + "," + unavailable, resource.username, resource.database, uq.MetadataNetwork},
		{"authentication", available + "," + unavailable, "uq_missing_failover_user", resource.database, uq.MetadataAuthentication},
		{"missing_database", available + "," + unavailable, resource.username, "uq_missing_failover_database", uq.MetadataNotFound},
	} {
		t.Run(test.name, func(t *testing.T) {
			resolver, err := metadatafactory.NewResolver(uq.MetadataResolverConfig{
				Mode: uq.DirectOnly, Direct: &uq.DirectMetadataConfig{
					Engine: uq.EngineDoris, Host: test.host, Port: resource.port,
					Username: test.user, Password: resource.password, Database: test.database, Catalog: "failover",
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = resolver.Close() })
			result, err := resolver.LoadTable(ctx, "failover", "test", "uq_go_metadata")
			if test.class == "" {
				if err != nil || result.Data.Name != "uq_go_metadata" {
					t.Fatalf("fallback metadata: %#v, error=%v", result.Data, err)
				}
			} else {
				var failure *uq.MetadataError
				if !errors.As(err, &failure) || failure.Class != test.class {
					t.Fatalf("expected %s, got %v", test.class, err)
				}
			}
		})
	}
}

func assertDorisMetadataContract(ctx context.Context, t *testing.T, resource *databaseResource) {
	t.Helper()
	statements := []string{
		"DROP TABLE IF EXISTS test.uq_go_metadata_complex",
		"DROP TABLE IF EXISTS test.`table`",
		"CREATE TABLE test.uq_go_metadata_complex (" +
			"id BIGINT NOT NULL, values_array ARRAY<INT>, values_map MAP<STRING,INT>, value_struct STRUCT<a:INT>) " +
			"DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')",
		"CREATE TABLE test.`table` (`order id.name` BIGINT NOT NULL) " +
			"DUPLICATE KEY(`order id.name`) DISTRIBUTED BY HASH(`order id.name`) BUCKETS 1 " +
			"PROPERTIES ('replication_num'='1')",
	}
	for _, statement := range statements {
		if _, err := resource.db.ExecContext(ctx, statement); err != nil {
			t.Fatalf("Doris metadata fixture %q: %v", statement, err)
		}
	}
	defer func() {
		_, _ = resource.db.Exec("DROP TABLE IF EXISTS test.uq_go_metadata_complex")
		_, _ = resource.db.Exec("DROP TABLE IF EXISTS test.`table`")
	}()

	direct, err := sqlmetadata.New(resource.db, sqlmetadata.Config{
		Engine: "doris-instance", LogicalCatalog: "catalog", DefaultSchema: "test",
	})
	if err != nil {
		t.Fatal(err)
	}
	if direct.Engine() != sqlmetadata.EngineDoris {
		t.Fatalf("doris-instance exposed engine %q", direct.Engine())
	}
	directSchemas, err := direct.ListSchemas(ctx, "catalog")
	if err != nil || !containsClickHouseSchema(directSchemas, "test") {
		t.Fatalf("unexpected Doris instance schemas: %#v, error=%v", directSchemas, err)
	}
	directTables, err := direct.ListTables(ctx, "catalog", "test")
	if err != nil || !containsTable(directTables, "uq_go_metadata") || !containsTable(directTables, "table") {
		t.Fatalf("unexpected Doris instance tables: %#v, error=%v", directTables, err)
	}
	special, err := direct.LoadTable(ctx, "catalog", "test", "table")
	if err != nil || len(special.Columns) != 1 || special.Columns[0].Name != "order id.name" {
		t.Fatalf("Doris quoted identifier did not round-trip: %#v, error=%v", special, err)
	}
	complexTable, err := direct.LoadTable(ctx, "catalog", "test", "uq_go_metadata_complex")
	if err != nil {
		t.Fatal(err)
	}
	if len(complexTable.Columns) != 4 || !strings.HasPrefix(strings.ToLower(complexTable.Columns[1].DataType), "array") ||
		!strings.HasPrefix(strings.ToLower(complexTable.Columns[2].DataType), "map") ||
		!strings.HasPrefix(strings.ToLower(complexTable.Columns[3].DataType), "struct") {
		t.Fatalf("Doris complex types were corrupted: %#v", complexTable.Columns)
	}
	privileges, err := direct.ListDatabasePrivileges(ctx, "catalog")
	if err != nil {
		t.Fatal(err)
	}
	testPrivilege := findDatabasePrivilege(t, privileges, "test")
	if testPrivilege.CanSelect == nil || !*testPrivilege.CanSelect ||
		testPrivilege.CanInsert == nil || !*testPrivilege.CanInsert ||
		testPrivilege.CanUpdate == nil || !*testPrivilege.CanUpdate ||
		testPrivilege.CanDelete == nil || !*testPrivilege.CanDelete ||
		testPrivilege.CanCreateTable != nil || testPrivilege.CanCreateDistributedTable != nil {
		t.Fatalf("unexpected Doris root privilege mapping: %#v", testPrivilege)
	}
	encoded, err := json.Marshal(testPrivilege)
	if err != nil || !bytes.Contains(encoded, []byte(`"canCreateTable":null`)) ||
		!bytes.Contains(encoded, []byte(`"canCreateDistributedTable":null`)) {
		t.Fatalf("Doris unknown permissions did not remain JSON null: %s, error=%v", encoded, err)
	}
	assertDorisViewCommentPermissionExtraction(ctx, t, resource)

	gravitino := &uq.GravitinoMetadataProvider{
		Client: uq.NewGravitinoClient(uq.GravitinoConfig{
			URI: resource.gravitinoEndpoint, HTTPTimeout: 5 * time.Second,
		}),
		Metalake: resource.gravitinoMetalake,
	}
	gravitinoSchemas, err := gravitino.ListSchemas(ctx, resource.gravitinoCatalog)
	if err != nil {
		t.Fatal(err)
	}
	assertNamedSubset(t, "Doris schemas", schemaNames(gravitinoSchemas), schemaNames(directSchemas))
	gravitinoTables, err := gravitino.ListTables(ctx, resource.gravitinoCatalog, "test")
	if err != nil {
		t.Fatal(err)
	}
	assertNamedSubset(t, "Doris tables", tableNames(gravitinoTables), tableNames(directTables))
	directTable, err := direct.LoadTable(ctx, "catalog", "test", "uq_go_metadata")
	if err != nil {
		t.Fatal(err)
	}
	gravitinoTable, err := gravitino.LoadTable(ctx, resource.gravitinoCatalog, "test", "uq_go_metadata")
	if err != nil {
		t.Fatal(err)
	}
	if gravitinoTable.Type != directTable.Type {
		t.Fatalf("Doris common table mismatch: G=%#v D=%#v", gravitinoTable, directTable)
	}
	if directTable.Comment != "people" {
		t.Fatalf("Doris direct table comment was not preserved: %#v", directTable)
	}
	assertNamedSubset(t, "Doris columns", columnNames(gravitinoTable.Columns), columnNames(directTable.Columns))
	for _, column := range gravitinoTable.Columns {
		directColumn := findColumn(t, directTable.Columns, column.Name)
		if column.DataType != directColumn.DataType || column.Nullable != directColumn.Nullable ||
			column.Comment != directColumn.Comment {
			t.Fatalf("Doris common column mismatch for %q: G=%#v D=%#v", column.Name, column, directColumn)
		}
	}
}

func assertDorisViewCommentPermissionExtraction(
	ctx context.Context,
	t *testing.T,
	resource *databaseResource,
) {
	t.Helper()
	const (
		user = "uq_go_view_metadata"
		view = "uq_go_restricted_view"
	)
	secret := make([]byte, 12)
	if _, err := rand.Read(secret); err != nil {
		t.Fatalf("generate Doris view-user fixture password: %v", err)
	}
	password := hex.EncodeToString(secret)
	_, _ = resource.db.ExecContext(ctx, "DROP USER IF EXISTS '"+user+"'@'%'")
	_, _ = resource.db.ExecContext(ctx, "DROP VIEW IF EXISTS test."+view)
	defer func() {
		_, _ = resource.db.Exec("DROP USER IF EXISTS '" + user + "'@'%'")
		_, _ = resource.db.Exec("DROP VIEW IF EXISTS test." + view)
	}()
	if _, err := resource.db.ExecContext(ctx,
		"CREATE VIEW test."+view+" AS SELECT id, name FROM test.uq_go_metadata"); err != nil {
		t.Fatalf("create restricted Doris view fixture: %v", err)
	}
	if _, err := resource.db.ExecContext(ctx,
		"CREATE USER '"+user+"'@'%' IDENTIFIED BY '"+password+"'"); err != nil {
		t.Fatalf("create restricted Doris view user: %v", err)
	}
	if _, err := resource.db.ExecContext(ctx,
		"GRANT SELECT_PRIV ON internal.test."+view+" TO '"+user+"'@'%'"); err != nil {
		t.Fatalf("grant restricted Doris view permission: %v", err)
	}

	restrictedDB, err := sql.Open("mysql", fmt.Sprintf(
		"%s:%s@tcp(%s:%d)/test?parseTime=true", user, password, resource.host, resource.port))
	if err != nil {
		t.Fatal(err)
	}
	defer restrictedDB.Close()
	provider, err := sqlmetadata.New(restrictedDB, sqlmetadata.Config{
		Engine: "doris-instance", LogicalCatalog: "restricted", DefaultSchema: "test",
	})
	if err != nil {
		t.Fatal(err)
	}
	tables, err := provider.ListTables(ctx, "restricted", "test")
	if err != nil {
		t.Fatalf("extract structured Doris view permission error: %v", err)
	}
	for _, table := range tables {
		if table.Name == view {
			if table.Type != "VIEW" || table.Comment != "" {
				t.Fatalf("unexpected restricted Doris view metadata: %#v", table)
			}
			return
		}
	}
	t.Fatalf("restricted Doris view was not visible: %#v", tables)
}

func findDatabasePrivilege(
	t *testing.T,
	values []uq.DatabasePrivilegeMetadata,
	name string,
) uq.DatabasePrivilegeMetadata {
	t.Helper()
	for _, value := range values {
		if value.Name == name {
			return value
		}
	}
	t.Fatalf("missing database privilege %q in %#v", name, values)
	return uq.DatabasePrivilegeMetadata{}
}

func columnNames(values []uq.ColumnMetadata) []string {
	result := make([]string, 0, len(values))
	for _, value := range values {
		result = append(result, value.Name)
	}
	return result
}

func findColumn(t *testing.T, values []uq.ColumnMetadata, name string) uq.ColumnMetadata {
	t.Helper()
	for _, value := range values {
		if value.Name == name {
			return value
		}
	}
	t.Fatalf("missing column %q in %#v", name, values)
	return uq.ColumnMetadata{}
}

func assertFactoryFallback(ctx context.Context, t *testing.T, testCase databaseCase, resource *databaseResource) {
	t.Helper()
	direct := uq.DirectMetadataConfig{
		Engine: uq.MetadataEngine(testCase.engine), Host: resource.host, Port: resource.port,
		Username: resource.username, Password: resource.password,
		Database: resource.database, Catalog: "catalog",
	}
	if resource.gravitino != nil {
		direct.Catalog = resource.gravitinoCatalog
		gravitino := &uq.GravitinoMetadataConfig{
			Connection: uq.GravitinoConfig{
				URI: resource.gravitinoEndpoint, HTTPTimeout: 3 * time.Second,
			},
			Metalake: resource.gravitinoMetalake,
		}
		notFoundConfig := uq.MetadataResolverConfig{
			Mode:      uq.GravitinoThenDirect,
			Direct:    &uq.DirectMetadataConfig{},
			Gravitino: gravitino,
		}
		*notFoundConfig.Direct = direct
		notFoundConfig.Direct.Catalog = "uq_missing_catalog"
		notFoundResolver, err := metadatafactory.NewResolver(notFoundConfig)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = notFoundResolver.Close() })
		_, err = notFoundResolver.LoadTable(
			ctx, "uq_missing_catalog", testCase.schema, "uq_go_metadata")
		var metadataErr *uq.MetadataError
		if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataNotFound {
			t.Fatalf("real Gravitino not-found must fail closed, got %v", err)
		}

		healthyResolver, err := metadatafactory.NewResolver(uq.MetadataResolverConfig{
			Mode: uq.GravitinoThenDirect, Direct: &direct, Gravitino: gravitino,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = healthyResolver.Close() })
		healthyCatalogs, err := healthyResolver.ListCatalogs(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if healthyCatalogs.Source != uq.MetadataSourceGravitino || healthyCatalogs.Fallback ||
			len(healthyCatalogs.Data) != 1 || healthyCatalogs.Data[0].Name != direct.Catalog {
			t.Fatalf("unexpected healthy Gravitino catalogs: %#v", healthyCatalogs)
		}
		healthy, err := healthyResolver.LoadTable(
			ctx, direct.Catalog, testCase.schema, "uq_go_metadata")
		if err != nil {
			t.Fatal(err)
		}
		if healthy.Source != uq.MetadataSourceGravitino || healthy.Fallback || healthy.Data.Name != "uq_go_metadata" {
			t.Fatalf("unexpected healthy Gravitino result: %#v", healthy)
		}
		stopTimeout := 10 * time.Second
		if err := resource.gravitino.Stop(ctx, &stopTimeout); err != nil {
			t.Fatal(err)
		}
		fallbackCatalogs, err := healthyResolver.ListCatalogs(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if fallbackCatalogs.Source != uq.MetadataSourceJDBC || !fallbackCatalogs.Fallback ||
			len(fallbackCatalogs.Data) != 1 || fallbackCatalogs.Data[0].Name != direct.Catalog {
			t.Fatalf("unexpected stopped-Gravitino catalog fallback: %#v", fallbackCatalogs)
		}
		afterStop, err := healthyResolver.LoadTable(
			ctx, direct.Catalog, testCase.schema, "uq_go_metadata")
		if err != nil {
			t.Fatal(err)
		}
		if afterStop.Source != uq.MetadataSourceJDBC || !afterStop.Fallback || afterStop.Data.Name != "uq_go_metadata" {
			t.Fatalf("unexpected stopped-Gravitino fallback result: %#v", afterStop)
		}
	}

	direct.Catalog = "catalog"
	unavailable := &uq.GravitinoMetadataConfig{
		Connection: uq.GravitinoConfig{
			URI: "http://127.0.0.1:1", HTTPTimeout: 200 * time.Millisecond,
		},
		Metalake: "unavailable",
	}
	withGravitino, err := metadatafactory.NewResolver(uq.MetadataResolverConfig{
		Mode: uq.GravitinoThenDirect, Direct: &direct, Gravitino: unavailable,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = withGravitino.Close() })
	fallback, err := withGravitino.LoadTable(ctx, "catalog", testCase.schema, "uq_go_metadata")
	if err != nil {
		t.Fatal(err)
	}
	if fallback.Source != uq.MetadataSourceJDBC || !fallback.Fallback || fallback.Data.Name != "uq_go_metadata" {
		t.Fatalf("unexpected fallback result: %#v", fallback)
	}

	directOnly, err := metadatafactory.NewResolver(uq.MetadataResolverConfig{
		Mode: uq.DirectOnly, Direct: &direct,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = directOnly.Close() })
	directCatalogs, err := directOnly.ListCatalogs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if directCatalogs.Source != uq.MetadataSourceJDBC || directCatalogs.Fallback ||
		len(directCatalogs.Data) != 1 || directCatalogs.Data[0].Name != "catalog" {
		t.Fatalf("unexpected direct-only catalogs: %#v", directCatalogs)
	}
	defaultSchemas, err := directOnly.ListSchemas(ctx, "catalog")
	if err != nil {
		t.Fatal(err)
	}
	explicitSchemas, err := directOnly.ListSchemas(ctx, "catalog", true)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(schemaNames(defaultSchemas.Data), "\x00") !=
		strings.Join(schemaNames(explicitSchemas.Data), "\x00") {
		t.Fatalf("default and explicit system-schema inclusion differ: default=%#v explicit=%#v",
			defaultSchemas.Data, explicitSchemas.Data)
	}
	if !containsKnownSystemSchema(testCase.engine, defaultSchemas.Data) {
		t.Fatalf("default ListSchemas did not include a visible %s system schema: %#v",
			testCase.engine, defaultSchemas.Data)
	}
	directResult, err := directOnly.LoadTable(ctx, "catalog", testCase.schema, "uq_go_metadata")
	if err != nil {
		t.Fatal(err)
	}
	if directResult.Source != uq.MetadataSourceJDBC || directResult.Fallback || directResult.Data.Name != "uq_go_metadata" {
		t.Fatalf("unexpected direct-only result: %#v", directResult)
	}
}

func assertClickHousePrivilegeMatrix(
	ctx context.Context,
	t *testing.T,
	versions *itversions.Manifest,
	resource *databaseResource,
) {
	t.Helper()
	grantSupported := clickHouseCheckGrantSupported(ctx, t, resource.db)
	const (
		database = "uq_go_metadata_access"
		password = "uq-metadata-it"
	)
	specialDatabase := "uq_go_metadata access"
	specialTable := "events special"
	statements := []string{
		"DROP DATABASE IF EXISTS " + database,
		"CREATE DATABASE " + database,
		"CREATE TABLE " + database + ".events (" +
			"id UInt64 COMMENT 'identifier', status Nullable(String) DEFAULT 'new', " +
			"tags Array(String), payload Tuple(code UInt32, message String)) " +
			"ENGINE=MergeTree PRIMARY KEY id ORDER BY id COMMENT 'business orders'",
		"CREATE TABLE " + database + ".no_comment (id UInt64) ENGINE=Memory",
		"CREATE TABLE " + database + ".sorting_only (id UInt64) ENGINE=MergeTree PRIMARY KEY tuple() ORDER BY id",
		"CREATE TABLE " + database + ".comment_traps (id UInt64, note String DEFAULT 'COMMENT fake') " +
			"ENGINE=MergeTree ORDER BY id COMMENT 'real ''comment'''",
		"CREATE VIEW " + database + ".events_view AS SELECT id, status FROM " + database + ".events",
		"CREATE MATERIALIZED VIEW " + database + ".events_mv ENGINE=Memory AS SELECT id FROM " + database + ".events",
		"CREATE USER IF NOT EXISTS uq_go_ordinary IDENTIFIED WITH plaintext_password BY '" + password + "'",
		"CREATE USER IF NOT EXISTS uq_go_show_only IDENTIFIED WITH plaintext_password BY '" + password + "'",
		"CREATE USER IF NOT EXISTS uq_go_role_user IDENTIFIED WITH plaintext_password BY '" + password + "'",
		"CREATE USER IF NOT EXISTS uq_go_table_only IDENTIFIED WITH plaintext_password BY '" + password + "'",
		"CREATE USER IF NOT EXISTS uq_go_create_only IDENTIFIED WITH plaintext_password BY '" + password + "'",
		"CREATE ROLE IF NOT EXISTS uq_go_metadata_role",
		"GRANT SHOW DATABASES ON *.* TO uq_go_show_only, uq_go_role_user, uq_go_table_only, uq_go_create_only",
		"GRANT SHOW TABLES ON " + database + ".* TO uq_go_show_only, uq_go_role_user, uq_go_table_only, uq_go_create_only",
		"GRANT SHOW COLUMNS ON " + database + ".* TO uq_go_show_only, uq_go_role_user, uq_go_table_only, uq_go_create_only",
		"GRANT SELECT, INSERT, ALTER UPDATE, ALTER DELETE, CREATE TABLE ON " + database + ".* TO uq_go_metadata_role",
		"GRANT uq_go_metadata_role TO uq_go_role_user",
		"SET DEFAULT ROLE uq_go_metadata_role TO uq_go_role_user",
		"GRANT TABLE ENGINE ON Distributed TO uq_go_role_user",
		"GRANT SELECT(cluster) ON system.clusters TO uq_go_role_user",
		"GRANT REMOTE ON *.* TO uq_go_role_user",
		"GRANT SELECT, INSERT ON " + database + ".events TO uq_go_table_only",
		"GRANT CREATE TABLE ON " + database + ".* TO uq_go_create_only",
	}
	for _, statement := range statements {
		if _, err := resource.db.ExecContext(ctx, statement); err != nil {
			var serverError *chproto.Exception
			if statement == "GRANT TABLE ENGINE ON Distributed TO uq_go_role_user" &&
				errors.As(err, &serverError) && serverError.Code == 62 &&
				strings.Contains(strings.ToLower(serverError.Message), "syntax error: failed at position 20 ('on'):") {
				continue
			}
			t.Fatalf("ClickHouse metadata fixture %q: %v", statement, err)
		}
	}
	defer func() {
		cleanup := []string{
			"DROP DATABASE IF EXISTS " + database,
			"DROP DATABASE IF EXISTS " + clickHouseIdentifier(specialDatabase),
			"DROP USER IF EXISTS uq_go_ordinary",
			"DROP USER IF EXISTS uq_go_show_only",
			"DROP USER IF EXISTS uq_go_role_user",
			"DROP USER IF EXISTS uq_go_table_only",
			"DROP USER IF EXISTS uq_go_create_only",
			"DROP ROLE IF EXISTS uq_go_metadata_role",
		}
		for _, statement := range cleanup {
			if _, err := resource.db.Exec(statement); err != nil {
				t.Errorf("ClickHouse metadata cleanup %q: %v", statement, err)
			}
		}
	}()

	showDB := openClickHouseUser(t, resource, "uq_go_show_only", password)
	defer showDB.Close()
	showProvider := clickHouseProvider(t, showDB)
	schemas, err := showProvider.ListSchemas(ctx, "catalog")
	if err != nil || !containsClickHouseSchema(schemas, database) {
		t.Fatalf("SHOW-only schemas: %#v, error=%v", schemas, err)
	}
	tables, err := showProvider.ListTables(ctx, "catalog", database)
	if err != nil || !containsTable(tables, "events") || !containsTable(tables, "events_view") ||
		!containsTable(tables, "events_mv") || !containsTable(tables, "no_comment") {
		t.Fatalf("SHOW-only tables: %#v, error=%v", tables, err)
	}
	for _, table := range tables {
		if strings.HasPrefix(table.Name, ".inner.") || strings.HasPrefix(table.Name, ".inner_id.") {
			t.Fatalf("materialized-view backing table leaked into metadata: %#v", tables)
		}
	}
	loaded, err := showProvider.LoadTable(ctx, "catalog", database, "events")
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Comment != "business orders" || len(loaded.Columns) != 4 ||
		loaded.Columns[0].Name != "id" || loaded.Columns[0].Comment != "identifier" ||
		loaded.Columns[1].Name != "status" || !loaded.Columns[1].Nullable ||
		loaded.Columns[2].DataType != "Array(String)" || !strings.HasPrefix(loaded.Columns[3].DataType, "Tuple(") {
		t.Fatalf("unexpected SHOW-only rich metadata: %#v", loaded)
	}
	trap, err := showProvider.LoadTable(ctx, "catalog", database, "comment_traps")
	if err != nil || trap.Comment != "real 'comment'" {
		t.Fatalf("unexpected top-level table comment: %#v, error=%v", trap, err)
	}
	if _, err := showDB.ExecContext(ctx, "SELECT count() FROM "+database+".events"); err == nil {
		t.Fatal("SHOW-only user unexpectedly has SELECT")
	}
	temporaryOwner := openClickHouseUser(t, resource, "default", "clickhouse")
	defer temporaryOwner.Close()
	if _, err := temporaryOwner.ExecContext(ctx, "CREATE TEMPORARY TABLE uq_go_temporary (id UInt64)"); err != nil {
		t.Fatal(err)
	}
	tables, err = showProvider.ListTables(ctx, "catalog", database)
	if err != nil || containsTable(tables, "uq_go_temporary") {
		t.Fatalf("temporary table leaked into SHOW TABLES FROM database: %#v, error=%v", tables, err)
	}

	expected := map[string]struct {
		selectValue      bool
		createValue      bool
		distributedValue *bool
	}{
		"uq_go_role_user":   {selectValue: true, createValue: true, distributedValue: boolPointer(true)},
		"uq_go_table_only":  {selectValue: false, createValue: false, distributedValue: boolPointer(false)},
		"uq_go_create_only": {selectValue: false, createValue: true, distributedValue: boolPointer(false)},
	}
	for user, want := range expected {
		userDB := openClickHouseUser(t, resource, user, password)
		provider := clickHouseProvider(t, userDB)
		values, err := provider.ListDatabasePrivileges(ctx, "catalog")
		userDB.Close()
		if err != nil {
			t.Fatalf("privileges for %s: %v", user, err)
		}
		value := findPrivilege(t, values, database)
		if !grantSupported {
			if value.CanSelect != nil || value.CanInsert != nil || value.CanUpdate != nil ||
				value.CanDelete != nil || value.CanCreateTable != nil || value.CanCreateDistributedTable != nil {
				t.Fatalf("unsupported CHECK GRANT must leave privileges unknown for %s: %#v", user, value)
			}
		} else if !pointerEquals(value.CanSelect, boolPointer(want.selectValue)) ||
			!pointerEquals(value.CanCreateTable, boolPointer(want.createValue)) ||
			!pointerEquals(value.CanCreateDistributedTable, want.distributedValue) {
			t.Fatalf("unexpected privilege state for %s: %#v", user, value)
		}
		if grantSupported && user == "uq_go_role_user" && (!boolValue(value.CanInsert) || !boolValue(value.CanUpdate) || !boolValue(value.CanDelete)) {
			t.Fatalf("role inheritance did not expand all database privileges: %#v", value)
		}
		if user == "uq_go_role_user" {
			probe := database + ".role_distributed_probe"
			probeDB := openClickHouseUser(t, resource, user, password)
			_, createErr := probeDB.ExecContext(ctx, "CREATE TABLE "+probe+" (id UInt64) "+
				"ENGINE=Distributed('uq_test_cluster', '"+database+"', 'events', rand())")
			probeDB.Close()
			_, cleanupErr := resource.db.ExecContext(ctx, "DROP TABLE IF EXISTS "+probe)
			if createErr != nil || cleanupErr != nil {
				t.Fatalf("Distributed create probe: create=%v cleanup=%v", createErr, cleanupErr)
			}
		}
		if user == "uq_go_table_only" && (boolValue(value.CanInsert) || boolValue(value.CanUpdate) || boolValue(value.CanDelete)) {
			t.Fatalf("table grants were incorrectly promoted to database grants: %#v", value)
		}
	}

	ordinaryDB := openClickHouseUser(t, resource, "uq_go_ordinary", password)
	defer ordinaryDB.Close()
	ordinaryProvider := clickHouseProvider(t, ordinaryDB)
	ordinarySchemas, err := ordinaryProvider.ListSchemas(ctx, "catalog")
	if err != nil || containsClickHouseSchema(ordinarySchemas, database) {
		t.Fatalf("ordinary user must not see target database: %#v, error=%v", ordinarySchemas, err)
	}
	for _, statement := range []string{
		"DROP DATABASE IF EXISTS " + clickHouseIdentifier(specialDatabase),
		"CREATE DATABASE " + clickHouseIdentifier(specialDatabase),
		"CREATE TABLE " + clickHouseIdentifier(specialDatabase) + "." + clickHouseIdentifier(specialTable) +
			" (id UInt64 COMMENT 'special identifier') ENGINE=MergeTree ORDER BY id COMMENT 'special table'",
	} {
		if _, err := resource.db.ExecContext(ctx, statement); err != nil {
			t.Fatalf("ClickHouse special identifier fixture %q: %v", statement, err)
		}
	}
	specialProvider := clickHouseProvider(t, resource.db)
	specialSchemas, err := specialProvider.ListSchemas(ctx, "catalog")
	if err != nil || !containsClickHouseSchema(specialSchemas, specialDatabase) {
		t.Fatalf("quoted ClickHouse database was not enumerable: %#v, error=%v", specialSchemas, err)
	}
	specialTables, err := specialProvider.ListTables(ctx, "catalog", specialDatabase)
	if err != nil || !containsTable(specialTables, specialTable) {
		t.Fatalf("quoted ClickHouse table was not enumerable: %#v, error=%v", specialTables, err)
	}
	specialMetadata, err := specialProvider.LoadTable(ctx, "catalog", specialDatabase, specialTable)
	if err != nil || specialMetadata.Comment != "special table" || len(specialMetadata.Columns) != 1 {
		t.Fatalf("quoted ClickHouse metadata did not round-trip: %#v, error=%v", specialMetadata, err)
	}
	assertNoClusterDistributedCapability(ctx, t, versions, resource, grantSupported)
}

func clickHouseCheckGrantSupported(ctx context.Context, t *testing.T, db *sql.DB) bool {
	t.Helper()
	var granted uint8
	err := db.QueryRowContext(ctx, "CHECK GRANT SELECT ON *.*").Scan(&granted)
	if err == nil {
		return true
	}
	var serverError *chproto.Exception
	if errors.As(err, &serverError) && serverError.Code == 62 {
		message := strings.ToLower(serverError.Message)
		if strings.Contains(message, "syntax error") &&
			(strings.Contains(message, "expected table") || strings.Contains(message, "expected one of: all tables, table")) {
			return false
		}
	}
	t.Fatalf("CHECK GRANT capability probe failed: %v", err)
	return false
}

func clickHouseIdentifier(value string) string {
	return "`" + strings.ReplaceAll(strings.ReplaceAll(value, "\\", "\\\\"), "`", "\\`") + "`"
}

func assertNoClusterDistributedCapability(
	ctx context.Context,
	t *testing.T,
	versions *itversions.Manifest,
	resource *databaseResource,
	grantSupported bool,
) {
	t.Helper()
	image, _ := versions.Image("clickhouse")
	container := startContainer(ctx, t, testcontainers.ContainerRequest{
		Image: image, ExposedPorts: []string{"9000/tcp"},
		Env: map[string]string{
			"CLICKHOUSE_USER": "default", "CLICKHOUSE_PASSWORD": "clickhouse",
			"CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT": "1",
		},
		WaitingFor: wait.ForListeningPort("9000/tcp").WithStartupTimeout(3 * time.Minute),
	})
	resource.containers = append(resource.containers, container)
	host, port := endpoint(ctx, t, container, "9000/tcp")
	admin, err := sql.Open("clickhouse", fmt.Sprintf("clickhouse://default:clickhouse@%s:%d/default", host, port))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	waitForDatabase(ctx, t, "ClickHouse without configured clusters", admin)
	statements := []string{
		"CREATE DATABASE uq_go_no_cluster",
		"CREATE USER uq_go_no_cluster_user IDENTIFIED WITH plaintext_password BY 'uq-metadata-it'",
		"GRANT SHOW DATABASES ON *.* TO uq_go_no_cluster_user",
		"GRANT CREATE TABLE ON uq_go_no_cluster.* TO uq_go_no_cluster_user",
	}
	for _, statement := range statements {
		if _, err := admin.ExecContext(ctx, statement); err != nil {
			t.Fatalf("no-cluster fixture %q: %v", statement, err)
		}
	}
	userDB, err := sql.Open("clickhouse", fmt.Sprintf(
		"clickhouse://uq_go_no_cluster_user:uq-metadata-it@%s:%d/default", host, port))
	if err != nil {
		t.Fatal(err)
	}
	defer userDB.Close()
	provider := clickHouseProvider(t, userDB)
	privileges, err := provider.ListDatabasePrivileges(ctx, "catalog")
	if err != nil {
		t.Fatal(err)
	}
	value := findPrivilege(t, privileges, "uq_go_no_cluster")
	if !grantSupported {
		if value.CanCreateTable != nil || value.CanCreateDistributedTable != nil {
			t.Fatalf("unsupported CHECK GRANT must leave privileges unknown: %#v", value)
		}
	} else if !pointerEquals(value.CanCreateTable, boolPointer(true)) ||
		!pointerEquals(value.CanCreateDistributedTable, boolPointer(false)) {
		t.Fatalf("cluster absence must make Distributed table capability false: %#v", value)
	}
}

func assertClickHouseGravitinoConsistency(
	ctx context.Context,
	t *testing.T,
	testCase databaseCase,
	resource *databaseResource,
) {
	t.Helper()
	gravitino := &uq.GravitinoMetadataConfig{
		Connection: uq.GravitinoConfig{
			URI: resource.gravitinoEndpoint, HTTPTimeout: 10 * time.Second,
		},
		Metalake: resource.gravitinoMetalake,
	}
	direct := &uq.DirectMetadataConfig{
		Engine: uq.EngineClickHouse, Host: resource.host, Port: resource.port,
		Username: resource.username, Password: resource.password,
		Database: resource.database, Catalog: "clickhouse",
	}
	gravitinoResolver, err := metadatafactory.NewResolver(uq.MetadataResolverConfig{
		Mode: uq.GravitinoOnly, Gravitino: gravitino,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer gravitinoResolver.Close()
	directResolver, err := metadatafactory.NewResolver(uq.MetadataResolverConfig{
		Mode: uq.DirectOnly, Direct: direct,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer directResolver.Close()

	gravitinoSchemas, err := gravitinoResolver.ListSchemas(ctx, "clickhouse")
	if err != nil {
		t.Fatal(err)
	}
	directSchemas, err := directResolver.ListSchemas(ctx, "clickhouse")
	if err != nil {
		t.Fatal(err)
	}
	assertNamedSubset(t, "schema", schemaNames(gravitinoSchemas.Data), schemaNames(directSchemas.Data))
	for _, schema := range gravitinoSchemas.Data {
		if schema.Catalog != "clickhouse" {
			t.Fatalf("Gravitino schema did not preserve logical catalog: %#v", schema)
		}
	}

	gravitinoTables, err := gravitinoResolver.ListTables(ctx, "clickhouse", testCase.schema)
	if err != nil {
		t.Fatal(err)
	}
	directTables, err := directResolver.ListTables(ctx, "clickhouse", testCase.schema)
	if err != nil {
		t.Fatal(err)
	}
	assertNamedSubset(t, "table", tableNames(gravitinoTables.Data), tableNames(directTables.Data))
	for _, table := range gravitinoTables.Data {
		if table.Catalog != "clickhouse" || table.Schema != testCase.schema {
			t.Fatalf("Gravitino table public identity differs from direct identity: %#v", table)
		}
	}

	gravitinoTable, err := gravitinoResolver.LoadTable(ctx, "clickhouse", testCase.schema, "uq_go_metadata")
	if err != nil {
		t.Fatal(err)
	}
	directTable, err := directResolver.LoadTable(ctx, "clickhouse", testCase.schema, "uq_go_metadata")
	if err != nil {
		t.Fatal(err)
	}
	if gravitinoTable.Data.Catalog != directTable.Data.Catalog ||
		gravitinoTable.Data.Schema != directTable.Data.Schema ||
		gravitinoTable.Data.Name != directTable.Data.Name ||
		gravitinoTable.Data.Comment != directTable.Data.Comment ||
		len(gravitinoTable.Data.Columns) != len(directTable.Data.Columns) {
		t.Fatalf("Gravitino and direct table metadata differ: G=%#v D=%#v", gravitinoTable.Data, directTable.Data)
	}
	for index, column := range gravitinoTable.Data.Columns {
		direct := directTable.Data.Columns[index]
		if column.Name != direct.Name || column.Nullable != direct.Nullable ||
			!clickHouseTypesSemanticallyEqual(column.DataType, direct.DataType, column.Nullable) ||
			column.Comment != direct.Comment ||
			column.OrdinalPosition != direct.OrdinalPosition {
			t.Fatalf("Gravitino and direct column %d differ: G=%#v D=%#v", index, column, direct)
		}
	}

	gravitinoPrivileges, err := gravitinoResolver.ListDatabasePrivileges(ctx, "clickhouse")
	if err != nil {
		t.Fatal(err)
	}
	if gravitinoPrivileges.Source != uq.MetadataSourceGravitino || gravitinoPrivileges.Fallback {
		t.Fatalf("expected a non-fallback Gravitino privilege result: %#v", gravitinoPrivileges)
	}
	directPrivileges, err := directResolver.ListDatabasePrivileges(ctx, "clickhouse")
	if err != nil {
		t.Fatal(err)
	}
	assertNamedSubset(t, "database privilege", privilegeNames(gravitinoPrivileges.Data), privilegeNames(directPrivileges.Data))
	for _, value := range gravitinoPrivileges.Data {
		if value.Catalog != "clickhouse" || value.CanSelect != nil || value.CanInsert != nil ||
			value.CanUpdate != nil || value.CanDelete != nil || value.CanCreateTable != nil ||
			value.CanCreateDistributedTable != nil {
			t.Fatalf("Gravitino database privileges must retain logical identity and unknown values: %#v", value)
		}
	}
	directDefault := findPrivilege(t, directPrivileges.Data, testCase.schema)
	grantSupported := clickHouseCheckGrantSupported(ctx, t, resource.db)
	if grantSupported && (directDefault.CanSelect == nil || directDefault.CanCreateTable == nil) {
		t.Fatalf("direct ClickHouse privileges must contain actual values: %#v", directDefault)
	}
	if !grantSupported && (directDefault.CanSelect != nil || directDefault.CanCreateTable != nil) {
		t.Fatalf("unsupported CHECK GRANT must leave direct privileges unknown: %#v", directDefault)
	}
}

func openClickHouseUser(t *testing.T, resource *databaseResource, user, password string) *sql.DB {
	t.Helper()
	db, err := sql.Open("clickhouse", fmt.Sprintf(
		"clickhouse://%s:%s@%s:%d/default", user, password, resource.host, resource.port))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	return db
}

func clickHouseProvider(t *testing.T, db *sql.DB) *sqlmetadata.Provider {
	t.Helper()
	provider, err := sqlmetadata.New(db, sqlmetadata.Config{
		Engine: sqlmetadata.EngineClickHouse, LogicalCatalog: "catalog",
	})
	if err != nil {
		t.Fatal(err)
	}
	return provider
}

func findPrivilege(t *testing.T, values []uq.DatabasePrivilegeMetadata, name string) uq.DatabasePrivilegeMetadata {
	t.Helper()
	for _, value := range values {
		if value.Name == name {
			return value
		}
	}
	t.Fatalf("database privilege %q not found in %#v", name, values)
	return uq.DatabasePrivilegeMetadata{}
}

func pointerEquals(left, right *bool) bool {
	return left == nil && right == nil || left != nil && right != nil && *left == *right
}

func boolPointer(value bool) *bool { return &value }

func boolValue(value *bool) bool { return value != nil && *value }

func containsClickHouseSchema(values []uq.SchemaMetadata, name string) bool {
	for _, value := range values {
		if value.Name == name {
			return true
		}
	}
	return false
}

func schemaNames(values []uq.SchemaMetadata) []string {
	result := make([]string, len(values))
	for index, value := range values {
		result[index] = value.Name
	}
	return result
}

func tableNames(values []uq.TableMetadata) []string {
	result := make([]string, len(values))
	for index, value := range values {
		result[index] = value.Name
	}
	return result
}

func privilegeNames(values []uq.DatabasePrivilegeMetadata) []string {
	result := make([]string, len(values))
	for index, value := range values {
		result[index] = value.Name
	}
	return result
}

func assertNamedSubset(t *testing.T, kind string, subset, superset []string) {
	t.Helper()
	available := make(map[string]struct{}, len(superset))
	for _, name := range superset {
		available[name] = struct{}{}
	}
	for _, name := range subset {
		if _, ok := available[name]; !ok {
			t.Fatalf("Gravitino %s %q is absent from direct metadata: G=%v D=%v", kind, name, subset, superset)
		}
	}
}

func startMySQL(ctx context.Context, t *testing.T, versions *itversions.Manifest) *databaseResource {
	const password = "unified-query-mysql-it"
	image, _ := versions.Image("mysql")
	container := startContainer(ctx, t, testcontainers.ContainerRequest{
		Image: image, ExposedPorts: []string{"3306/tcp"},
		Env: map[string]string{
			"MYSQL_ROOT_PASSWORD": "unified-query-root-it", "MYSQL_DATABASE": testDatabase,
			"MYSQL_USER": testUser, "MYSQL_PASSWORD": password,
		},
		WaitingFor: wait.ForListeningPort("3306/tcp").WithStartupTimeout(3 * time.Minute),
	})
	resource := &databaseResource{containers: []testcontainers.Container{container}}
	t.Cleanup(func() { resource.close(t, "mysql") })
	host, port := endpoint(ctx, t, container, "3306/tcp")
	db, err := sql.Open("mysql", fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?parseTime=true", testUser, password, host, port, testDatabase))
	if err != nil {
		t.Fatal(err)
	}
	waitForDatabase(ctx, t, "MySQL", db)
	resource.db = db
	resource.host = host
	resource.port = port
	resource.username = testUser
	resource.password = password
	resource.database = testDatabase
	return resource
}

func assertMySQLLowPrivilegeMetadata(ctx context.Context, t *testing.T, resource *databaseResource) {
	t.Helper()
	const (
		username = "uq_go_mysql_low_priv"
		password = "uq-go-mysql-low-priv-it"
	)
	admin, err := sql.Open("mysql", fmt.Sprintf(
		"root:unified-query-root-it@tcp(%s:%d)/?parseTime=true", resource.host, resource.port))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	waitForDatabase(ctx, t, "MySQL root", admin)
	statements := []string{
		"DROP USER IF EXISTS '" + username + "'@'%'",
		"CREATE USER '" + username + "'@'%' IDENTIFIED BY '" + password + "'",
		"GRANT SELECT ON `" + testDatabase + "`.* TO '" + username + "'@'%'",
	}
	for _, statement := range statements {
		if _, err := admin.ExecContext(ctx, statement); err != nil {
			t.Fatalf("MySQL low-privilege fixture %q: %v", statement, err)
		}
	}
	defer func() {
		_, _ = admin.ExecContext(context.Background(), "DROP USER IF EXISTS '"+username+"'@'%'")
	}()

	lowDB, err := sql.Open("mysql", fmt.Sprintf(
		"%s:%s@tcp(%s:%d)/%s?parseTime=true", username, password,
		resource.host, resource.port, testDatabase))
	if err != nil {
		t.Fatal(err)
	}
	defer lowDB.Close()
	waitForDatabase(ctx, t, "MySQL low-privilege user", lowDB)
	var systemRows int
	if err := lowDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM mysql.user").Scan(&systemRows); err == nil {
		t.Fatalf("low-privilege MySQL user unexpectedly queried mysql.user: %d rows", systemRows)
	}

	provider, err := sqlmetadata.New(lowDB, sqlmetadata.Config{
		Engine: sqlmetadata.EngineMySQL, LogicalCatalog: "low", DefaultSchema: testDatabase,
	})
	if err != nil {
		t.Fatal(err)
	}
	schemas, err := provider.ListSchemas(ctx, "low", false)
	if err != nil || !hasSchemaNamed(schemas, testDatabase) {
		t.Fatalf("low-privilege SHOW DATABASES metadata failed: %#v, error=%v", schemas, err)
	}
	tables, err := provider.ListTables(ctx, "low", testDatabase)
	if err != nil || !containsTable(tables, "uq_go_metadata") {
		t.Fatalf("low-privilege SHOW FULL TABLES metadata failed: %#v, error=%v", tables, err)
	}
	table, err := provider.LoadTable(ctx, "low", testDatabase, "uq_go_metadata")
	if err != nil {
		t.Fatal(err)
	}
	if table.Comment != "people" || len(table.Columns) != 2 || table.Columns[0].Comment != "identifier" ||
		!table.Columns[0].PrimaryKey {
		t.Fatalf("low-privilege SHOW TABLE STATUS/COLUMNS metadata failed: %#v", table)
	}
	privileges, err := provider.ListDatabasePrivileges(ctx, "low")
	if err != nil {
		t.Fatal(err)
	}
	privilege := findDatabasePrivilege(t, privileges, testDatabase)
	if privilege.CanSelect == nil || !*privilege.CanSelect || privilege.CanInsert == nil || *privilege.CanInsert {
		t.Fatalf("low-privilege SHOW GRANTS mapping failed: %#v", privilege)
	}
}

func startPostgreSQL(ctx context.Context, t *testing.T, versions *itversions.Manifest) *databaseResource {
	const password = "unified-query-postgresql-it"
	image, _ := versions.Image("postgresql")
	container := startContainer(ctx, t, testcontainers.ContainerRequest{
		Image: image, ExposedPorts: []string{"5432/tcp"},
		Env: map[string]string{
			"POSTGRES_DB": testDatabase, "POSTGRES_USER": testUser, "POSTGRES_PASSWORD": password,
		},
		WaitingFor: wait.ForListeningPort("5432/tcp").WithStartupTimeout(3 * time.Minute),
	})
	resource := &databaseResource{containers: []testcontainers.Container{container}}
	t.Cleanup(func() { resource.close(t, "postgresql") })
	host, port := endpoint(ctx, t, container, "5432/tcp")
	db, err := sql.Open("postgres", fmt.Sprintf(
		"host=%s port=%d user=%s password=%s dbname=%s sslmode=disable", host, port, testUser, password, testDatabase))
	if err != nil {
		t.Fatal(err)
	}
	waitForDatabase(ctx, t, "PostgreSQL", db)
	resource.db = db
	resource.host = host
	resource.port = port
	resource.username = testUser
	resource.password = password
	resource.database = testDatabase
	return resource
}

func startClickHouse(ctx context.Context, t *testing.T, versions *itversions.Manifest) *databaseResource {
	image, _ := versions.Image("clickhouse")
	networkName := "uq-go-clickhouse-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	network, err := testcontainers.GenericNetwork(ctx, testcontainers.GenericNetworkRequest{
		NetworkRequest: testcontainers.NetworkRequest{Name: networkName, CheckDuplicate: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	resource := &databaseResource{network: network}
	t.Cleanup(func() { resource.close(t, "clickhouse") })
	clusterConfig, err := filepath.Abs("../../../src/test/resources/clickhouse/cluster.xml")
	if err != nil {
		t.Fatal(err)
	}
	container := startContainer(ctx, t, testcontainers.ContainerRequest{
		Image: image, ExposedPorts: []string{"9000/tcp", "8123/tcp"}, Networks: []string{networkName},
		NetworkAliases: map[string][]string{networkName: {"clickhouse"}},
		Env: map[string]string{
			"CLICKHOUSE_USER": "default", "CLICKHOUSE_PASSWORD": "clickhouse",
			"CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT": "1",
		},
		Files: []testcontainers.ContainerFile{{
			HostFilePath: clusterConfig, ContainerFilePath: "/etc/clickhouse-server/config.d/uq-test-cluster.xml", FileMode: 0o644,
		}},
		WaitingFor: wait.ForListeningPort("9000/tcp").WithStartupTimeout(3 * time.Minute),
	})
	resource.containers = append(resource.containers, container)
	host, port := endpoint(ctx, t, container, "9000/tcp")
	db, err := sql.Open("clickhouse", fmt.Sprintf("clickhouse://default:clickhouse@%s:%d/default", host, port))
	if err != nil {
		t.Fatal(err)
	}
	waitForDatabase(ctx, t, "ClickHouse", db)
	resource.db = db
	resource.host = host
	resource.port = port
	resource.username = "default"
	resource.password = "clickhouse"
	resource.database = "default"
	startGravitinoForClickHouse(ctx, t, versions, resource, networkName)
	return resource
}

func startGravitinoForClickHouse(
	ctx context.Context,
	t *testing.T,
	versions *itversions.Manifest,
	resource *databaseResource,
	networkName string,
) {
	t.Helper()
	version, _ := versions.Version("gravitino")
	container := startContainer(ctx, t, testcontainers.ContainerRequest{
		Image:    "unified-query/gravitino-clickhouse-it:" + version,
		Networks: []string{networkName}, ExposedPorts: []string{"8090/tcp"},
		WaitingFor: wait.ForHTTP("/api/metalakes").WithPort("8090/tcp").WithStartupTimeout(3 * time.Minute),
	})
	resource.containers = append(resource.containers, container)
	exitCode, _, err := container.Exec(ctx, []string{
		"test", "-f", fmt.Sprintf("/opt/gravitino/catalogs/jdbc-clickhouse/libs/gravitino-catalog-jdbc-clickhouse-%s.jar", version),
	})
	if err != nil || exitCode != 0 {
		t.Fatalf("Gravitino ClickHouse plugin does not match %s: exit=%d error=%v", version, exitCode, err)
	}
	host, port := endpoint(ctx, t, container, "8090/tcp")
	baseURL := fmt.Sprintf("http://%s:%d", host, port)
	metalake := "go_clickhouse_it_metalake"
	postJSON(ctx, t, baseURL+"/api/metalakes", fmt.Sprintf(
		`{"name":%q,"comment":"Go ClickHouse metadata IT metalake"}`, metalake))
	postJSON(ctx, t, fmt.Sprintf("%s/api/metalakes/%s/catalogs", baseURL, metalake), `{
		"name":"clickhouse",
		"type":"RELATIONAL",
		"provider":"jdbc-clickhouse",
		"comment":"Go ClickHouse metadata IT catalog",
		"properties":{
			"jdbc-url":"jdbc:clickhouse://clickhouse:8123?compress=0",
			"jdbc-driver":"com.clickhouse.jdbc.ClickHouseDriver",
			"jdbc-user":"default",
			"jdbc-password":"clickhouse"
		}
	}`)
	resource.gravitino = container
	resource.gravitinoEndpoint = baseURL
	resource.gravitinoMetalake = metalake
	resource.gravitinoCatalog = "clickhouse"
}

func startDoris(ctx context.Context, t *testing.T, versions *itversions.Manifest) *databaseResource {
	t.Helper()
	component, err := itversions.DorisComponent(os.Getenv("UQ_DORIS_IT_COMPONENT"))
	if err != nil {
		t.Fatal(err)
	}
	expectedVersion, _ := versions.Version(component)
	networkName := "uq-go-doris-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	network, err := testcontainers.GenericNetwork(ctx, testcontainers.GenericNetworkRequest{
		NetworkRequest: testcontainers.NetworkRequest{Name: networkName, CheckDuplicate: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	resource := &databaseResource{network: network}
	t.Cleanup(func() { resource.close(t, "doris") })
	feImage, _ := versions.RoleImage(component, "fe")
	beImage, _ := versions.RoleImage(component, "be")
	fe := startContainer(ctx, t, testcontainers.ContainerRequest{
		Image: feImage, Hostname: "doris-fe", Networks: []string{networkName},
		NetworkAliases: map[string][]string{networkName: {"doris-fe"}}, ExposedPorts: []string{"9030/tcp"},
		Entrypoint: []string{"bash", "-lc"},
		Cmd:        []string{"echo 'enable_fqdn_mode = true' >> /opt/apache-doris/fe/conf/fe.conf; exec /opt/apache-doris/fe/bin/start_fe.sh --console"},
		WaitingFor: wait.ForListeningPort("9030/tcp").WithStartupTimeout(4 * time.Minute),
	})
	resource.containers = append(resource.containers, fe)
	be := startContainer(ctx, t, testcontainers.ContainerRequest{
		Image: beImage, Hostname: "doris-be", Networks: []string{networkName},
		NetworkAliases: map[string][]string{networkName: {"doris-be"}}, ExposedPorts: []string{"8040/tcp"},
		Env:        map[string]string{"SKIP_CHECK_ULIMIT": "true"},
		Entrypoint: []string{"bash", "-lc"},
		Cmd:        []string{"echo 'max_sys_mem_available_low_water_mark_bytes = 268435456' >> /opt/apache-doris/be/conf/be.conf; exec /opt/apache-doris/be/bin/start_be.sh --console"},
		WaitingFor: wait.ForListeningPort("8040/tcp").WithStartupTimeout(4 * time.Minute),
	})
	resource.containers = append(resource.containers, be)
	host, port := endpoint(ctx, t, fe, "9030/tcp")
	resource.host = host
	resource.port = port
	admin, err := sql.Open("mysql", fmt.Sprintf("root:@tcp(%s:%d)/?parseTime=true&multiStatements=true", host, port))
	if err != nil {
		t.Fatal(err)
	}
	resource.db = admin
	waitForDatabase(ctx, t, "Doris", admin)
	waitForDorisBackend(ctx, t, admin, expectedVersion)
	_ = admin.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("root:@tcp(%s:%d)/test?parseTime=true&multiStatements=true", host, port))
	if err != nil {
		t.Fatal(err)
	}
	resource.db = db
	resource.username = "root"
	resource.password = ""
	resource.database = "test"
	waitForDatabase(ctx, t, "Doris test database", db)
	startGravitinoForDoris(ctx, t, versions, resource, networkName)
	return resource
}

func startGravitinoForDoris(
	ctx context.Context,
	t *testing.T,
	versions *itversions.Manifest,
	resource *databaseResource,
	networkName string,
) {
	t.Helper()
	image, _ := versions.Image("gravitino")
	version, _ := versions.Version("gravitino")
	container := startContainer(ctx, t, testcontainers.ContainerRequest{
		Image: image, Networks: []string{networkName}, ExposedPorts: []string{"8090/tcp"},
		WaitingFor: wait.ForHTTP("/api/metalakes").WithPort("8090/tcp").WithStartupTimeout(2 * time.Minute),
	})
	resource.containers = append(resource.containers, container)
	exitCode, _, err := container.Exec(ctx, []string{
		"test", "-f", fmt.Sprintf("/opt/gravitino/libs/gravitino-server-%s.jar", version),
	})
	if err != nil || exitCode != 0 {
		t.Fatalf("Gravitino runtime distribution does not match %s: exit=%d error=%v", version, exitCode, err)
	}
	host, port := endpoint(ctx, t, container, "8090/tcp")
	baseURL := fmt.Sprintf("http://%s:%d", host, port)
	metalake := "go_sql_it_metalake"
	postJSON(ctx, t, baseURL+"/api/metalakes", fmt.Sprintf(
		`{"name":%q,"comment":"Go SQL metadata IT metalake"}`, metalake))
	postJSON(ctx, t, fmt.Sprintf("%s/api/metalakes/%s/catalogs", baseURL, metalake), `{
		"name":"doris",
		"type":"RELATIONAL",
		"provider":"jdbc-doris",
		"comment":"Go SQL metadata IT Doris catalog",
		"properties":{
			"jdbc-url":"jdbc:mysql://doris-fe:9030",
			"jdbc-driver":"com.mysql.cj.jdbc.Driver",
			"jdbc-user":"root",
			"jdbc-password":""
		}
	}`)
	resource.gravitino = container
	resource.gravitinoEndpoint = baseURL
	resource.gravitinoMetalake = metalake
	resource.gravitinoCatalog = "doris"
}

func postJSON(ctx context.Context, t *testing.T, url, body string) {
	t.Helper()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewBufferString(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/vnd.gravitino.v1+json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		detail, _ := io.ReadAll(response.Body)
		t.Fatalf("POST %s returned %d: %s", url, response.StatusCode, detail)
	}
}

func waitForDorisBackend(ctx context.Context, t *testing.T, db *sql.DB, expected string) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Minute)
	registered := false
	var last error
	for time.Now().Before(deadline) {
		rows, err := db.QueryContext(ctx, "SHOW BACKENDS")
		if err != nil {
			last = err
			time.Sleep(time.Second)
			continue
		}
		columns, _ := rows.Columns()
		found, alive, capacity, version := false, false, 0.0, ""
		for rows.Next() {
			values := make([]sql.RawBytes, len(columns))
			pointers := make([]any, len(columns))
			for index := range values {
				pointers[index] = &values[index]
			}
			if err := rows.Scan(pointers...); err != nil {
				last = err
				break
			}
			found = true
			for index, column := range columns {
				switch strings.ToLower(column) {
				case "alive":
					alive = strings.EqualFold(string(values[index]), "true")
				case "totalcapacity":
					fields := strings.Fields(string(values[index]))
					if len(fields) > 0 {
						capacity, _ = strconv.ParseFloat(fields[0], 64)
					}
				case "version":
					version = string(values[index])
				}
			}
		}
		rows.Close()
		if !found && !registered {
			_, last = db.ExecContext(ctx, "ALTER SYSTEM ADD BACKEND 'doris-be:9050'")
			registered = last == nil
		} else if alive && capacity > 0 {
			if !itversions.MatchesDorisVersion(version, expected) {
				t.Fatalf("Doris BE runtime version %q does not match %q", version, expected)
			}
			feVersion, err := dorisField(ctx, db, "SHOW FRONTENDS", "Version")
			if err != nil {
				t.Fatal(err)
			}
			if !itversions.MatchesDorisVersion(feVersion, expected) {
				t.Fatalf("Doris FE runtime version %q does not match %q", feVersion, expected)
			}
			t.Logf("Doris runtime versions — FE: %s, BE: %s", feVersion, version)
			_, err = db.ExecContext(ctx, "CREATE DATABASE IF NOT EXISTS test")
			if err != nil {
				t.Fatal(err)
			}
			return
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("Doris backend did not become ready: %v", last)
}

func dorisField(ctx context.Context, db *sql.DB, query, field string) (string, error) {
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return "", err
	}
	if !rows.Next() {
		return "", fmt.Errorf("%s returned no rows", query)
	}
	values := make([]sql.RawBytes, len(columns))
	pointers := make([]any, len(columns))
	for index := range values {
		pointers[index] = &values[index]
	}
	if err := rows.Scan(pointers...); err != nil {
		return "", err
	}
	for index, column := range columns {
		if strings.EqualFold(column, field) {
			return string(values[index]), nil
		}
	}
	return "", fmt.Errorf("%s did not return field %s", query, field)
}

func startContainer(ctx context.Context, t *testing.T, request testcontainers.ContainerRequest) testcontainers.Container {
	t.Helper()
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: request, Started: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	return container
}

func endpoint(ctx context.Context, t *testing.T, container testcontainers.Container, port nat.Port) (string, int) {
	t.Helper()
	host, err := container.Host(ctx)
	if err != nil {
		t.Fatal(err)
	}
	mapped, err := container.MappedPort(ctx, port)
	if err != nil {
		t.Fatal(err)
	}
	return host, mapped.Int()
}

func waitForDatabase(ctx context.Context, t *testing.T, name string, db *sql.DB) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Minute)
	var last error
	for time.Now().Before(deadline) {
		pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		last = db.PingContext(pingCtx)
		cancel()
		if last == nil {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("%s did not become ready: %v", name, last)
}

func saveLogs(ctx context.Context, t *testing.T, name string, container testcontainers.Container) {
	t.Helper()
	reader, err := container.Logs(ctx)
	if err != nil {
		t.Logf("read %s logs: %v", name, err)
		return
	}
	defer reader.Close()
	content, err := io.ReadAll(reader)
	if err != nil {
		t.Logf("read %s logs: %v", name, err)
		return
	}
	directory := envOr("UQ_IT_LOG_DIR", "/tmp/unified-query-it-logs")
	if err := os.MkdirAll(directory, 0o755); err != nil {
		t.Logf("create log directory: %v", err)
		return
	}
	if err := os.WriteFile(filepath.Join(directory, "go-"+name+".log"), content, 0o600); err != nil {
		t.Logf("write %s logs: %v", name, err)
	}
}

func containsTable(values []uq.TableMetadata, name string) bool {
	for _, value := range values {
		if value.Name == name {
			return true
		}
	}
	return false
}

func hasSchemaNamed(values []uq.SchemaMetadata, name string) bool {
	for _, value := range values {
		if value.Name == name {
			return true
		}
	}
	return false
}

func isKnownSystemSchema(engine, name string) bool {
	normalized := strings.ToLower(name)
	switch engine {
	case sqlmetadata.EngineClickHouse:
		return normalized == "system" || normalized == "information_schema" ||
			normalized == "_temporary_and_external_tables"
	case sqlmetadata.EngineDoris:
		return normalized == "information_schema" || normalized == "mysql" || normalized == "__internal_schema"
	case sqlmetadata.EngineMySQL:
		return normalized == "information_schema" || normalized == "mysql" ||
			normalized == "performance_schema" || normalized == "sys"
	case sqlmetadata.EnginePostgreSQL:
		return normalized == "information_schema" || strings.HasPrefix(normalized, "pg_")
	default:
		return false
	}
}

func containsKnownSystemSchema(engine string, values []uq.SchemaMetadata) bool {
	for _, value := range values {
		if isKnownSystemSchema(engine, value.Name) {
			return true
		}
	}
	return false
}

func envOr(name, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return fallback
}
