package sqlmetadata

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	chproto "github.com/ClickHouse/clickhouse-go/v2/lib/proto"
	uq "github.com/jiangxt2/unified-query/go/v2"
)

var fakeDriverSequence atomic.Int64

type queryLog struct {
	mu      sync.Mutex
	queries []string
}

func (l *queryLog) add(query string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.queries = append(l.queries, query)
}

func (l *queryLog) values() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.queries...)
}

type fakeDriver struct {
	engine          string
	log             *queryLog
	expanded        bool
	expandedVariant string
	opens           *atomic.Int64
}
type fakeConn struct {
	engine          string
	log             *queryLog
	expanded        bool
	expandedVariant string
}
type fakeRows struct {
	columns []string
	values  [][]driver.Value
	index   int
}

func (d fakeDriver) Open(string) (driver.Conn, error) {
	if d.opens != nil {
		d.opens.Add(1)
	}
	return &fakeConn{
		engine: d.engine, log: d.log,
		expanded: d.expanded, expandedVariant: d.expandedVariant,
	}, nil
}
func (c *fakeConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("prepare is not used")
}
func (c *fakeConn) Close() error              { return nil }
func (c *fakeConn) Begin() (driver.Tx, error) { return nil, errors.New("transactions are not used") }
func (c *fakeConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if c.log != nil {
		c.log.add(query)
	}
	if c.expanded {
		return c.expandedRows(query)
	}
	if c.engine == "legacy-keyword" {
		if strings.HasPrefix(query, "SHOW FULL COLUMNS") {
			return nil, &chproto.Exception{Code: 62, Message: "Syntax error: COLUMNS FROM " + query + ". Expected one of: DATABASES"}
		}
		if strings.HasPrefix(query, "CHECK GRANT") {
			return nil, &chproto.Exception{Code: 62, Message: "Syntax error: " + query + ". Expected TABLE"}
		}
	}
	if c.engine == "clickhouse-missing" && strings.HasPrefix(query, "SHOW TABLES FROM") {
		return nil, errors.New("Code: 81. Database app does not exist")
	}
	if c.engine == "clickhouse-denied" && strings.HasPrefix(query, "SHOW TABLES FROM") {
		return nil, errors.New("access denied: role not found")
	}
	if c.engine == "clickhouse-ddl-syntax" && strings.HasPrefix(query, "SHOW CREATE TABLE") {
		return nil, errors.New("Code: 62. Syntax error in SHOW CREATE TABLE")
	}
	if c.engine == "clickhouse-typed-missing" && strings.HasPrefix(query, "SHOW TABLES FROM") {
		return nil, &uq.MetadataError{Class: uq.MetadataUnknown, Msg: "Database app does not exist", Cause: errors.New("driver cause")}
	}
	if c.engine == "clickhouse-typed-ddl" && strings.HasPrefix(query, "SHOW CREATE TABLE") {
		return nil, &uq.MetadataError{Class: uq.MetadataUnknown, Msg: "syntax error from driver", Cause: errors.New("driver cause")}
	}
	if c.engine == "legacy-grants" && strings.HasPrefix(query, "CHECK GRANT") {
		return nil, errors.New("Code: 62. Syntax error: failed at GRANT. Expected TABLE")
	}
	if c.engine == "legacy-grants-24" && strings.HasPrefix(query, "CHECK GRANT") {
		return nil, &chproto.Exception{Code: 62, Message: "Syntax error: failed at position 7 ('GRANT'): " +
			strings.TrimPrefix(query, "CHECK ") + ". Expected one of: ALL TABLES, TABLE"}
	}
	if c.engine == "legacy-clickhouse" {
		if strings.HasPrefix(query, "SHOW FULL COLUMNS") {
			return nil, errors.New("Code: 62. Syntax error: COLUMNS. Expected one of: DATABASES, TABLES")
		}
		if query == clickHouseLegacyColumnsSQL {
			if len(args) != 2 || args[0].Value != "app" || args[1].Value != "users" {
				return nil, fmt.Errorf("unexpected legacy query parameters: %v", args)
			}
			return rows([]string{"field", "type", "null", "key", "default", "comment"},
				[]driver.Value{"id", "UInt64", int64(0), "PRI SOR", nil, "identifier"}), nil
		}
	}
	if strings.Contains(query, "VERSION()") {
		return rows([]string{"version"}, []driver.Value{"test-1.0"}), nil
	}
	if strings.Contains(query, "DATABASE()") {
		return rows([]string{"schema_name"}, []driver.Value{"app"}), nil
	}
	if query == "SHOW DATABASES" {
		return rows([]string{"Name"}, []driver.Value{"system"}, []driver.Value{"app"}), nil
	}
	if query == "SHOW DATABASES FROM `internal`" {
		return rows([]string{"Database"}, []driver.Value{"sales.eu"}, []driver.Value{"app"}), nil
	}
	switch query {
	case "SHOW CATALOGS":
		return rows([]string{"CatalogId", "CatalogName", "Type"},
			[]driver.Value{"1", "lake", "hms"},
			[]driver.Value{"2", "ice", "iceberg"},
			[]driver.Value{"0", "internal", "internal"}), nil
	case "SHOW DATABASES FROM `lake`":
		return rows([]string{"Database"}, []driver.Value{"dwd"}, []driver.Value{"ads.eu"}), nil
	case "SHOW TABLES FROM `lake`.`dwd`":
		return rows([]string{"Tables_in_dwd"}, []driver.Value{"customer_profile"}, []driver.Value{"customerXprofile"}), nil
	case "SHOW TABLES FROM `lake`.`ads.eu`":
		return rows([]string{"Tables_in_ads.eu"}, []driver.Value{"customer_profile"}), nil
	case "SHOW TABLES FROM `lake`.`unavailable`":
		return nil, context.DeadlineExceeded
	}
	if strings.HasPrefix(query, "SHOW FULL TABLES FROM `internal`.`app`") {
		return rows(
			[]string{"Tables_in_app", "Table_type", "Storage_format", "Inverted_index_storage_format"},
			[]driver.Value{"users", "BASE TABLE", "V2", "V2"},
			[]driver.Value{"users_view", "VIEW", nil, nil},
		), nil
	}
	if strings.HasPrefix(query, "SHOW CREATE TABLE `internal`.`app`") {
		return rows([]string{"Table", "Create Table"}, []driver.Value{
			"users", "CREATE TABLE users (id BIGINT COMMENT 'identifier') PROPERTIES ('note'='COMMENT fake') COMMENT 'people'",
		}), nil
	}
	if strings.HasPrefix(query, "SHOW CREATE VIEW `internal`.`app`") {
		return rows([]string{"View", "Create View"}, []driver.Value{
			"users_view", "CREATE VIEW users_view COMMENT 'view people' AS SELECT 1",
		}), nil
	}
	if strings.HasPrefix(query, "SHOW FULL COLUMNS FROM `internal`.`app`") {
		return rows(
			[]string{"Field", "Type", "Null", "Key", "Default", "Extra", "Comment"},
			[]driver.Value{"id", "BIGINT(20)", "NO", "YES", nil, "", "identifier"},
		), nil
	}
	if query == "SHOW GRANTS" {
		return rows(
			[]string{"GlobalPrivs", "CatalogPrivs", "DatabasePrivs", "TablePrivs", "ColPrivs"},
			[]driver.Value{nil, "internal: Usage_priv", "internal.app: Load_priv; internal.sales.eu: Select_priv, Load_priv", "internal.app.users: Select_priv", nil},
		), nil
	}
	if strings.HasPrefix(query, "SHOW TABLES FROM") {
		return rows([]string{"Name"}, []driver.Value{".inner_id.hidden"}, []driver.Value{"users"}), nil
	}
	if strings.HasPrefix(query, "SHOW CREATE TABLE") {
		return rows([]string{"Statement"}, []driver.Value{"CREATE TABLE app.users (id UInt64 COMMENT 'identifier') ENGINE=MergeTree ORDER BY id COMMENT 'people'"}), nil
	}
	if strings.HasPrefix(query, "SHOW FULL COLUMNS") {
		return rows([]string{"Field", "Type", "Null", "Key", "Default", "Extra", "Comment"}, []driver.Value{"id", "UInt64", "NO", "PRI, SOR", nil, "", "identifier"}), nil
	}
	if strings.HasPrefix(query, "DESCRIBE TABLE") {
		return rows([]string{"name", "type"}, []driver.Value{"id", "UInt64"}), nil
	}
	if query == "SHOW CLUSTERS" {
		return rows([]string{"cluster"}, []driver.Value{"test"}), nil
	}
	if query == "CHECK GRANT EMPTY" {
		return rows([]string{"result"}), nil
	}
	if query == "CHECK GRANT NULL" {
		return rows([]string{"result"}, []driver.Value{nil}), nil
	}
	if query == "CHECK GRANT INVALID" {
		return rows([]string{"result"}, []driver.Value{int64(2)}), nil
	}
	if strings.HasPrefix(query, "CHECK GRANT") {
		granted := int64(0)
		if strings.Contains(query, "SELECT") || strings.Contains(query, "CREATE TABLE") ||
			strings.Contains(query, "TABLE ENGINE") || strings.Contains(query, "REMOTE") {
			granted = 1
		}
		return rows([]string{"result"}, []driver.Value{granted}), nil
	}
	if strings.Contains(strings.ToLower(query), "schemata") {
		return rows([]string{"schema_name"}, []driver.Value{"app"}), nil
	}
	if strings.Contains(query, "information_schema.TABLES") || strings.Contains(query, "information_schema.tables") {
		return rows([]string{"table_name", "table_type", "table_comment"}, []driver.Value{"users", "BASE TABLE", "people"}), nil
	}
	if strings.Contains(query, "information_schema.COLUMNS") || strings.Contains(query, "information_schema.columns") {
		return rows([]string{"column_name", "data_type", "is_nullable", "column_default", "ordinal_position", "comment", "extra", "is_primary_key"}, []driver.Value{"id", "integer", "NO", nil, int64(1), "identifier", "", true}), nil
	}
	return nil, fmt.Errorf("unexpected query: %s; args=%v", query, args)
}

func rows(columns []string, values ...[]driver.Value) driver.Rows {
	return &fakeRows{columns: columns, values: values}
}
func (r *fakeRows) Columns() []string { return r.columns }
func (r *fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(destination []driver.Value) error {
	if r.index >= len(r.values) {
		return io.EOF
	}
	copy(destination, r.values[r.index])
	r.index++
	return nil
}

func openFakeDB(t *testing.T, engine string) *sql.DB {
	return openFakeDBWithLog(t, engine, nil)
}

func openFakeDBWithLog(t *testing.T, engine string, log *queryLog) *sql.DB {
	t.Helper()
	name := fmt.Sprintf("uq-metadata-%s-%d", engine, fakeDriverSequence.Add(1))
	expanded := engine == EngineMySQL || engine == EnginePostgreSQL
	sql.Register(name, fakeDriver{engine: engine, log: log, expanded: expanded})
	db, err := sql.Open(name, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func openExpandedFakeDB(t *testing.T, engine, variant string, log *queryLog, opens *atomic.Int64) *sql.DB {
	t.Helper()
	name := fmt.Sprintf("uq-expanded-metadata-%s-%d", engine, fakeDriverSequence.Add(1))
	sql.Register(name, fakeDriver{
		engine: engine, log: log, expanded: true, expandedVariant: variant, opens: opens,
	})
	db, err := sql.Open(name, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func (c *fakeConn) expandedRows(query string) (driver.Rows, error) {
	if c.expandedVariant == "authentication" {
		return nil, errors.New("access denied for user")
	}
	if strings.Contains(query, "VERSION()") {
		return rows([]string{"version"}, []driver.Value{"test-1.0"}), nil
	}
	if c.expandedVariant == "missing-column" && strings.HasPrefix(query, "SHOW FULL TABLES") {
		return rows([]string{"Table_type"}, []driver.Value{"BASE TABLE"}), nil
	}
	if c.expandedVariant == "invalid-bool" && strings.Contains(query, "has_schema_privilege") {
		return rows([]string{"schema_name", "can_create"}, []driver.Value{"public", "invalid"}), nil
	}
	if c.engine == EngineMySQL || c.engine == EngineMySQLInstance {
		switch {
		case query == "SHOW DATABASES":
			return rows([]string{"Database"},
				[]driver.Value{"information_schema"}, []driver.Value{"zeta"}, []driver.Value{"app"}, []driver.Value{"mysql"}), nil
		case strings.HasPrefix(query, "SHOW FULL TABLES"):
			return rows([]string{"Tables_in_app", "Table_type"},
				[]driver.Value{"z-orders", "BASE TABLE"},
				[]driver.Value{"a-orders", "VIEW"}), nil
		case strings.HasPrefix(query, "SHOW TABLE STATUS"):
			return rows([]string{"Name", "Engine", "Collation", "Comment"},
				[]driver.Value{"z-orders", "InnoDB", "utf8mb4", "orders"},
				[]driver.Value{"a-orders", nil, nil, "view orders"}), nil
		case strings.HasPrefix(query, "SHOW FULL COLUMNS"):
			return rows([]string{
				"Field", "Type", "Collation", "Null", "Key", "Default", "Extra", "Privileges", "Comment",
			}, []driver.Value{
				"id", "INT", nil, "NO", "PRI", nil, "", "select,insert", "identifier",
			}), nil
		case query == "SELECT CURRENT_ROLE() AS current_role":
			return rows([]string{"current_role"}, []driver.Value{"`reporting`@`%`"}), nil
		case strings.HasPrefix(query, "SHOW GRANTS"):
			return rows([]string{"grant"},
				[]driver.Value{"GRANT SELECT, CREATE ON *.* TO `user`@`%`"},
				[]driver.Value{"GRANT INSERT ON `app`.* TO `user`@`%`"},
				[]driver.Value{"REVOKE CREATE ON `restricted`.* FROM `user`@`%`"}), nil
		}
	}
	if c.engine == EnginePostgreSQL || c.engine == EnginePostgreSQLDatabase {
		switch {
		case strings.Contains(query, "has_schema_privilege"):
			return rows([]string{"schema_name", "can_create"},
				[]driver.Value{"public", true}, []driver.Value{"pg_temp_1", false}), nil
		case strings.Contains(query, "information_schema.schemata"):
			return rows([]string{"schema_name"},
				[]driver.Value{"public"}, []driver.Value{"pg_temp_1"}), nil
		case strings.Contains(query, "information_schema.tables"):
			if strings.Contains(query, "AND t.table_name = $2") {
				return rows([]string{"table_name", "table_type", "table_comment", "table_engine", "table_collation"},
					[]driver.Value{"orders", "BASE TABLE", "orders comment", "", ""}), nil
			}
			return rows([]string{"table_name", "table_type", "table_comment", "table_engine", "table_collation"},
				[]driver.Value{"z-orders", "BASE TABLE", "orders comment", "", ""},
				[]driver.Value{"a-orders", "VIEW", "view orders", "", ""}), nil
		case strings.Contains(query, "information_schema.columns"):
			return rows([]string{
				"column_name", "data_type", "udt_schema", "native_type", "domain_schema", "domain_name",
				"is_nullable", "column_default", "ordinal_position", "comment", "extra",
				"character_maximum_length", "numeric_precision", "numeric_scale", "datetime_precision",
				"is_primary_key",
			}, []driver.Value{
				"id", "integer", "pg_catalog", "int4", nil, nil, "NO", nil, int64(1), "identifier", "",
				nil, int64(32), int64(0), nil, true,
			}), nil
		}
	}
	return nil, fmt.Errorf("unexpected expanded query: %s", query)
}

func TestClickHouseSQLIsIsolatedFromOtherEngineBranches(t *testing.T) {
	tests := []struct {
		engine       string
		wantFragment string
		forbid       string
	}{
		{EngineClickHouse, "SHOW FULL COLUMNS FROM `app`.`users`", "system."},
		{EngineDoris, "SHOW FULL COLUMNS FROM `internal`.`app`.`users`", "information_schema"},
		{EngineMySQL, "SHOW FULL COLUMNS FROM `z-orders` FROM `app`", "information_schema"},
		{EnginePostgreSQL, "information_schema.columns", "SHOW FULL COLUMNS"},
	}
	for _, test := range tests {
		t.Run(test.engine, func(t *testing.T) {
			log := &queryLog{}
			provider, err := New(openFakeDBWithLog(t, test.engine, log), Config{Engine: test.engine, LogicalCatalog: "catalog"})
			if err != nil {
				t.Fatal(err)
			}
			tableName := "users"
			if test.engine == EngineMySQL {
				tableName = "z-orders"
			}
			if _, err := provider.LoadTable(context.Background(), "catalog", "app", tableName); err != nil {
				t.Fatal(err)
			}
			joined := strings.Join(log.values(), "\n")
			if !strings.Contains(joined, test.wantFragment) || strings.Contains(joined, test.forbid) {
				t.Fatalf("unexpected %s SQL:\n%s", test.engine, joined)
			}
		})
	}
}

func TestCanonicalAndAliasUseSameMetadataScope(t *testing.T) {
	tests := []struct {
		engine    string
		canonical string
		want      []string
	}{
		{EngineMySQL, EngineMySQL, []string{"app", "zeta"}},
		{EngineMySQLInstance, EngineMySQL, []string{"app", "zeta"}},
		{EnginePostgreSQL, EnginePostgreSQL, []string{"public"}},
		{EnginePostgreSQLDatabase, EnginePostgreSQL, []string{"public"}},
	}
	for _, test := range tests {
		t.Run(test.engine, func(t *testing.T) {
			db := openExpandedFakeDB(t, test.canonical, "", nil, nil)
			provider, err := New(db, Config{
				Engine: test.engine, LogicalCatalog: "catalog", DefaultSchema: "other\nschema",
			})
			if err != nil {
				t.Fatal(err)
			}
			if provider.Engine() != test.canonical {
				t.Fatalf("engine = %q, want %q", provider.Engine(), test.canonical)
			}
			schemas, err := provider.ListSchemas(context.Background(), "catalog", false)
			if err != nil || !reflect.DeepEqual(schemaNames(schemas), test.want) {
				t.Fatalf("filtered schemas = %#v, error = %v, want %v", schemas, err, test.want)
			}
		})
	}
}

func TestCanonicalAndAliasErrorClassificationMatch(t *testing.T) {
	for _, engine := range []string{EngineMySQL, EngineMySQLInstance, EnginePostgreSQL, EnginePostgreSQLDatabase} {
		t.Run(engine, func(t *testing.T) {
			db := openExpandedFakeDB(t, engine, "authentication", nil, nil)
			provider, err := New(db, Config{Engine: engine, LogicalCatalog: "catalog"})
			if err != nil {
				t.Fatal(err)
			}
			_, err = provider.ListSchemas(context.Background(), "catalog")
			var metadataErr *uq.MetadataError
			if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataAuthentication {
				t.Fatalf("expected authentication error, got %v", err)
			}
		})
	}
}

func TestDefaultSchemaValidationForClickHouseAndDoris(t *testing.T) {
	for _, engine := range []string{EngineClickHouse, EngineDoris, EngineDorisInstance} {
		t.Run(engine, func(t *testing.T) {
			db := openFakeDB(t, engine)
			_, err := New(db, Config{Engine: engine, LogicalCatalog: "catalog", DefaultSchema: "bad\nschema"})
			var metadataErr *uq.MetadataError
			if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataInvalidRequest {
				t.Fatalf("expected invalid default schema error, got %v", err)
			}
		})
	}
}

func TestMySQLGrantParserHandlesDatabaseScopeAndPartialRevoke(t *testing.T) {
	global, database, revoked, err := parseMySQLGrants([]string{
		"GRANT SELECT, CREATE ON *.* TO `user`@`%`",
		"GRANT INSERT ON `app`.* TO `user`@`%`",
		"REVOKE CREATE ON `restricted`.* FROM `user`@`%`",
		"GRANT SELECT ON `app`.`orders` TO `user`@`%`",
		"GRANT `reporting`@`%` TO `user`@`%`",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(global, map[string]bool{"SELECT": true, "CREATE": true}) ||
		!reflect.DeepEqual(database, map[string]map[string]bool{"app": {"INSERT": true}}) ||
		!reflect.DeepEqual(revoked, map[string]map[string]bool{"restricted": {"CREATE": true}}) {
		t.Fatalf("unexpected grant snapshot: global=%#v database=%#v revoked=%#v", global, database, revoked)
	}
	if _, _, _, err := parseMySQLGrants([]string{"GRANT SELECT ON app_%.* TO `user`@`%`"}); err == nil {
		t.Fatal("expected wildcard database grant to fail closed")
	} else {
		var metadataErr *uq.MetadataError
		if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataMapping {
			t.Fatalf("expected mapping error, got %v", err)
		}
	}
}

func TestMySQLShowMetadataNormalizesTypesAndActiveRoles(t *testing.T) {
	roles, err := parseMySQLActiveRoles("`reporting`@`%`,`writer`@`localhost`")
	if err != nil || !reflect.DeepEqual(roles, [][2]string{{"reporting", "%"}, {"writer", "localhost"}}) {
		t.Fatalf("unexpected active roles: %#v, error=%v", roles, err)
	}
	noRoles, err := parseMySQLActiveRoles("NONE")
	if err != nil || len(noRoles) != 0 {
		t.Fatalf("NONE must produce no active roles: %#v, error=%v", noRoles, err)
	}

	rows, columns, err := normalizeMySQLColumnRows([]map[string]any{
		{
			"field": "amount", "type": "DECIMAL(10,2)", "collation": nil,
			"null": "YES", "key": "", "default": nil, "extra": "", "comment": "amount",
		},
		{
			"field": "created_at", "type": "DATETIME(6)", "collation": nil,
			"null": "NO", "key": "", "default": nil, "extra": "", "comment": "created",
		},
		{
			"field": "name", "type": "VARCHAR(64)", "collation": "utf8mb4_0900_ai_ci",
			"null": "NO", "key": "PRI", "default": nil, "extra": "", "comment": "name",
		},
	}, []string{"field", "type", "collation", "null", "key", "default", "extra", "comment"})
	if err != nil {
		t.Fatal(err)
	}
	if len(columns) != 8 || rows[0]["data_type"] != "decimal" || rows[0]["numeric_precision"] != int64(10) ||
		rows[0]["numeric_scale"] != int64(2) || rows[1]["datetime_precision"] != int64(6) ||
		rows[2]["character_maximum_length"] != int64(64) || rows[2]["is_primary_key"] != true {
		t.Fatalf("unexpected SHOW column normalization: columns=%#v rows=%#v", columns, rows)
	}
	if dataType, err := canonicalMetadataType(EngineMySQL, rows[0]); err != nil || dataType != "decimal(10,2)" {
		t.Fatalf("decimal SHOW type was not canonicalized: %q, error=%v", dataType, err)
	}
	if dataType, err := canonicalMetadataType(EngineMySQL, rows[1]); err != nil || dataType != "timestamp(6)" {
		t.Fatalf("temporal SHOW type was not canonicalized: %q, error=%v", dataType, err)
	}
	if dataType, err := canonicalMetadataType(EngineMySQL, rows[2]); err != nil || dataType != "varchar(64)" {
		t.Fatalf("character SHOW type was not canonicalized: %q, error=%v", dataType, err)
	}
}

func TestMySQLGrantParserIsOrderIndependentAndPreservesExplicitDatabaseGrants(t *testing.T) {
	lines := []string{
		"GRANT SELECT ON *.* TO `user`@`%`",
		"REVOKE SELECT ON `app`.* FROM `user`@`%`",
		"GRANT SELECT ON `app`.* TO `user`@`%`",
	}
	global, database, revoked, err := parseMySQLGrants(lines)
	if err != nil {
		t.Fatal(err)
	}
	reorderedGlobal, reorderedDatabase, reorderedRevoked, err := parseMySQLGrants([]string{
		lines[2], lines[0], lines[1],
	})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(global, reorderedGlobal) ||
		!reflect.DeepEqual(database, reorderedDatabase) ||
		!reflect.DeepEqual(revoked, reorderedRevoked) {
		t.Fatalf("grant parsing depends on row order: %#v %#v %#v vs %#v %#v %#v",
			global, database, revoked, reorderedGlobal, reorderedDatabase, reorderedRevoked)
	}
	effective := map[string]bool{}
	for privilege := range global {
		if !revoked["app"][privilege] {
			effective[privilege] = true
		}
	}
	for privilege := range database["app"] {
		effective[privilege] = true
	}
	if !effective["SELECT"] {
		t.Fatal("explicit database grant must remain an independent authorization source")
	}
}

func TestExpandedMySQLProviderUsesTypedMetadataAndExactTableLookup(t *testing.T) {
	log := &queryLog{}
	opens := &atomic.Int64{}
	provider, err := New(openExpandedFakeDB(t, EngineMySQLInstance, "", log, opens), Config{
		Engine: EngineMySQLInstance, LogicalCatalog: "catalog", DefaultSchema: "app",
	})
	if err != nil {
		t.Fatal(err)
	}
	schemas, err := provider.ListSchemas(context.Background(), "catalog")
	if err != nil || !reflect.DeepEqual(
		[]string{schemas[0].Name, schemas[1].Name, schemas[2].Name, schemas[3].Name},
		[]string{"app", "information_schema", "mysql", "zeta"}) {
		t.Fatalf("unexpected MySQL instance schemas: %#v %v", schemas, err)
	}
	userSchemas, err := provider.ListSchemas(context.Background(), "catalog", false)
	if err != nil || !reflect.DeepEqual(
		[]string{userSchemas[0].Name, userSchemas[1].Name}, []string{"app", "zeta"}) {
		t.Fatalf("unexpected filtered MySQL schemas: %#v %v", userSchemas, err)
	}
	tables, err := provider.ListTables(context.Background(), "catalog", "app")
	if err != nil || !reflect.DeepEqual(
		[]string{tables[0].Name, tables[1].Name}, []string{"a-orders", "z-orders"}) {
		t.Fatalf("unexpected MySQL instance tables: %#v %v", tables, err)
	}
	loaded, err := provider.LoadTable(context.Background(), "catalog", "app", "z-orders")
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Comment != "orders" || len(loaded.Columns) != 1 ||
		loaded.Columns[0].DataType != "integer" || !loaded.Columns[0].PrimaryKey {
		t.Fatalf("unexpected MySQL expanded table: %#v", loaded)
	}
	joined := strings.Join(log.values(), "\n")
	if !strings.Contains(joined, "SHOW FULL TABLES FROM `app`") ||
		!strings.Contains(joined, "SHOW FULL COLUMNS FROM `z-orders` FROM `app`") {
		t.Fatalf("expanded table lookup did not use MySQL SHOW metadata:\n%s", joined)
	}

	privilegeOpens := &atomic.Int64{}
	privileges, err := func() ([]uq.DatabasePrivilegeMetadata, error) {
		privilegeProvider, providerErr := New(openExpandedFakeDB(
			t, EngineMySQLInstance, "", nil, privilegeOpens), Config{
			Engine: EngineMySQLInstance, LogicalCatalog: "catalog",
		})
		if providerErr != nil {
			return nil, providerErr
		}
		return privilegeProvider.ListDatabasePrivileges(context.Background(), "catalog")
	}()
	if err != nil {
		t.Fatal(err)
	}
	app := privileges[0]
	if app.Name != "app" || app.CanSelect == nil || !*app.CanSelect ||
		app.CanInsert == nil || !*app.CanInsert || app.CanCreateTable == nil || !*app.CanCreateTable {
		t.Fatalf("unexpected MySQL expanded privileges: %#v", privileges)
	}
	if privilegeOpens.Load() != 1 {
		t.Fatalf("privilege evaluation borrowed %d physical connections, want 1", privilegeOpens.Load())
	}
}

func TestExpandedPostgreSQLProviderReadsCommentsPrimaryKeysAndPrivileges(t *testing.T) {
	log := &queryLog{}
	opens := &atomic.Int64{}
	provider, err := New(openExpandedFakeDB(t, EnginePostgreSQLDatabase, "", log, opens), Config{
		Engine: EnginePostgreSQLDatabase, LogicalCatalog: "catalog", DefaultSchema: "public",
	})
	if err != nil {
		t.Fatal(err)
	}
	tables, err := provider.ListTables(context.Background(), "catalog", "public")
	if err != nil || len(tables) != 2 || tables[0].Name != "a-orders" || tables[1].Name != "z-orders" {
		t.Fatalf("unexpected PostgreSQL expanded tables: %#v %v", tables, err)
	}
	loaded, err := provider.LoadTable(context.Background(), "catalog", "public", "orders")
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Comment != "orders comment" || len(loaded.Columns) != 1 || !loaded.Columns[0].PrimaryKey {
		t.Fatalf("unexpected PostgreSQL expanded table: %#v", loaded)
	}
	privileges, err := provider.ListDatabasePrivileges(context.Background(), "catalog")
	if err != nil || len(privileges) != 1 || privileges[0].Name != "public" ||
		privileges[0].CanCreateTable == nil || !*privileges[0].CanCreateTable {
		t.Fatalf("unexpected PostgreSQL expanded privileges: %#v %v", privileges, err)
	}
	if opens.Load() != 1 {
		t.Fatalf("sequential expanded operations opened %d physical connections, want 1", opens.Load())
	}
	if !strings.Contains(strings.Join(log.values(), "\n"), "obj_description") {
		t.Fatal("PostgreSQL expanded table query did not request table comments")
	}
}

func TestExpandedProviderRejectsMissingColumnsAndInvalidBooleanValues(t *testing.T) {
	provider, err := New(openExpandedFakeDB(t, EngineMySQLInstance, "missing-column", nil, nil), Config{
		Engine: EngineMySQLInstance, LogicalCatalog: "catalog",
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = provider.ListTables(context.Background(), "catalog", "app")
	var metadataErr *uq.MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataMapping {
		t.Fatalf("expected missing-column mapping error, got %v", err)
	}

	provider, err = New(openExpandedFakeDB(t, EnginePostgreSQLDatabase, "invalid-bool", nil, nil), Config{
		Engine: EnginePostgreSQLDatabase, LogicalCatalog: "catalog",
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = provider.ListDatabasePrivileges(context.Background(), "catalog")
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataMapping {
		t.Fatalf("expected invalid-boolean mapping error, got %v", err)
	}
}

func TestClickHouseDatabasePrivilegesUseDatabaseScopeAndThreeState(t *testing.T) {
	log := &queryLog{}
	provider, err := New(openFakeDBWithLog(t, EngineClickHouse, log), Config{Engine: EngineClickHouse, LogicalCatalog: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	values, err := provider.ListDatabasePrivileges(context.Background(), "catalog")
	if err != nil {
		t.Fatal(err)
	}
	app := findDatabasePrivilegeValue(t, values, "app")
	if app.CanSelect == nil || !*app.CanSelect || app.CanInsert == nil || *app.CanInsert ||
		app.CanCreateDistributedTable == nil || !*app.CanCreateDistributedTable {
		t.Fatalf("unexpected application privilege values: %#v", app)
	}
	if containsDatabasePrivilegeValue(values, "system") {
		t.Fatalf("default privilege scope must exclude system schemas: %#v", values)
	}
	joined := strings.Join(log.values(), "\n")
	for _, permission := range []string{"SELECT", "INSERT", "ALTER UPDATE", "ALTER DELETE", "CREATE TABLE"} {
		if !strings.Contains(joined, "CHECK GRANT "+permission+" ON `app`.*") {
			t.Fatalf("missing database-wide %s check:\n%s", permission, joined)
		}
	}
	if !strings.Contains(joined, "CHECK GRANT REMOTE ON *.*") {
		t.Fatalf("missing global REMOTE check:\n%s", joined)
	}
}

func findDatabasePrivilegeValue(t *testing.T, values []uq.DatabasePrivilegeMetadata, name string) uq.DatabasePrivilegeMetadata {
	t.Helper()
	for _, value := range values {
		if value.Name == name {
			return value
		}
	}
	t.Fatalf("database privilege %q not found in %#v", name, values)
	return uq.DatabasePrivilegeMetadata{}
}

func containsDatabasePrivilegeValue(values []uq.DatabasePrivilegeMetadata, name string) bool {
	for _, value := range values {
		if value.Name == name {
			return true
		}
	}
	return false
}

func TestClickHouseEmptyCheckGrantResultIsNotInterpretedAsDenied(t *testing.T) {
	provider, err := New(openFakeDB(t, EngineClickHouse), Config{Engine: EngineClickHouse, LogicalCatalog: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{"CHECK GRANT EMPTY", "CHECK GRANT NULL"} {
		_, err = provider.checkGrant(context.Background(), query)
		var metadataErr *uq.MetadataError
		if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataMapping ||
			metadataErr.Msg != "CHECK GRANT returned no result row" {
			t.Fatalf("expected mapping error for %s result, got %v", query, err)
		}
		_, err = provider.optionalCheckGrant(context.Background(), query)
		if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataMapping {
			t.Fatalf("expected optional %s result to preserve mapping error, got %v", query, err)
		}
	}
	_, err = provider.checkGrant(context.Background(), "CHECK GRANT INVALID")
	var metadataErr *uq.MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataMapping ||
		metadataErr.Msg != "CHECK GRANT returned an invalid result value" {
		t.Fatalf("expected mapping error for invalid CHECK GRANT result, got %v", err)
	}
}

func TestClickHouseDistributedCapabilityRequiresRemote(t *testing.T) {
	trueValue, falseValue := boolPointer(true), boolPointer(false)
	tests := []struct {
		canCreate                bool
		clusters, engine, remote *bool
		want                     *bool
	}{
		{false, nil, nil, nil, falseValue},
		{true, falseValue, trueValue, trueValue, falseValue},
		{true, trueValue, trueValue, falseValue, falseValue},
		{true, trueValue, trueValue, trueValue, trueValue},
		{true, trueValue, falseValue, trueValue, nil},
		{true, nil, trueValue, trueValue, nil},
	}
	for _, test := range tests {
		if got := distributedCapability(test.canCreate, test.clusters, test.engine, test.remote); !sameBoolPointer(got, test.want) {
			t.Fatalf("distributedCapability() = %v, want %v", got, test.want)
		}
	}
}

func sameBoolPointer(left, right *bool) bool {
	return left == nil && right == nil || left != nil && right != nil && *left == *right
}

func TestClickHouseColumnKeysAndTableCommentLexer(t *testing.T) {
	if got := keyTokens(" PRI,  SOR unknown "); !reflect.DeepEqual(got, map[string]bool{"PRI": true, "SOR": true, "UNKNOWN": true}) {
		t.Fatalf("unexpected key tokens: %#v", got)
	}
	tests := []struct {
		ddl  string
		want string
		ok   bool
	}{
		{"CREATE TABLE t (x String COMMENT 'column') ENGINE=MergeTree ORDER BY x", "", false},
		{"CREATE TABLE t (x String) ENGINE=URL('COMMENT inside') COMMENT 'real'", "real", true},
		{"CREATE TABLE t (x String, ts DateTime) ENGINE=MergeTree ORDER BY x TTL ts + INTERVAL 1 DAY DELETE WHERE x = 'COMMENT fake' COMMENT 'ttl'", "ttl", true},
		{"CREATE TABLE t (x String) ENGINE=MergeTree ORDER BY x /* COMMENT 'fake' */ COMMENT 'real'", "real", true},
		{"CREATE TABLE t (x String) ENGINE=MergeTree ORDER BY x -- COMMENT 'fake'\nCOMMENT 'it''s real'", "it's real", true},
		{"CREATE TABLE t (x String) ENGINE=MergeTree ORDER BY x COMMENTED 'not-token'", "", false},
	}
	if !nullableValue("YES") || !nullableValue(int64(1)) || nullableValue("NO") {
		t.Fatal("SHOW nullable values were not normalized")
	}
	for _, test := range tests {
		if got, ok := extractTableComment(test.ddl); got != test.want || ok != test.ok {
			t.Fatalf("extractTableComment(%q) = %q, %v; want %q, %v", test.ddl, got, ok, test.want, test.ok)
		}
	}
}

func TestClickHouseIdentifiersSupportQuotedMetadataNames(t *testing.T) {
	name := "\u9500\u552e table`\\name"
	if _, err := metadataName(name, "ClickHouse identifier"); err != nil {
		t.Fatalf("quoted ClickHouse identifier was rejected: %v", err)
	}
	if got, want := quoteIdentifier(name), "`\u9500\u552e table\\`\\\\name`"; got != want {
		t.Fatalf("quoteIdentifier(%q) = %q, want %q", name, got, want)
	}
	if got := qualifiedName(name, "order id"); got != "`\u9500\u552e table\\`\\\\name`.`order id`" {
		t.Fatalf("qualified ClickHouse identifier was not safely quoted: %q", got)
	}
}

func TestClickHouseInternalTablesAndColumnOrderCompatibility(t *testing.T) {
	if !isInternalTable(".inner.events_mv") ||
		!isInternalTable(".inner_id.3b199389-b21f-4e72-ad7b-dc473e99fcbe") ||
		isInternalTable("events_mv") {
		t.Fatal("materialized-view backing table detection is incorrect")
	}
	rows := []map[string]any{
		{"field": "id"}, {"field": "payload"}, {"field": "status"}, {"field": "tags"},
	}
	description := []map[string]any{
		{"name": "id"}, {"name": "status"}, {"name": "tags"}, {"name": "payload"},
	}
	ordered := orderClickHouseColumnRows(rows, description)
	got := make([]string, 0, len(ordered))
	for _, row := range ordered {
		got = append(got, stringValue(row["field"]))
	}
	if !reflect.DeepEqual(got, []string{"id", "status", "tags", "payload"}) {
		t.Fatalf("unexpected column order: %#v", got)
	}
	for _, message := range []string{"Database analytics does not exist", "Database analytics doesn't exist"} {
		if !isNotFoundFailure(errors.New(message)) {
			t.Fatalf("not-found variant was not recognized: %s", message)
		}
	}
}

func TestProvidersExposeTypedMetadataWithoutArbitrarySQL(t *testing.T) {
	for _, engine := range []string{EngineClickHouse, EngineDoris, EngineMySQL, EnginePostgreSQL} {
		t.Run(engine, func(t *testing.T) {
			provider, err := New(openFakeDB(t, engine), Config{Engine: engine, LogicalCatalog: "catalog"})
			if err != nil {
				t.Fatal(err)
			}
			catalogs, err := provider.ListCatalogs(context.Background())
			if err != nil || catalogs[0].Type != "RELATIONAL" ||
				catalogs[0].Provider != engine || catalogs[0].Properties["engine"] != engine ||
				catalogs[0].Properties["metadataTransport"] != "sql" {
				t.Fatalf("catalog metadata failed: %#v %v", catalogs, err)
			}
			schemas, err := provider.ListSchemas(context.Background(), "catalog")
			wantSchema := "app"
			if engine == EnginePostgreSQL {
				wantSchema = "public"
			}
			foundSchema := false
			for _, schema := range schemas {
				foundSchema = foundSchema || schema.Name == wantSchema
			}
			if err != nil || !foundSchema {
				t.Fatalf("schemas failed: %#v %v", schemas, err)
			}
			tableName := "users"
			if engine == EngineMySQL {
				tableName = "z-orders"
			}
			table, err := provider.LoadTable(context.Background(), "catalog", "app", tableName)
			if err != nil {
				t.Fatal(err)
			}
			wantPrimary := engine != EngineDoris
			if table.Comment == "" || len(table.Columns) != 1 || table.Columns[0].Name != "id" ||
				table.Columns[0].PrimaryKey != wantPrimary {
				t.Fatalf("unexpected table metadata: %#v", table)
			}
		})
	}
}

func TestProviderRejectsUnknownEngineAndCatalog(t *testing.T) {
	_, err := New(openFakeDB(t, "unknown"), Config{Engine: "unknown", LogicalCatalog: "catalog"})
	var metadataErr *uq.MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataInvalidConfig {
		t.Fatalf("expected invalid config, got %v", err)
	}
	provider, err := New(openFakeDB(t, EngineMySQL), Config{Engine: EngineMySQL, LogicalCatalog: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = provider.ListSchemas(context.Background(), "other")
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataNotFound {
		t.Fatalf("expected not found, got %v", err)
	}
}

func TestProviderReportsUnsupportedPartitionsAsUnavailable(t *testing.T) {
	provider, err := New(openFakeDB(t, EngineMySQL), Config{Engine: EngineMySQL, LogicalCatalog: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = provider.ListPartitions(context.Background(), "catalog", "app", "users", 10)
	var metadataErr *uq.MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataUnavailable {
		t.Fatalf("expected unavailable partition metadata, got %v", err)
	}
}

func TestMySQLProviderAllowsVisibleSchemaDrillDown(t *testing.T) {
	provider, err := New(openFakeDB(t, EngineMySQL), Config{
		Engine: EngineMySQL, LogicalCatalog: "catalog",
	})
	if err != nil {
		t.Fatal(err)
	}
	tables, err := provider.ListTables(context.Background(), "catalog", "other_database")
	if err != nil || len(tables) != 2 {
		t.Fatalf("visible database must support table drill-down: %#v, %v", tables, err)
	}
}

func TestCancellationWrappedAsNetworkErrorFailsClosed(t *testing.T) {
	classified := classifyError(&net.OpError{
		Op: "query", Net: "tcp", Err: context.Canceled,
	})
	var metadataErr *uq.MetadataError
	if !errors.As(classified, &metadataErr) || metadataErr.Class != uq.MetadataUnknown ||
		metadataErr.Class.AllowsFallback() || !errors.Is(classified, context.Canceled) {
		t.Fatalf("expected wrapped cancellation to fail closed, got %v", classified)
	}
}

func TestClickHouseErrorExposesSanitizedCause(t *testing.T) {
	provider := &Provider{config: Config{Engine: EngineClickHouse}}
	original := errors.New("Code: 62. SYNTAX_ERROR password=secret clickhouse://user:secret@example:9000/default")
	err := provider.exposeClickHouseError(provider.classifyError(original))
	var metadataErr *uq.MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataUnknown || !errors.Is(err, original) {
		t.Fatalf("classification or cause lost: %v", err)
	}
	if !strings.Contains(err.Error(), "Code: 62") || !strings.Contains(err.Error(), "SYNTAX_ERROR") || strings.Contains(err.Error(), "secret") {
		t.Fatalf("error detail missing or sensitive data exposed: %v", err)
	}
	if metadataErr.Msg != err.Error() {
		t.Fatalf("structured message differs from printable message: %#v", metadataErr)
	}
}

func TestExistingTypedErrorsKeepPriorOptionalClassification(t *testing.T) {
	original := &uq.MetadataError{Class: uq.MetadataUnknown, Msg: "syntax error from driver", Cause: errors.New("cause")}
	provider := &Provider{config: Config{Engine: EngineClickHouse}}
	classified := provider.classifyError(original)
	if !isOptionalMetadataFailure(classified) || provider.exposeClickHouseError(classified) != original {
		t.Fatal("an already classified driver error must keep its prior behavior and identity")
	}
	for _, test := range []struct {
		engine string
		count  int
	}{
		{"clickhouse-typed-missing", 0},
		{"clickhouse-typed-ddl", 1},
	} {
		provider, err := New(openFakeDB(t, test.engine), Config{Engine: EngineClickHouse, LogicalCatalog: "catalog"})
		if err != nil {
			t.Fatal(err)
		}
		values, err := provider.ListTables(context.Background(), "catalog", "app")
		if err != nil || len(values) != test.count {
			t.Fatalf("previous typed-error behavior changed for %s: %#v, %v", test.engine, values, err)
		}
	}
}

func TestUnsupportedCheckGrantOnlyMatchesLegacySyntax(t *testing.T) {
	if !isUnsupportedClickHouseCheckGrant(errors.New("Code: 62. Syntax error: failed at GRANT. Expected TABLE")) {
		t.Fatal("23.3 CHECK GRANT syntax failure not recognized")
	}
	if !isUnsupportedClickHouseCheckGrant(errors.New("Code: 62. Syntax error: failed at position 7 ('GRANT'): GRANT SELECT ON default.*. Expected one of: ALL TABLES, TABLE")) {
		t.Fatal("24.8 CHECK GRANT syntax failure not recognized")
	}
	for _, message := range []string{"Code: 62. Syntax error: invalid expression", "Code: 497. Not enough privileges", "connection timeout",
		"Code: 62. Syntax error: failed at position 7 ('SELECT'): SELECT 1. Expected one of: ALL TABLES, TABLE",
		"Code: 497. Syntax error: failed at position 7 ('GRANT'): GRANT SELECT. Expected one of: ALL TABLES, TABLE",
		"Code: 62. Syntax error: failed at position 15 ('SELECT'): SELECT `syntax error: failed at position 7 ('GRANT'): expected one of: ALL TABLES, TABLE`. Expected IDENTIFIER",
		"Code: 62. Syntax error: failed at position 7 ('GRANT'): GRANT `expected one of: ALL TABLES, TABLE`. Expected one of: SELECT, USE"} {
		if isUnsupportedClickHouseCheckGrant(errors.New(message)) {
			t.Fatalf("unrelated error was swallowed: %s", message)
		}
	}
	for _, class := range []uq.MetadataErrorClass{uq.MetadataNetwork, uq.MetadataTimeout, uq.MetadataPermission} {
		err := &uq.MetadataError{Class: class, Msg: "Code: 62. Syntax error: COLUMNS. Expected TABLE; expected one of: DATABASES"}
		if isUnsupportedClickHouseCheckGrant(err) || isUnsupportedClickHouseShowColumns(err) {
			t.Fatalf("classified %s failure must not trigger legacy fallback", class)
		}
	}
	canceled := &uq.MetadataError{Class: uq.MetadataUnknown,
		Msg: "Code: 62. Syntax error: COLUMNS. Expected TABLE; expected one of: DATABASES", Cause: context.Canceled}
	if isUnsupportedClickHouseCheckGrant(canceled) || isUnsupportedClickHouseShowColumns(canceled) {
		t.Fatal("cancellation must not trigger legacy fallback")
	}
	nested := &uq.MetadataError{Class: uq.MetadataUnknown,
		Msg:   "Code: 62. Syntax error: COLUMNS. Expected TABLE; expected one of: DATABASES",
		Cause: &uq.MetadataError{Class: uq.MetadataPermission, Msg: "denied"}}
	if isUnsupportedClickHouseCheckGrant(nested) || isUnsupportedClickHouseShowColumns(nested) {
		t.Fatal("nested permission failure must not trigger legacy fallback")
	}
}

func TestClickHouseErrorDetailsDoNotChangeFailureControlFlow(t *testing.T) {
	for _, engine := range []string{"clickhouse-missing", "clickhouse-denied", "clickhouse-ddl-syntax"} {
		t.Run(engine, func(t *testing.T) {
			provider, err := New(openFakeDB(t, engine), Config{Engine: EngineClickHouse, LogicalCatalog: "catalog"})
			if err != nil {
				t.Fatal(err)
			}
			values, err := provider.ListTables(context.Background(), "catalog", "app")
			if err == nil {
				t.Fatalf("expected underlying failure, got %#v", values)
			}
			if engine == "clickhouse-denied" {
				var metadataErr *uq.MetadataError
				if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataPermission {
					t.Fatalf("permission error changed classification: %v", err)
				}
			}
		})
	}
}

func TestClickHouseLegacyUnsupportedGrantsRemainUnknown(t *testing.T) {
	for _, engine := range []string{"legacy-grants", "legacy-grants-24"} {
		t.Run(engine, func(t *testing.T) {
			provider, err := New(openFakeDB(t, engine), Config{Engine: EngineClickHouse, LogicalCatalog: "catalog"})
			if err != nil {
				t.Fatal(err)
			}
			values, err := provider.ListDatabasePrivileges(context.Background(), "catalog")
			if err != nil || len(values) != 1 || values[0].CanSelect != nil || values[0].CanCreateTable != nil ||
				values[0].CanCreateDistributedTable != nil {
				t.Fatalf("legacy grants must be unknown: %#v, %v", values, err)
			}
		})
	}
}

func TestStructured24GrantSyntaxPreservesErrorBoundaries(t *testing.T) {
	provider := &Provider{config: Config{Engine: EngineClickHouse}}
	for _, name := range []string{"timeout_events", "authentication_events"} {
		query := "CHECK GRANT SELECT ON `" + name + "`.*"
		serverError := &chproto.Exception{Code: 62, Message: "Syntax error: failed at position 7 ('GRANT'): " +
			"GRANT SELECT ON `" + name + "`.*. Expected one of: ALL TABLES, TABLE"}
		classified := provider.classifyQueryError(query, serverError)
		if !isUnsupportedClickHouseCheckGrant(classified) {
			t.Fatalf("24.8 syntax error for %s must be recognized: %v", name, classified)
		}
		for _, blocked := range []error{errors.Join(context.Canceled, serverError),
			&net.OpError{Op: "read", Net: "tcp", Err: serverError},
			&uq.MetadataError{Class: uq.MetadataPermission, Msg: "denied", Cause: serverError}} {
			if isUnsupportedClickHouseCheckGrant(provider.classifyQueryError(query, blocked)) {
				t.Fatalf("unrelated failure must not trigger fallback: %v", blocked)
			}
		}
		var original *uq.MetadataError
		if err := provider.classifyQueryError("SELECT * FROM "+name, serverError); !errors.As(err, &original) ||
			(name == "timeout_events" && original.Class != uq.MetadataTimeout) ||
			(name == "authentication_events" && original.Class != uq.MetadataAuthentication) {
			t.Fatalf("non-CHECK query classification changed: %v", err)
		}
	}
}

func TestClickHouseLegacyColumnsUseServerKeyFlags(t *testing.T) {
	provider, err := New(openFakeDB(t, "legacy-clickhouse"), Config{Engine: EngineClickHouse, LogicalCatalog: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	table, err := provider.LoadTable(context.Background(), "catalog", "app", "users")
	if err != nil || len(table.Columns) != 1 || !table.Columns[0].PrimaryKey || table.Columns[0].Comment != "identifier" {
		t.Fatalf("legacy metadata = %#v, error = %v", table, err)
	}
	if err := validateClickHouseLegacyColumns([]map[string]any{{"field": "id"}}); err == nil {
		t.Fatal("incomplete legacy rows must fail")
	}
	value := "'new'"
	column := clickHouseColumn(map[string]any{"field": "status", "type": "Nullable(String)", "default": &value}, 1)
	if column.DefaultValue == nil || *column.DefaultValue != value {
		t.Fatalf("nullable default was not dereferenced: %#v", column)
	}
}

func TestStructuredLegacySyntaxIgnoresKeywordsInIdentifiers(t *testing.T) {
	provider, err := New(openFakeDB(t, "legacy-keyword"), Config{Engine: EngineClickHouse, LogicalCatalog: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"timeout_events", "authentication_events"} {
		_, err := provider.query(context.Background(), "SHOW FULL COLUMNS FROM `app`.`"+name+"`")
		if err == nil || !isUnsupportedClickHouseShowColumns(err) {
			t.Fatalf("structured 23.3 columns error for %s did not trigger fallback: %v", name, err)
		}
		_, err = provider.query(context.Background(), "CHECK GRANT SELECT ON `"+name+"`.*")
		if err == nil || !isUnsupportedClickHouseCheckGrant(err) {
			t.Fatalf("structured 23.3 grant error for %s did not trigger fallback: %v", name, err)
		}
	}
}

func TestStructuredLegacySyntaxDoesNotOverrideOtherFailures(t *testing.T) {
	provider := &Provider{config: Config{Engine: EngineClickHouse}}
	serverError := &chproto.Exception{Code: 62,
		Message: "Syntax error: COLUMNS FROM timeout_events. Expected one of: DATABASES"}
	query := "SHOW FULL COLUMNS FROM `app`.`timeout_events`"
	for _, err := range []error{
		errors.Join(context.Canceled, serverError),
		&net.OpError{Op: "read", Net: "tcp", Err: serverError},
		&uq.MetadataError{Class: uq.MetadataPermission, Msg: "denied", Cause: serverError},
	} {
		classified := provider.classifyQueryError(query, err)
		if isUnsupportedClickHouseShowColumns(classified) {
			t.Fatalf("unrelated failure must not trigger fallback: %v", classified)
		}
	}
	classified := provider.classifyQueryError("SELECT * FROM timeout_events", serverError)
	var metadataErr *uq.MetadataError
	if !errors.As(classified, &metadataErr) || metadataErr.Class != uq.MetadataTimeout {
		t.Fatalf("non-target query classification changed: %v", classified)
	}
}
