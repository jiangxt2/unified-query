package sqlmetadata

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"
	uq "github.com/jiangxt2/unified-query/go/v2"
)

func TestDorisIdentifierQuotingAndTypeNormalization(t *testing.T) {
	quoted, err := quoteDorisSegment("\u9500\u552e.\u660e\u7ec6 `2026`", "database")
	if err != nil || quoted != "`\u9500\u552e.\u660e\u7ec6 ``2026```" {
		t.Fatalf("unexpected quoted Doris identifier %q, error=%v", quoted, err)
	}
	qualified, err := dorisQualifiedName("space db", "table.name")
	if err != nil || qualified != "`internal`.`space db`.`table.name`" {
		t.Fatalf("unexpected qualified Doris name %q, error=%v", qualified, err)
	}
	for _, value := range []string{"", "bad\x00name", "bad\nname", "bad\x7fname"} {
		_, err := quoteDorisSegment(value, "database")
		var metadataErr *uq.MetadataError
		if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataInvalidRequest {
			t.Fatalf("expected invalid Doris identifier %q, got %v", value, err)
		}
	}
	tests := map[string]string{
		"BOOLEAN":          "boolean",
		"TINYINT(1)":       "boolean",
		"TINYINT(4)":       "byte",
		"SMALLINT(6)":      "short",
		"INT(11)":          "integer",
		"BIGINT(20)":       "long",
		"DECIMALV3(18, 2)": "decimal(18,2)",
		"DATETIME":         "timestamp(0)",
		"DATETIMEV2(0)":    "timestamp(0)",
		"DATETIME(6)":      "timestamp(6)",
		"DATETIMEV2(6)":    "timestamp(6)",
		"VARCHAR(32)":      "varchar(32)",
		"TEXT":             "string",
		"ARRAY<INT>":       "ARRAY<INT>",
		"MAP<STRING,INT>":  "MAP<STRING,INT>",
	}
	for input, expected := range tests {
		if actual := normalizeDorisType(input); actual != expected {
			t.Fatalf("normalizeDorisType(%q)=%q, want %q", input, actual, expected)
		}
	}
}

func TestDorisDatabasePrivilegesUseOnlyDatabaseWideSelectAndLoad(t *testing.T) {
	values, err := dorisDatabasePrivileges("catalog", []string{"sales.eu", "table_only"}, map[string]any{
		"globalprivs":   nil,
		"catalogprivs":  "internal: Usage_priv",
		"databaseprivs": "internal.sales.eu: Load_priv; internal.sales.eu: Select_priv; external.other: Load_priv",
		"tableprivs":    "internal.table_only.events: Select_priv",
	})
	if err != nil {
		t.Fatal(err)
	}
	sales := findDorisPrivilege(t, values, "sales.eu")
	if sales.CanSelect == nil || !*sales.CanSelect || sales.CanInsert == nil || !*sales.CanInsert ||
		sales.CanUpdate == nil || !*sales.CanUpdate || sales.CanDelete == nil || !*sales.CanDelete {
		t.Fatalf("unexpected sales privileges: %#v", sales)
	}
	if sales.CanCreateTable != nil || sales.CanCreateDistributedTable != nil {
		t.Fatalf("Doris creation privileges must remain unknown: %#v", sales)
	}
	tableOnly := findDorisPrivilege(t, values, "table_only")
	if tableOnly.CanSelect == nil || *tableOnly.CanSelect || tableOnly.CanInsert == nil || *tableOnly.CanInsert {
		t.Fatalf("table grants must not become database privileges: %#v", tableOnly)
	}
	encoded, err := json.Marshal(sales)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(encoded), `"canCreateTable":null`) ||
		!strings.Contains(string(encoded), `"canCreateDistributedTable":null`) {
		t.Fatalf("unknown Doris privileges were not preserved as null: %s", encoded)
	}
}

func TestDorisLoadOnlyAdminAndMalformedGrantProtocol(t *testing.T) {
	loadOnly, err := dorisDatabasePrivileges("catalog", []string{"load_db"}, map[string]any{
		"globalprivs": "NULL", "catalogprivs": nil,
		"databaseprivs": "internal.load_db: Load_priv",
	})
	if err != nil {
		t.Fatal(err)
	}
	value := loadOnly[0]
	if *value.CanSelect || !*value.CanInsert || *value.CanUpdate || !*value.CanDelete {
		t.Fatalf("unexpected LOAD-only mapping: %#v", value)
	}
	admin, err := dorisDatabasePrivileges("catalog", []string{"app"}, map[string]any{
		"globalprivs": "Admin_priv", "catalogprivs": "", "databaseprivs": nil,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !*admin[0].CanSelect || !*admin[0].CanInsert || !*admin[0].CanUpdate || !*admin[0].CanDelete {
		t.Fatalf("global ADMIN was not expanded: %#v", admin[0])
	}
	invalid := []map[string]any{
		{"globalprivs": nil, "catalogprivs": nil},
		{"globalprivs": nil, "catalogprivs": "internal Select_priv", "databaseprivs": nil},
		{"globalprivs": "Select_priv,", "catalogprivs": nil, "databaseprivs": nil},
	}
	for _, row := range invalid {
		_, err := dorisDatabasePrivileges("catalog", []string{"app"}, row)
		var metadataErr *uq.MetadataError
		if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataMapping {
			t.Fatalf("malformed grant protocol must fail closed, got %v", err)
		}
	}
}

func TestDorisCanonicalAndAliasUseInstanceScopeQueryContracts(t *testing.T) {
	defaultLog := &queryLog{}
	defaultProvider, err := New(openFakeDBWithLog(t, EngineDoris, defaultLog), Config{
		Engine: EngineDoris, LogicalCatalog: "catalog", DefaultSchema: "app",
	})
	if err != nil {
		t.Fatal(err)
	}
	schemas, err := defaultProvider.ListSchemas(context.Background(), "catalog")
	if err != nil || !reflect.DeepEqual(schemaNames(schemas), []string{"app", "sales.eu"}) {
		t.Fatalf("unexpected default Doris schemas: %#v, error=%v", schemas, err)
	}
	filtered, err := defaultProvider.ListSchemas(context.Background(), "catalog", false)
	if err != nil || !reflect.DeepEqual(schemaNames(filtered), []string{"app", "sales.eu"}) {
		t.Fatalf("unexpected filtered Doris schemas: %#v, error=%v", filtered, err)
	}
	loaded, err := defaultProvider.LoadTable(context.Background(), "catalog", "app", "users")
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Type != "TABLE" || loaded.Comment != "people" || loaded.StorageFormat != "V2" ||
		loaded.Columns[0].DataType != "long" || loaded.Columns[0].PrimaryKey {
		t.Fatalf("canonical Doris metadata is not instance-wide: %#v", loaded)
	}
	joined := strings.Join(defaultLog.values(), "\n")
	if !strings.Contains(joined, "SHOW DATABASES FROM `internal`") {
		t.Fatalf("canonical Doris did not use instance metadata path:\n%s", joined)
	}

	instanceLog := &queryLog{}
	instanceProvider, err := New(openFakeDBWithLog(t, EngineDoris, instanceLog), Config{
		Engine: EngineDorisInstance, LogicalCatalog: "catalog", DefaultSchema: "app",
	})
	if err != nil {
		t.Fatal(err)
	}
	if instanceProvider.Engine() != EngineDoris {
		t.Fatalf("instance provider exposed engine %q", instanceProvider.Engine())
	}
	schemas, err = instanceProvider.ListSchemas(context.Background(), "catalog")
	if err != nil || !reflect.DeepEqual(schemaNames(schemas), []string{"app", "sales.eu"}) {
		t.Fatalf("unexpected instance schemas: %#v, error=%v", schemas, err)
	}
	instanceLog.mu.Lock()
	instanceLog.queries = nil
	instanceLog.mu.Unlock()
	loaded, err = instanceProvider.LoadTable(context.Background(), "catalog", "app", "users")
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Type != "TABLE" || loaded.StorageFormat != "V2" ||
		loaded.Columns[0].DataType != "long" || loaded.Columns[0].PrimaryKey ||
		loaded.Columns[0].Properties["dorisNativeType"] != "BIGINT(20)" {
		t.Fatalf("unexpected instance Doris metadata: %#v", loaded)
	}
	queries := instanceLog.values()
	if countPrefix(queries, "SHOW FULL TABLES") != 1 || countPrefix(queries, "SHOW FULL COLUMNS") != 1 ||
		countPrefix(queries, "SHOW CREATE TABLE") != 1 || strings.Contains(strings.Join(queries, "\n"), "users_view") {
		t.Fatalf("loadTable did not limit DDL enrichment to its target:\n%s", strings.Join(queries, "\n"))
	}
	privileges, err := instanceProvider.ListDatabasePrivileges(context.Background(), "catalog")
	if err != nil {
		t.Fatal(err)
	}
	app := findDorisPrivilege(t, privileges, "app")
	if *app.CanSelect || !*app.CanInsert || *app.CanUpdate || !*app.CanDelete ||
		app.CanCreateTable != nil || app.CanCreateDistributedTable != nil {
		t.Fatalf("unexpected instance database privileges: %#v", app)
	}
}

func TestDorisNativeMetadataThroughResolverPreservesLogicalCatalog(t *testing.T) {
	ctx := context.Background()
	log := &queryLog{}
	provider, err := New(openFakeDBWithLog(t, EngineDoris, log), Config{
		Engine: EngineDorisInstance, LogicalCatalog: "catalog",
	})
	if err != nil {
		t.Fatal(err)
	}
	resolver, err := uq.NewMetadataResolver(uq.MetadataResolverConfig{
		Mode:   uq.DirectOnly,
		Direct: &uq.DirectMetadataConfig{Engine: uq.EngineDoris, Host: "localhost", Catalog: "catalog"},
	}, nil, provider)
	if err != nil {
		t.Fatal(err)
	}

	logicalCatalogs, err := resolver.ListCatalogs(ctx)
	if err != nil || len(logicalCatalogs.Data) != 1 || logicalCatalogs.Data[0].Name != "catalog" || len(log.values()) != 0 {
		t.Fatalf("legacy catalog metadata changed: %#v, error=%v, SQL=%v", logicalCatalogs, err, log.values())
	}
	catalogs, err := resolver.ListDorisCatalogs(ctx)
	if err != nil || !reflect.DeepEqual(catalogs.Data, []uq.DorisCatalogMetadata{
		{Name: "ice", CatalogType: "iceberg"}, {Name: "internal", CatalogType: "internal"}, {Name: "lake", CatalogType: "hms"},
	}) {
		t.Fatalf("unexpected native catalogs: %#v, error=%v", catalogs, err)
	}
	databases, err := resolver.ListDorisDatabases(ctx, "lake")
	if err != nil || !reflect.DeepEqual(schemaNames(databases.Data), []string{"ads.eu", "dwd"}) {
		t.Fatalf("unexpected native databases: %#v, error=%v", databases, err)
	}
	tables, err := resolver.ListDorisTables(ctx, "lake", "dwd")
	if err != nil || len(tables.Data) != 2 || tables.Data[0].Name != "customerXprofile" || tables.Data[1].Name != "customer_profile" {
		t.Fatalf("unexpected native table references: %#v, error=%v", tables, err)
	}
	result, err := resolver.FindDorisTables(ctx, "lake", "customer_profile")
	if err != nil || result.Source != uq.MetadataSourceJDBC || result.Fallback || result.Data.Truncated ||
		!reflect.DeepEqual(result.Data.Matches, []uq.DorisTableReference{
			{Catalog: "lake", Database: "ads.eu", Name: "customer_profile", QualifiedName: "`lake`.`ads.eu`.`customer_profile`"},
			{Catalog: "lake", Database: "dwd", Name: "customer_profile", QualifiedName: "`lake`.`dwd`.`customer_profile`"},
		}) {
		t.Fatalf("unexpected exact matches: %#v, error=%v", result, err)
	}
	capped, err := resolver.FindDorisTables(ctx, "lake", "customer_profile", uq.DorisTableLookupOptions{MaxResults: 1})
	if err != nil || !capped.Data.Truncated || !reflect.DeepEqual(capped.Data.Matches, result.Data.Matches[:1]) {
		t.Fatalf("unexpected capped matches: %#v, error=%v", capped, err)
	}
	before := len(log.values())
	scoped, err := resolver.FindDorisTables(ctx, "lake", "customer_profile", uq.DorisTableLookupOptions{
		Database: "dwd", MaxResults: 1,
	})
	if err != nil || scoped.Data.Truncated || !reflect.DeepEqual(scoped.Data.Matches, result.Data.Matches[1:]) ||
		!reflect.DeepEqual(log.values()[before:], []string{"SHOW TABLES FROM `lake`.`dwd`"}) {
		t.Fatalf("unexpected single database matches: %#v, error=%v, SQL=%v", scoped, err, log.values()[before:])
	}
	missing, err := resolver.FindDorisTables(ctx, "lake", "missing", uq.DorisTableLookupOptions{Database: "dwd"})
	if err != nil || len(missing.Data.Matches) != 0 || missing.Data.Truncated {
		t.Fatalf("expected an empty lookup, got %#v, error=%v", missing, err)
	}
	_, err = resolver.FindDorisTables(ctx, "lake", "customer_profile", uq.DorisTableLookupOptions{Database: "unavailable"})
	var metadataErr *uq.MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataTimeout {
		t.Fatalf("expected a timeout, got %v", err)
	}
}

func TestDorisViewCommentDowngradeRequiresMatchingDriverError(t *testing.T) {
	const denied = "errCode = 2, detailMessage = SHOW CREATE TABLE command denied to user " +
		"'reader'@'localhost' for table 'app: orders_view'"
	for _, test := range []struct {
		name    string
		number  uint16
		state   string
		message string
		want    bool
	}{
		{"doris-3.0", 1142, "42000", "command denied", true},
		{"doris-4.0", 1105, "HY000", denied, true},
		{"authentication", 1045, "28000", "authentication failed", false},
		{"database-denied", 1044, "42000", "database access denied", false},
		{"wrong-sqlstate", 1142, "28000", "command denied", false},
		{"wrong-wrapped-sqlstate", 1105, "42000", denied, false},
		{"different-privilege", 1227, "42000", "permission denied", false},
		{"generic-doris-error", 1105, "HY000", "errCode = 2, detailMessage = internal failure", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			driverError := &mysql.MySQLError{Number: test.number, Message: test.message}
			copy(driverError.SQLState[:], test.state)
			wrapped := metadataError(uq.MetadataPermission, "metadata operation failed", driverError)
			if got := isDorisViewCommentPermissionError(wrapped); got != test.want {
				t.Fatalf("optional view comment = %t, want %t", got, test.want)
			}
		})
	}
}

func TestDorisMySQLErrorReflectionRejectsUnexpectedNumberTypes(t *testing.T) {
	if value, ok := unsignedReflectValue(reflect.ValueOf(uint16(1142))); !ok || value != 1142 {
		t.Fatalf("expected uint16 MySQL error number, got value=%d ok=%v", value, ok)
	}
	if _, ok := unsignedReflectValue(reflect.ValueOf(int64(1142))); ok {
		t.Fatal("signed MySQL error number shape must fail closed")
	}
}

func findDorisPrivilege(t *testing.T, values []uq.DatabasePrivilegeMetadata, name string) uq.DatabasePrivilegeMetadata {
	t.Helper()
	for _, value := range values {
		if value.Name == name {
			return value
		}
	}
	t.Fatalf("missing Doris privilege %q in %#v", name, values)
	return uq.DatabasePrivilegeMetadata{}
}

func schemaNames(values []uq.SchemaMetadata) []string {
	result := make([]string, 0, len(values))
	for _, value := range values {
		result = append(result, value.Name)
	}
	return result
}

func countPrefix(values []string, prefix string) int {
	count := 0
	for _, value := range values {
		if strings.HasPrefix(value, prefix) {
			count++
		}
	}
	return count
}
