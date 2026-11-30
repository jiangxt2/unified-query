//go:build integration

package integration

import (
	"context"
	"database/sql"
	"errors"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	uq "github.com/jiangxt2/unified-query/go/v2"
	"github.com/jiangxt2/unified-query/go/v2/metadatafactory"
)

// This test uses an explicitly supplied isolated compatibility fixture.
func TestClickHouseDirectCompatibility(t *testing.T) {
	portText := os.Getenv("UQ_CLICKHOUSE_COMPAT_PORT")
	if portText == "" {
		t.Skip("UQ_CLICKHOUSE_COMPAT_PORT is required for the compatibility fixture")
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatal(err)
	}
	host := os.Getenv("UQ_CLICKHOUSE_COMPAT_HOST")
	if host == "" {
		host = "127.0.0.1"
	}
	user := os.Getenv("UQ_CLICKHOUSE_COMPAT_USER")
	if user == "" {
		user = "uq_metadata_compat_show"
	}
	resolver, err := metadatafactory.NewResolver(uq.MetadataResolverConfig{
		Mode: uq.DirectOnly,
		Direct: &uq.DirectMetadataConfig{Engine: uq.EngineClickHouse, Host: host, Port: port,
			Username: user, Password: os.Getenv("UQ_CLICKHOUSE_COMPAT_PASSWORD"), Database: "default", Catalog: "catalog"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer resolver.Close()
	ctx := context.Background()
	const schema = "uq_metadata_compat_probe"
	schemas, err := resolver.ListSchemas(ctx, "catalog")
	if err != nil || !containsClickHouseSchema(schemas.Data, schema) {
		t.Fatalf("schemas: %#v, error: %v", schemas, err)
	}
	tables, err := resolver.ListTables(ctx, "catalog", schema)
	if err != nil || !containsTable(tables.Data, "events") || !containsTable(tables.Data, "events_view") {
		t.Fatalf("tables: %#v, error: %v", tables, err)
	}
	table, err := resolver.LoadTable(ctx, "catalog", schema, "events")
	if err != nil {
		t.Fatal(err)
	}
	columns := table.Data.Columns
	if table.Data.Comment != "metadata fixture" || len(columns) != 4 || columns[0].Name != "ts" ||
		!columns[0].PrimaryKey || columns[1].PrimaryKey || columns[0].Comment != "timestamp" ||
		!columns[2].Nullable || columns[2].DefaultValue == nil || *columns[2].DefaultValue != "'new'" {
		defaultValue := "<nil>"
		if len(columns) > 2 && columns[2].DefaultValue != nil {
			defaultValue = *columns[2].DefaultValue
		}
		t.Fatalf("table metadata: %#v; status default: %q", table.Data, defaultValue)
	}
	privileges, err := resolver.ListDatabasePrivileges(ctx, "catalog")
	if err != nil {
		t.Fatal(err)
	}
	for _, privilege := range privileges.Data {
		if privilege.Name == schema {
			values := []*bool{privilege.CanSelect, privilege.CanInsert, privilege.CanUpdate,
				privilege.CanDelete, privilege.CanCreateTable, privilege.CanCreateDistributedTable}
			for _, value := range values {
				if os.Getenv("UQ_CLICKHOUSE_COMPAT_LEGACY") == "1" {
					if value != nil {
						t.Fatalf("legacy privileges must be unknown: %#v", privilege)
					}
				} else if value == nil || *value {
					t.Fatalf("SHOW-only privileges must be false: %#v", privilege)
				}
			}
			return
		}
	}
	t.Fatalf("missing privilege result for %s", schema)
}

func TestClickHouseGrantedPrivilegesCompatibility(t *testing.T) {
	portText := os.Getenv("UQ_CLICKHOUSE_COMPAT_PORT")
	if portText == "" {
		t.Skip("UQ_CLICKHOUSE_COMPAT_PORT is required for the compatibility fixture")
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatalf("compatibility fixture port is required: %v", err)
	}
	host := os.Getenv("UQ_CLICKHOUSE_COMPAT_HOST")
	if host == "" {
		host = "127.0.0.1"
	}
	adminUser := os.Getenv("UQ_CLICKHOUSE_COMPAT_ADMIN_USER")
	if adminUser == "" {
		adminUser = "default"
	}
	adminURL := url.URL{Scheme: "clickhouse", Host: net.JoinHostPort(host, portText),
		User: url.UserPassword(adminUser, os.Getenv("UQ_CLICKHOUSE_COMPAT_ADMIN_PASSWORD")), Path: "/default"}
	admin, err := sql.Open("clickhouse", adminURL.String())
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	supported := clickHouseCheckGrantSupported(context.Background(), t, admin)
	if supported == (os.Getenv("UQ_CLICKHOUSE_COMPAT_LEGACY") == "1") {
		t.Fatal("CHECK GRANT capability does not match the pinned fixture")
	}
	resolver, err := metadatafactory.NewResolver(uq.MetadataResolverConfig{
		Mode: uq.DirectOnly,
		Direct: &uq.DirectMetadataConfig{Engine: uq.EngineClickHouse, Host: host, Port: port,
			Username: "uq_metadata_compat_granted", Database: "default", Catalog: "catalog"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer resolver.Close()
	privileges, err := resolver.ListDatabasePrivileges(context.Background(), "catalog")
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range privileges.Data {
		if value.Name != "uq_metadata_compat_probe" {
			continue
		}
		if os.Getenv("UQ_CLICKHOUSE_COMPAT_LEGACY") == "1" {
			if value.CanSelect != nil || value.CanInsert != nil || value.CanCreateTable != nil {
				t.Fatalf("legacy privileges must be unknown: %#v", value)
			}
		} else if !pointerEquals(value.CanSelect, boolPointer(true)) ||
			!pointerEquals(value.CanInsert, boolPointer(false)) || !pointerEquals(value.CanCreateTable, boolPointer(true)) {
			t.Fatalf("granted privileges were not preserved: %#v", value)
		}
		return
	}
	t.Fatal("missing granted user's database privilege")
}

func TestClickHouseAuthenticationErrorDetails(t *testing.T) {
	portText := os.Getenv("UQ_CLICKHOUSE_COMPAT_PORT")
	if portText == "" {
		t.Skip("UQ_CLICKHOUSE_COMPAT_PORT is required for the compatibility fixture")
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatal(err)
	}
	host := os.Getenv("UQ_CLICKHOUSE_COMPAT_HOST")
	if host == "" {
		host = "127.0.0.1"
	}
	resolver, err := metadatafactory.NewResolver(uq.MetadataResolverConfig{
		Mode: uq.DirectOnly,
		Direct: &uq.DirectMetadataConfig{Engine: uq.EngineClickHouse, Host: host, Port: port,
			Username: "uq_nonexistent_metadata_user", Database: "default", Catalog: "catalog"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer resolver.Close()
	_, err = resolver.ListSchemas(context.Background(), "catalog")
	var metadataErr *uq.MetadataError
	if !errors.As(err, &metadataErr) || !strings.Contains(err.Error(), "516") ||
		!strings.Contains(strings.ToLower(err.Error()), "authentication") || metadataErr.Cause == nil {
		t.Fatalf("original ClickHouse authentication error not preserved: %v", err)
	}
}

func TestClickHouseMissingDatabaseRemainsAnError(t *testing.T) {
	portText := os.Getenv("UQ_CLICKHOUSE_COMPAT_PORT")
	if portText == "" {
		t.Skip("UQ_CLICKHOUSE_COMPAT_PORT is required for the compatibility fixture")
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatal(err)
	}
	host := os.Getenv("UQ_CLICKHOUSE_COMPAT_HOST")
	if host == "" {
		host = "127.0.0.1"
	}
	resolver, err := metadatafactory.NewResolver(uq.MetadataResolverConfig{
		Mode: uq.DirectOnly,
		Direct: &uq.DirectMetadataConfig{Engine: uq.EngineClickHouse, Host: host, Port: port,
			Username: "uq_metadata_compat_show", Database: "default", Catalog: "catalog"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer resolver.Close()
	missing := "uq_missing_" + strconv.FormatInt(time.Now().UnixNano(), 10)
	result, err := resolver.ListTables(context.Background(), "catalog", missing)
	if err == nil {
		t.Fatalf("missing database must remain an error; result=%#v, error=%v", result, err)
	}
	message := strings.ToLower(err.Error())
	if !strings.Contains(message, "does not exist") && !strings.Contains(message, "doesn't exist") &&
		!strings.Contains(message, "unknown database") {
		t.Fatalf("missing database error did not preserve server detail: %v", err)
	}
}

func TestClickHouseKeywordIdentifiers(t *testing.T) {
	portText := os.Getenv("UQ_CLICKHOUSE_COMPAT_PORT")
	if portText == "" {
		t.Skip("UQ_CLICKHOUSE_COMPAT_PORT is required for the compatibility fixture")
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatal(err)
	}
	host := os.Getenv("UQ_CLICKHOUSE_COMPAT_HOST")
	if host == "" {
		host = "127.0.0.1"
	}
	user := os.Getenv("UQ_CLICKHOUSE_COMPAT_USER")
	if user == "" {
		user = "uq_metadata_compat_show"
	}
	resolver, err := metadatafactory.NewResolver(uq.MetadataResolverConfig{
		Mode: uq.DirectOnly,
		Direct: &uq.DirectMetadataConfig{Engine: uq.EngineClickHouse, Host: host, Port: port,
			Username: user, Password: os.Getenv("UQ_CLICKHOUSE_COMPAT_PASSWORD"), Database: "default", Catalog: "catalog"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer resolver.Close()
	ctx := context.Background()
	const schema = "uq_timeout_authentication"
	for _, name := range []string{"timeout_events", "authentication_events"} {
		table, err := resolver.LoadTable(ctx, "catalog", schema, name)
		if err != nil || table.Data == nil || len(table.Data.Columns) != 1 || table.Data.Columns[0].Name != "id" {
			t.Fatalf("keyword table %q: %#v, %v", name, table.Data, err)
		}
	}
	privileges, err := resolver.ListDatabasePrivileges(ctx, "catalog")
	if err != nil {
		t.Fatal(err)
	}
	for _, privilege := range privileges.Data {
		if privilege.Name == schema {
			if os.Getenv("UQ_CLICKHOUSE_COMPAT_LEGACY") == "1" && privilege.CanSelect != nil {
				t.Fatalf("legacy database privilege must be unknown: %#v", privilege)
			}
			if os.Getenv("UQ_CLICKHOUSE_COMPAT_LEGACY") != "1" && (privilege.CanSelect == nil || *privilege.CanSelect) {
				t.Fatalf("SHOW-only account must not have SELECT: %#v", privilege)
			}
			return
		}
	}
	t.Fatalf("missing keyword database privilege for %s", schema)
}
