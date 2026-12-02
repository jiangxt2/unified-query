//go:build integration

package unifiedquery_test

import (
	"context"
	"os"
	"reflect"
	"strconv"
	"testing"
	"time"

	uq "github.com/jiangxt2/unified-query/go/v2"
	"github.com/jiangxt2/unified-query/go/v2/metadatafactory"
)

func TestIT_DorisNativeCatalogs(t *testing.T) {
	endpoint := os.Getenv("UQ_DORIS_CATALOG_IT_PORT")
	password := os.Getenv("UQ_DORIS_CATALOG_IT_PASSWORD")
	if endpoint == "" && password == "" {
		t.Skip("Doris native catalogs use the shared doris_catalog_runner fixture")
	}
	port, err := strconv.Atoi(endpoint)
	if err != nil || port < 1 || password == "" {
		t.Fatal("Doris catalog integration fixture has not been configured")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	newResolver := func(user, secret string) *uq.MetadataResolver {
		t.Helper()
		resolver, err := metadatafactory.NewResolver(uq.MetadataResolverConfig{
			Mode: uq.DirectOnly,
			Direct: &uq.DirectMetadataConfig{
				Engine: uq.EngineDoris, Host: "127.0.0.1", Port: port,
				Username: user, Password: secret, Catalog: "logical_doris",
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := resolver.Close(); err != nil {
				t.Error(err)
			}
		})
		return resolver
	}
	admin := newResolver("root", "")
	reader := newResolver("uq_catalog_reader", password)
	const table = "customer_profile"

	list, err := admin.ListDorisCatalogs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	catalogs := make(map[string]string, len(list.Data))
	for _, catalog := range list.Data {
		catalogs[catalog.Name] = catalog.CatalogType
	}
	if catalogs["internal"] != "internal" {
		t.Fatalf("internal catalog missing: %v", catalogs)
	}
	internal, err := admin.FindDorisTables(ctx, "internal", table, uq.DorisTableLookupOptions{Database: "test"})
	if err != nil || len(internal.Data.Matches) != 1 || internal.Data.Matches[0].QualifiedName != "`internal`.`test`.`customer_profile`" {
		t.Fatalf("expected native internal table: %#v, error=%v", internal, err)
	}
	logical, err := admin.ListCatalogs(ctx)
	if err != nil || len(logical.Data) != 1 || logical.Data[0].Name != "logical_doris" {
		t.Fatalf("logical catalog changed: %#v, error=%v", logical, err)
	}
	legacyTables, err := admin.ListTables(ctx, "logical_doris", "test")
	if err != nil || len(legacyTables.Data) != 1 || legacyTables.Data[0].Name != table {
		t.Fatalf("legacy internal table listing changed: %#v, error=%v", legacyTables, err)
	}

	for _, fixture := range []struct{ catalog, kind, prefix string }{
		{"hive_lake", "hms", "hive"}, {"iceberg_lake", "iceberg", "ice"},
	} {
		t.Run(fixture.catalog, func(t *testing.T) {
			if catalogs[fixture.catalog] != fixture.kind {
				t.Fatalf("expected external catalog %s (%s), got %v", fixture.catalog, fixture.kind, catalogs)
			}
			ads, dwd := fixture.prefix+"_ads", fixture.prefix+"_dwd"
			databases, err := admin.ListDorisDatabases(ctx, fixture.catalog)
			if err != nil {
				t.Fatal(err)
			}
			visible := make(map[string]bool, len(databases.Data))
			for _, database := range databases.Data {
				visible[database.Name] = true
			}
			if !visible[ads] || !visible[dwd] {
				t.Fatalf("missing visible external databases: %v", visible)
			}
			tables, err := admin.ListDorisTables(ctx, fixture.catalog, ads)
			if err != nil || len(tables.Data) != 2 || tables.Data[0].Name != table || tables.Data[1].Name != "customerxprofile" {
				t.Fatalf("unexpected external table list: %#v, error=%v", tables, err)
			}
			want := make([]uq.DorisTableReference, 0, 2)
			for _, database := range []string{ads, dwd} {
				want = append(want, uq.DorisTableReference{
					Catalog: fixture.catalog, Database: database, Name: table,
					QualifiedName: "`" + fixture.catalog + "`.`" + database + "`.`" + table + "`",
				})
			}
			for _, lookup := range []struct {
				resolver  *uq.MetadataResolver
				name      string
				options   uq.DorisTableLookupOptions
				matches   []uq.DorisTableReference
				truncated bool
			}{
				{admin, table, uq.DorisTableLookupOptions{}, want, false},
				{admin, table, uq.DorisTableLookupOptions{Database: ads}, want[:1], false},
				{admin, table, uq.DorisTableLookupOptions{MaxResults: 1}, want[:1], true},
				{reader, table, uq.DorisTableLookupOptions{}, want[1:], false},
				{reader, "missing", uq.DorisTableLookupOptions{}, []uq.DorisTableReference{}, false},
			} {
				found, err := lookup.resolver.FindDorisTables(ctx, fixture.catalog, lookup.name, lookup.options)
				if err != nil || found.Data.Truncated != lookup.truncated || !reflect.DeepEqual(found.Data.Matches, lookup.matches) {
					t.Fatalf("lookup %q, options=%#v: got %#v, error=%v", lookup.name, lookup.options, found, err)
				}
			}
		})
	}
	if _, err := admin.FindDorisTables(ctx, "unknown_native_catalog", table); err == nil {
		t.Fatal("expected Doris to report the unknown catalog")
	}
}
