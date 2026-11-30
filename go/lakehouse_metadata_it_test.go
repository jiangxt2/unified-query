//go:build integration

package unifiedquery

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
)

// TestIT_LakehouseMetadata verifies the real Gravitino relational contract for
// the two explicitly supported Lakehouse providers. The catalogs are supplied
// by the caller because their storage/backend setup is deployment-specific.
func TestIT_LakehouseMetadata(t *testing.T) {
	testCases := []struct {
		name          string
		catalogEnv    string
		schemaEnv     string
		tableEnv      string
		provider      string
		requireFormat string
	}{
		{
			name: "generic-lance", catalogEnv: "GRAVITINO_LAKEHOUSE_GENERIC_CATALOG",
			schemaEnv: "GRAVITINO_LAKEHOUSE_GENERIC_SCHEMA", tableEnv: "GRAVITINO_LAKEHOUSE_GENERIC_TABLE",
			provider: "lakehouse-generic", requireFormat: "lance",
		},
		{
			name: "iceberg", catalogEnv: "GRAVITINO_LAKEHOUSE_ICEBERG_CATALOG",
			schemaEnv: "GRAVITINO_LAKEHOUSE_ICEBERG_SCHEMA", tableEnv: "GRAVITINO_LAKEHOUSE_ICEBERG_TABLE",
			provider: "lakehouse-iceberg",
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			catalog := strings.TrimSpace(os.Getenv(testCase.catalogEnv))
			schema := strings.TrimSpace(os.Getenv(testCase.schemaEnv))
			table := strings.TrimSpace(os.Getenv(testCase.tableEnv))
			if catalog == "" || schema == "" || table == "" {
				t.Skipf("set %s, %s and %s to run the real %s Gravitino IT",
					testCase.catalogEnv, testCase.schemaEnv, testCase.tableEnv, testCase.provider)
			}
			assertRealLakehouseCatalog(t, catalog, schema, table, testCase.provider, testCase.requireFormat)
		})
	}
}

func assertRealLakehouseCatalog(t *testing.T, catalog, schema, table, expectedProvider, requiredFormat string) {
	t.Helper()
	ctx := context.Background()
	catalogInfo, err := itClient.LoadCatalog(ctx, itMetalake, catalog)
	if err != nil {
		t.Fatalf("LoadCatalog(%s): %v", catalog, err)
	}
	if !strings.EqualFold(strings.TrimSpace(catalogInfo.CatalogType), "RELATIONAL") {
		t.Fatalf("catalog %q has type %q, want RELATIONAL", catalog, catalogInfo.CatalogType)
	}
	if !strings.EqualFold(strings.TrimSpace(catalogInfo.Provider), expectedProvider) {
		t.Fatalf("catalog %q has provider %q, want %q", catalog, catalogInfo.Provider, expectedProvider)
	}

	provider := &GravitinoMetadataProvider{Client: itClient, Metalake: itMetalake}
	allSchemas, err := provider.ListSchemas(ctx, catalog, true)
	if err != nil || len(allSchemas) == 0 {
		t.Fatalf("ListSchemas(%s,true): schemas=%#v error=%v", catalog, allSchemas, err)
	}
	withoutSystem, err := provider.ListSchemas(ctx, catalog, false)
	if err != nil {
		t.Fatalf("ListSchemas(%s,false): %v", catalog, err)
	}
	if !sameSchemaNames(allSchemas, withoutSystem) {
		t.Fatalf("lakehouse schema filtering changed server-visible namespaces: all=%#v filtered=%#v",
			allSchemas, withoutSystem)
	}

	privileges, err := provider.ListDatabasePrivileges(ctx, catalog)
	if err != nil {
		t.Fatalf("ListDatabasePrivileges(%s): %v", catalog, err)
	}
	if len(privileges) != len(withoutSystem) {
		t.Fatalf("privilege records=%d, visible schemas=%d", len(privileges), len(withoutSystem))
	}
	for _, privilege := range privileges {
		if privilege.CanSelect != nil || privilege.CanInsert != nil || privilege.CanUpdate != nil ||
			privilege.CanDelete != nil || privilege.CanCreateTable != nil ||
			privilege.CanCreateDistributedTable != nil {
			t.Fatalf("lakehouse privilege must remain unknown: %#v", privilege)
		}
	}

	tables, err := provider.ListTables(ctx, catalog, schema)
	if err != nil {
		t.Fatalf("ListTables(%s.%s): %v", catalog, schema, err)
	}
	if !hasLakehouseTableNamed(tables, table) {
		t.Fatalf("ListTables(%s.%s) did not return target table %q: %#v", catalog, schema, table, tables)
	}
	loaded, err := provider.LoadTable(ctx, catalog, schema, table)
	if err != nil {
		t.Fatalf("LoadTable(%s.%s.%s): %v", catalog, schema, table, err)
	}
	if requiredFormat != "" && !strings.EqualFold(loaded.Properties["format"], requiredFormat) {
		t.Fatalf("loaded table format=%q properties=%#v, want %q", loaded.StorageFormat, loaded.Properties, requiredFormat)
	}
	if _, err := provider.GetCatalogProperties(ctx, catalog); err != nil {
		t.Fatalf("GetCatalogProperties(%s): %v", catalog, err)
	}

	partitions, partitionErr := provider.ListPartitions(ctx, catalog, loaded.Schema, loaded.Name, 10)
	if partitionErr != nil {
		var metadataErr *MetadataError
		if !errors.As(partitionErr, &metadataErr) || metadataErr.Class != MetadataUnavailable {
			t.Fatalf("ListPartitions(%s.%s.%s): unexpected error: %v", catalog, loaded.Schema, loaded.Name, partitionErr)
		}
		if requiredFormat == "lance" {
			t.Logf("Lance partition endpoint is unavailable as expected: %v", partitionErr)
		}
	} else if requiredFormat == "lance" && len(partitions) != 0 {
		t.Fatalf("Lance table returned partition instances despite unsupported partitioning: %#v", partitions)
	}

	// Lakehouse Catalogs have no equivalent direct provider; use GRAVITINO_ONLY.
	gravitinoOnly := MetadataResolverConfig{
		Mode: GravitinoOnly,
		Gravitino: &GravitinoMetadataConfig{
			Connection: GravitinoConfig{
				URI: itURI, HTTPTimeout: itClient.httpClient.Timeout,
				Username: os.Getenv("GRAVITINO_USERNAME"), Password: os.Getenv("GRAVITINO_PASSWORD"),
			},
			Metalake: itMetalake,
		},
	}
	onlyResolver, err := NewMetadataResolver(gravitinoOnly, provider, nil)
	if err != nil {
		t.Fatalf("NewMetadataResolver(GRAVITINO_ONLY): %v", err)
	}
	defer onlyResolver.Close()
	result, err := onlyResolver.ListSchemas(ctx, catalog, false)
	if err != nil || result.Source != MetadataSourceGravitino || result.Fallback {
		t.Fatalf("GRAVITINO_ONLY lakehouse route: result=%#v error=%v", result, err)
	}

}

func sameSchemaNames(left, right []SchemaMetadata) bool {
	if len(left) != len(right) {
		return false
	}
	seen := make(map[string]struct{}, len(left))
	for _, schema := range left {
		seen[schema.Name] = struct{}{}
	}
	for _, schema := range right {
		if _, ok := seen[schema.Name]; !ok {
			return false
		}
	}
	return true
}

func hasLakehouseTableNamed(tables []TableMetadata, name string) bool {
	for _, table := range tables {
		if table.Name == name {
			return true
		}
	}
	return false
}
