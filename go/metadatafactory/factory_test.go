package metadatafactory

import (
	"context"
	"errors"
	"testing"
	"time"

	uq "github.com/jiangxt2/unified-query/go/v2"
)

func TestNewResolverCreatesEverySupportedDirectEngineFromStructuredConfig(t *testing.T) {
	tests := []struct {
		engine   uq.MetadataEngine
		database string
	}{
		{engine: uq.EngineClickHouse, database: "default"},
		{engine: uq.EngineDoris, database: "information_schema"},
		{engine: uq.EngineMySQL, database: "information_schema"},
		{engine: uq.EnginePostgreSQL, database: "postgres"},
		{engine: uq.EngineHive, database: "default"},
	}
	for _, test := range tests {
		t.Run(string(test.engine), func(t *testing.T) {
			resolver, err := NewResolver(uq.MetadataResolverConfig{
				Mode: uq.DirectOnly,
				Direct: &uq.DirectMetadataConfig{
					Engine: test.engine, Host: "database", Username: "reader",
					Password: "secret", Database: test.database,
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			if test.engine == uq.EngineHive {
				catalogs, listErr := resolver.ListCatalogs(context.Background())
				if listErr != nil || len(catalogs.Data) != 1 ||
					catalogs.Data[0].Name != "hive" || catalogs.Data[0].Provider != "hive" {
					t.Fatalf("unexpected Hive direct catalog: %#v, %v", catalogs, listErr)
				}
			}
			if err := resolver.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestNewResolverCreatesLazyDorisFEListFromExistingHostField(t *testing.T) {
	resolver, err := NewResolver(uq.MetadataResolverConfig{
		Mode: uq.DirectOnly,
		Direct: &uq.DirectMetadataConfig{
			Engine: uq.EngineDorisInstance, Host: "primary.invalid,secondary.invalid:19030,[::1]",
		},
	})
	if err != nil {
		t.Fatalf("creating a resolver must not connect to its FEs: %v", err)
	}
	if err := resolver.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestNormalizeDirectConfigAppliesEngineDefaults(t *testing.T) {
	tests := []struct {
		engine   uq.MetadataEngine
		port     int
		database string
	}{
		{engine: uq.EngineClickHouse, port: 9000, database: "default"},
		{engine: uq.EngineDoris, port: 9030, database: "information_schema"},
		{engine: uq.EngineMySQL, port: 3306, database: "information_schema"},
		{engine: uq.EnginePostgreSQL, port: 5432, database: "postgres"},
		{engine: uq.EngineHive, port: 10000, database: "default"},
	}
	for _, test := range tests {
		t.Run(string(test.engine), func(t *testing.T) {
			normalized := normalizeDirectConfig(uq.DirectMetadataConfig{
				Engine: test.engine, Host: "database",
			})
			if normalized.Catalog != string(test.engine) || normalized.Port != test.port ||
				normalized.Database != test.database {
				t.Fatalf("unexpected defaults: %#v", normalized)
			}
		})
	}
}

func TestNormalizeDirectConfigPreservesSupportedCompatibilityAliases(t *testing.T) {
	tests := []struct {
		alias     uq.MetadataEngine
		canonical uq.MetadataEngine
		port      int
	}{
		{alias: uq.EngineDorisInstance, canonical: uq.EngineDoris, port: 9030},
		{alias: uq.EngineMySQLInstance, canonical: uq.EngineMySQL, port: 3306},
		{alias: uq.EnginePostgreSQLDatabase, canonical: uq.EnginePostgreSQL, port: 5432},
	}
	for _, test := range tests {
		t.Run(string(test.alias), func(t *testing.T) {
			normalized := normalizeDirectConfig(uq.DirectMetadataConfig{
				Engine: test.alias, Host: "database",
			})
			if normalized.Engine != test.canonical || normalized.Catalog != string(test.canonical) ||
				normalized.Port != test.port {
				t.Fatalf("unexpected alias defaults: %#v", normalized)
			}
		})
	}
}

func TestNormalizeDirectConfigPreservesExplicitConnectionValues(t *testing.T) {
	config := uq.DirectMetadataConfig{
		Catalog: "sales", Engine: "mysql", Host: "10.0.0.8", Port: 13306,
		Username: "reader", Password: "secret", Database: "application",
	}
	if normalized := normalizeDirectConfig(config); normalized != config {
		t.Fatalf("explicit direct config changed: %#v", normalized)
	}
}

func TestNewResolverAcceptsGravitinoUsernameConfiguration(t *testing.T) {
	resolver, err := NewResolver(uq.MetadataResolverConfig{
		Mode: uq.GravitinoOnly,
		Gravitino: &uq.GravitinoMetadataConfig{
			Connection: uq.GravitinoConfig{
				URI: "http://gravitino", Username: "api-user", Password: "api-secret",
			},
			Metalake: "lake",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := resolver.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestNewResolverFallbackModeRequiresBothConfigurations(t *testing.T) {
	tests := []uq.MetadataResolverConfig{
		{
			Mode:   uq.GravitinoThenDirect,
			Direct: &uq.DirectMetadataConfig{Engine: "mysql", Host: "database"},
		},
		{
			Mode: uq.GravitinoThenDirect,
			Gravitino: &uq.GravitinoMetadataConfig{
				Connection: uq.GravitinoConfig{URI: "http://gravitino"},
				Metalake:   "lake",
			},
		},
	}
	for _, config := range tests {
		_, err := NewResolver(config)
		var metadataErr *uq.MetadataError
		if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataInvalidConfig {
			t.Fatalf("expected fail-fast INVALID_CONFIG, got %v", err)
		}
	}
}

func TestNewResolverRejectsInvalidConfigBeforeOpeningResources(t *testing.T) {
	_, err := NewResolver(uq.MetadataResolverConfig{
		Mode: uq.DirectOnly,
		Direct: &uq.DirectMetadataConfig{
			Engine: "mysql", Host: "database", Port: 70000,
		},
	})
	var metadataErr *uq.MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataInvalidConfig {
		t.Fatalf("expected invalid direct port, got %v", err)
	}
}

func TestNewResolverRejectsMalformedStructuredEndpointsAndCatalogs(t *testing.T) {
	tests := []uq.MetadataResolverConfig{
		{
			Mode: uq.DirectOnly,
			Direct: &uq.DirectMetadataConfig{
				Catalog: "invalid catalog", Engine: "mysql", Host: "database",
			},
		},
		{
			Mode: uq.GravitinoOnly,
			Gravitino: &uq.GravitinoMetadataConfig{
				Connection: uq.GravitinoConfig{URI: "not-a-url"}, Metalake: "lake",
			},
		},
	}
	for _, config := range tests {
		_, err := NewResolver(config)
		var metadataErr *uq.MetadataError
		if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataInvalidConfig {
			t.Fatalf("expected malformed structured config to fail before resources, got %v", err)
		}
	}
}

func TestNewResolverValidatesHiveTransportFieldsBeforeCreatingResources(t *testing.T) {
	tests := []uq.DirectMetadataConfig{
		{Engine: uq.EngineHive, Host: "hive", TransportMode: "grpc"},
		{Engine: uq.EngineHive, Host: "hive", OperationTimeout: -time.Second},
	}
	for _, direct := range tests {
		_, err := NewResolver(uq.MetadataResolverConfig{Mode: uq.DirectOnly, Direct: &direct})
		var metadataErr *uq.MetadataError
		if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataInvalidConfig {
			t.Fatalf("invalid Hive transport config was accepted: %#v, %v", direct, err)
		}
	}
}

func TestNewResolverUsesExplicitLogicalCatalog(t *testing.T) {
	resolver, err := NewResolver(uq.MetadataResolverConfig{
		Mode: uq.DirectOnly,
		Direct: &uq.DirectMetadataConfig{
			Catalog: "sales", Engine: uq.EngineHive, Host: "database",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer resolver.Close()
	catalogs, err := resolver.ListCatalogs(context.Background())
	if err != nil || len(catalogs.Data) != 1 || catalogs.Data[0].Name != "sales" {
		t.Fatalf("unexpected logical catalog: %#v, %v", catalogs, err)
	}
}

func TestNewResolverNormalizesModeBeforeSelectingProviders(t *testing.T) {
	resolver, err := NewResolver(uq.MetadataResolverConfig{
		Mode: uq.FallbackStrategy(" direct_only "),
		Direct: &uq.DirectMetadataConfig{
			Engine: uq.EngineHive, Host: "database",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer resolver.Close()
	catalogs, err := resolver.ListCatalogs(context.Background())
	if err != nil || len(catalogs.Data) != 1 || catalogs.Data[0].Name != "hive" {
		t.Fatalf("unexpected normalized mode result: %#v, %v", catalogs, err)
	}
}
