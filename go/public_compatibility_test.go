package unifiedquery_test

import (
	"testing"

	uq "github.com/jiangxt2/unified-query/go/v2"
	"github.com/jiangxt2/unified-query/go/v2/metadatafactory"
)

func TestStructuredFactoryPublicAPI(t *testing.T) {
	_ = uq.DirectMetadataConfig{
		Catalog: "catalog", Engine: uq.EngineMySQL, Host: "database", Port: 3306,
		Username: "reader", Password: "secret", Database: "app",
	}
	_ = uq.GravitinoMetadataConfig{
		Connection: uq.GravitinoConfig{
			URI: "http://gravitino", Username: "api-user", Password: "api-secret",
		},
		Metalake: "lake",
	}
	var factory func(uq.MetadataResolverConfig) (*uq.MetadataResolver, error) = metadatafactory.NewResolver
	if factory == nil {
		t.Fatal("NewResolver function is unavailable")
	}
	if uq.EngineDorisInstance.Canonical() != uq.EngineDoris ||
		uq.EngineMySQLInstance.Canonical() != uq.EngineMySQL ||
		uq.EnginePostgreSQLDatabase.Canonical() != uq.EnginePostgreSQL ||
		uq.EngineHive.Canonical() != uq.EngineHive {
		t.Fatal("shared metadata engine constants are not canonical")
	}
}
