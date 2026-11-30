package unifiedquery_test

import (
	"context"
	"encoding/json"
	"testing"

	uq "github.com/jiangxt2/unified-query/go/v2"
)

type existingMetadataProvider struct{}

func (existingMetadataProvider) Source() uq.MetadataSource { return uq.MetadataSourceJDBC }
func (existingMetadataProvider) Engine() string            { return "existing" }
func (existingMetadataProvider) ListCatalogs(context.Context) ([]uq.CatalogMetadata, error) {
	return nil, nil
}
func (existingMetadataProvider) ListSchemas(context.Context, string, ...bool) ([]uq.SchemaMetadata, error) {
	return nil, nil
}
func (existingMetadataProvider) ListTables(context.Context, string, string) ([]uq.TableMetadata, error) {
	return nil, nil
}
func (existingMetadataProvider) LoadTable(context.Context, string, string, string) (*uq.TableMetadata, error) {
	return nil, nil
}
func (existingMetadataProvider) ListColumns(context.Context, string, string, string) ([]uq.ColumnMetadata, error) {
	return nil, nil
}
func (existingMetadataProvider) ListPartitions(
	context.Context,
	string,
	string,
	string,
	int,
) ([]uq.PartitionMetadata, error) {
	return nil, nil
}
func (existingMetadataProvider) GetCatalogProperties(context.Context, string) (map[string]string, error) {
	return nil, nil
}
func (existingMetadataProvider) ListDatabasePrivileges(
	context.Context,
	string,
) ([]uq.DatabasePrivilegeMetadata, error) {
	return nil, nil
}
func (existingMetadataProvider) Close() error { return nil }

var _ uq.MetadataProvider = existingMetadataProvider{}

func TestExistingSchemaMetadataLiteralAndJSONRemainCompatible(t *testing.T) {
	value := uq.SchemaMetadata{"catalog", "schema", "", nil, nil}
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if string(encoded) != `{"catalog":"catalog","name":"schema"}` {
		t.Fatalf("existing SchemaMetadata JSON changed: %s", encoded)
	}
}

func TestExistingGravitinoTableLiteralRemainsCompatible(t *testing.T) {
	column := uq.ColumnInfo{"name", uq.ColumnType{String: "string"}, "comment"}
	table := uq.TableDetail{"table", "table comment", []uq.ColumnInfo{column}}
	if table.Columns[0].Name != "name" || table.Columns[0].Type.String != "string" ||
		table.Columns[0].Comment != "comment" {
		t.Fatalf("existing Gravitino table literal changed: %#v", table)
	}
}

func TestDatabasePrivilegeUnknownValuesSerializeAsNull(t *testing.T) {
	encoded, err := json.Marshal(uq.DatabasePrivilegeMetadata{Catalog: "catalog", Name: "schema"})
	if err != nil {
		t.Fatal(err)
	}
	want := `{"catalog":"catalog","name":"schema","canSelect":null,"canInsert":null,"canUpdate":null,"canDelete":null,"canCreateTable":null,"canCreateDistributedTable":null}`
	if string(encoded) != want {
		t.Fatalf("unexpected privilege JSON: %s", encoded)
	}
}
