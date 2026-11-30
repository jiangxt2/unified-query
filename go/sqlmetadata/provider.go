// Package sqlmetadata provides read-only metadata providers backed by database/sql.
// All SQL is defined by this package; callers cannot submit arbitrary statements.
package sqlmetadata

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode"

	chproto "github.com/ClickHouse/clickhouse-go/v2/lib/proto"
	uq "github.com/jiangxt2/unified-query/go/v2"
)

const (
	// SQL provider aliases preserve the existing package-level API. The
	// complete direct-engine vocabulary lives in the root unifiedquery package;
	// Hive is intentionally implemented by hiveserver2metadata instead.
	EngineClickHouse         = string(uq.EngineClickHouse)
	EngineDoris              = string(uq.EngineDoris)
	EngineMySQL              = string(uq.EngineMySQL)
	EnginePostgreSQL         = string(uq.EnginePostgreSQL)
	EngineMySQLInstance      = string(uq.EngineMySQLInstance)
	EnginePostgreSQLDatabase = string(uq.EnginePostgreSQLDatabase)
	EngineDorisInstance      = string(uq.EngineDorisInstance)
)

// Config binds a logical catalog to a database/sql pool and an engine dialect.
type Config struct {
	Engine          string
	LogicalCatalog  string
	DefaultSchema   string
	InitialDatabase string
	CloseDB         bool
}

// Provider reuses a caller-owned database/sql pool by default.
type Provider struct {
	db                 *sql.DB
	config             Config
	dorisInstance      bool
	mysqlInstance      bool
	postgresqlDatabase bool
}

func New(db *sql.DB, config Config) (*Provider, error) {
	if db == nil {
		return nil, metadataError(uq.MetadataInvalidConfig, "database pool must not be nil", nil)
	}
	rawEngine := strings.ToLower(strings.TrimSpace(config.Engine))
	dorisInstance := rawEngine == EngineDoris || rawEngine == EngineDorisInstance
	mysqlInstance := rawEngine == EngineMySQL || rawEngine == EngineMySQLInstance
	postgresqlDatabase := rawEngine == EnginePostgreSQL || rawEngine == EnginePostgreSQLDatabase
	config.Engine = string(uq.MetadataEngine(rawEngine).Canonical())
	switch config.Engine {
	case EngineClickHouse, EngineDoris, EngineMySQL, EnginePostgreSQL:
	default:
		return nil, metadataError(uq.MetadataInvalidConfig, fmt.Sprintf("unsupported SQL metadata engine %q", config.Engine), nil)
	}
	if err := validateName(config.LogicalCatalog, "logical catalog"); err != nil {
		return nil, err
	}
	if config.DefaultSchema != "" && !mysqlInstance && !postgresqlDatabase {
		var err error
		if config.Engine == EngineDoris {
			_, err = validateDorisSegment(config.DefaultSchema, "default schema")
		} else {
			err = validateName(config.DefaultSchema, "default schema")
		}
		if err != nil {
			return nil, err
		}
	}
	return &Provider{
		db: db, config: config, dorisInstance: dorisInstance,
		mysqlInstance: mysqlInstance, postgresqlDatabase: postgresqlDatabase,
	}, nil
}

func (p *Provider) Source() uq.MetadataSource { return uq.MetadataSourceJDBC }
func (p *Provider) Engine() string            { return p.config.Engine }

func (p *Provider) ListCatalogs(ctx context.Context) ([]uq.CatalogMetadata, error) {
	properties, err := p.GetCatalogProperties(ctx, p.config.LogicalCatalog)
	if err != nil {
		return nil, err
	}
	return []uq.CatalogMetadata{{
		Name: p.config.LogicalCatalog, Type: "RELATIONAL", Provider: p.config.Engine,
		Properties: properties,
	}}, nil
}

func (p *Provider) ListSchemas(
	ctx context.Context,
	catalog string,
	includeSystemSchemas ...bool,
) (resultValues []uq.SchemaMetadata, resultErr error) {
	defer func() { resultErr = p.exposeClickHouseError(resultErr) }()
	includeSystem, err := uq.ResolveIncludeSystemSchemas(includeSystemSchemas...)
	if err != nil {
		return nil, err
	}
	if err := p.requireCatalog(catalog); err != nil {
		return nil, err
	}
	if p.config.Engine == EngineDoris && p.dorisInstance {
		return p.listDorisSchemas(ctx, catalog, includeSystem)
	}
	if p.mysqlInstance {
		return p.listMySQLInstanceSchemas(ctx, catalog, includeSystem)
	}
	if p.postgresqlDatabase {
		return p.listPostgreSQLDatabaseSchemas(ctx, catalog, includeSystem)
	}
	if p.config.DefaultSchema != "" && p.config.Engine != EngineClickHouse {
		return []uq.SchemaMetadata{{Catalog: catalog, Name: p.config.DefaultSchema}}, nil
	}
	if p.config.Engine == EngineMySQL || p.config.Engine == EngineDoris {
		schema, err := p.currentMySQLSchema(ctx)
		if err != nil {
			return nil, err
		}
		return []uq.SchemaMetadata{{Catalog: catalog, Name: schema}}, nil
	}
	var query string
	switch p.config.Engine {
	case EngineClickHouse:
		query = "SHOW DATABASES"
	case EnginePostgreSQL:
		query = "SELECT schema_name FROM information_schema.schemata ORDER BY schema_name"
	}
	rows, err := p.query(ctx, query)
	if err != nil {
		return nil, err
	}
	result := make([]uq.SchemaMetadata, 0, len(rows))
	for _, row := range rows {
		name := stringValue(row["schema_name"])
		if p.config.Engine == EngineClickHouse {
			name = stringValue(firstValue(row))
			if _, err := metadataName(name, "ClickHouse schema name"); err != nil {
				return nil, err
			}
			if !includeSystem && isInternalDatabase(name) {
				continue
			}
		} else if !includeSystem && isPostgreSQLSystemSchema(name) {
			continue
		}
		result = append(result, uq.SchemaMetadata{Catalog: catalog, Name: name})
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}

func (p *Provider) listMySQLInstanceSchemas(
	ctx context.Context,
	catalog string,
	includeSystem bool,
) ([]uq.SchemaMetadata, error) {
	rows, columns, err := p.metadataQuery(ctx, p.db, "SHOW DATABASES", "MySQL SHOW DATABASES", nil)
	if err != nil {
		return nil, err
	}
	if len(columns) == 0 {
		return nil, metadataError(uq.MetadataMapping, "MySQL SHOW DATABASES returned no columns", nil)
	}
	databaseColumn := columns[0]
	result := make([]uq.SchemaMetadata, 0, len(rows))
	for _, row := range rows {
		name, err := requiredMetadataString(row, databaseColumn, "MySQL schema name")
		if err != nil {
			return nil, err
		}
		name, err = metadataName(name, "MySQL schema name")
		if err != nil {
			return nil, err
		}
		if !includeSystem && isMySQLSystemSchema(name) {
			continue
		}
		result = append(result, uq.SchemaMetadata{Catalog: catalog, Name: name})
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}

func (p *Provider) listPostgreSQLDatabaseSchemas(
	ctx context.Context,
	catalog string,
	includeSystem bool,
) ([]uq.SchemaMetadata, error) {
	rows, _, err := p.metadataQuery(ctx, p.db,
		"SELECT schema_name AS schema_name FROM information_schema.schemata ORDER BY schema_name",
		"PostgreSQL schemata", []string{"schema_name"})
	if err != nil {
		return nil, err
	}
	result := make([]uq.SchemaMetadata, 0, len(rows))
	for _, row := range rows {
		name, err := requiredMetadataString(row, "schema_name", "PostgreSQL schema name")
		if err != nil {
			return nil, err
		}
		name, err = metadataName(name, "PostgreSQL schema name")
		if err != nil {
			return nil, err
		}
		if !includeSystem && isPostgreSQLSystemSchema(name) {
			continue
		}
		result = append(result, uq.SchemaMetadata{Catalog: catalog, Name: name})
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}

func (p *Provider) ListTables(ctx context.Context, catalog, schema string) (resultValues []uq.TableMetadata, resultErr error) {
	defer func() { resultErr = p.exposeClickHouseError(resultErr) }()
	if err := p.requireCatalog(catalog); err != nil {
		return nil, err
	}
	if p.config.Engine == EngineDoris {
		return p.listDorisTables(ctx, catalog, schema)
	}
	if p.mysqlInstance || p.postgresqlDatabase {
		return p.listExpandedTables(ctx, catalog, schema)
	}
	if p.config.Engine == EngineClickHouse {
		if _, err := metadataName(schema, "ClickHouse schema name"); err != nil {
			return nil, err
		}
	} else if err := validateName(schema, "schema"); err != nil {
		return nil, err
	}
	if err := p.requireSchemaScope(ctx, schema); err != nil {
		return nil, err
	}
	if p.config.Engine == EngineClickHouse {
		return p.listClickHouseTables(ctx, catalog, schema)
	}
	if p.config.Engine == EngineMySQL {
		return p.listMySQLExpandedTables(ctx, catalog, schema, p.db)
	}
	var query string
	var args []any
	switch p.config.Engine {
	case EnginePostgreSQL:
		query = "SELECT t.table_name, t.table_type, COALESCE(pg_catalog.obj_description(c.oid), '') AS table_comment FROM information_schema.tables t LEFT JOIN pg_catalog.pg_namespace n ON n.nspname = t.table_schema LEFT JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = t.table_name WHERE t.table_schema = $1 ORDER BY t.table_name"
		args = []any{schema}
	}
	rows, err := p.query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	result := make([]uq.TableMetadata, 0, len(rows))
	for _, row := range rows {
		result = append(result, uq.TableMetadata{
			Catalog: catalog, Schema: schema, Name: stringValue(row["table_name"]),
			Type: stringValue(row["table_type"]), Comment: stringValue(row["table_comment"]),
		})
	}
	return result, nil
}

func (p *Provider) listExpandedTables(ctx context.Context, catalog, schema string) ([]uq.TableMetadata, error) {
	safeSchema, err := metadataName(schema, "schema")
	if err != nil {
		return nil, err
	}
	if p.mysqlInstance {
		return p.listMySQLExpandedTables(ctx, catalog, safeSchema, p.db)
	}
	var query string
	query = "SELECT t.table_name, t.table_type, COALESCE(pg_catalog.obj_description(c.oid), '') AS table_comment, '' AS table_engine, '' AS table_collation FROM information_schema.tables t LEFT JOIN pg_catalog.pg_namespace n ON n.nspname = t.table_schema LEFT JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = t.table_name WHERE t.table_schema = $1 ORDER BY t.table_name"
	rows, _, err := p.metadataQuery(ctx, p.db, query, "metadata tables",
		[]string{"table_name", "table_type", "table_comment", "table_engine", "table_collation"}, safeSchema)
	if err != nil {
		return nil, err
	}
	result := make([]uq.TableMetadata, 0, len(rows))
	for _, row := range rows {
		name, err := requiredMetadataString(row, "table_name", "table name")
		if err != nil {
			return nil, err
		}
		name, err = metadataName(name, "table name")
		if err != nil {
			return nil, err
		}
		rawType, err := requiredMetadataString(row, "table_type", "table type")
		if err != nil {
			return nil, err
		}
		tableType, include, err := normalizeMetadataTableType(rawType)
		if err != nil {
			return nil, err
		}
		if !include {
			continue
		}
		properties := map[string]string{"nativeTableType": rawType}
		if value := stringValue(row["table_engine"]); value != "" {
			properties["engine"] = value
		}
		if value := stringValue(row["table_collation"]); value != "" {
			properties["collation"] = value
		}
		result = append(result, uq.TableMetadata{
			Catalog: catalog, Schema: safeSchema, Name: name, Type: tableType,
			Comment: stringValue(row["table_comment"]), Properties: properties,
		})
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}

func (p *Provider) listMySQLExpandedTables(
	ctx context.Context,
	catalog string,
	schema string,
	queryer metadataQueryer,
) ([]uq.TableMetadata, error) {
	quotedSchema, err := mysqlIdentifier(schema, "MySQL schema name")
	if err != nil {
		return nil, err
	}
	tableRows, tableColumns, err := p.metadataQuery(
		ctx, queryer, "SHOW FULL TABLES FROM "+quotedSchema,
		"MySQL SHOW FULL TABLES", []string{"table_type"})
	if err != nil {
		return nil, err
	}
	nameColumn := ""
	for _, column := range tableColumns {
		if column != "table_type" {
			nameColumn = column
			break
		}
	}
	if nameColumn == "" {
		return nil, metadataError(uq.MetadataMapping,
			"MySQL SHOW FULL TABLES returned no table-name column", nil)
	}

	statusRows, _, err := p.metadataQuery(
		ctx, queryer, "SHOW TABLE STATUS FROM "+quotedSchema,
		"MySQL SHOW TABLE STATUS", []string{"name", "engine", "collation", "comment"})
	if err != nil {
		return nil, err
	}
	statusByName := make(map[string]map[string]any, len(statusRows))
	for _, row := range statusRows {
		name, err := requiredMetadataString(row, "name", "MySQL table status name")
		if err != nil {
			return nil, err
		}
		name, err = metadataName(name, "table name")
		if err != nil {
			return nil, err
		}
		if _, exists := statusByName[name]; exists {
			return nil, metadataError(uq.MetadataMapping,
				fmt.Sprintf("MySQL SHOW TABLE STATUS returned duplicate table %q", name), nil)
		}
		statusByName[name] = row
	}

	result := make([]uq.TableMetadata, 0, len(tableRows))
	for _, row := range tableRows {
		name, err := requiredMetadataString(row, nameColumn, "MySQL table name")
		if err != nil {
			return nil, err
		}
		name, err = metadataName(name, "table name")
		if err != nil {
			return nil, err
		}
		rawType, err := requiredMetadataString(row, "table_type", "MySQL table type")
		if err != nil {
			return nil, err
		}
		tableType, include, err := normalizeMetadataTableType(rawType)
		if err != nil {
			return nil, err
		}
		if !include {
			continue
		}
		status := statusByName[name]
		properties := map[string]string{"nativeTableType": rawType}
		if value := stringValue(status["engine"]); value != "" {
			properties["engine"] = value
		}
		if value := stringValue(status["collation"]); value != "" {
			properties["collation"] = value
		}
		result = append(result, uq.TableMetadata{
			Catalog: catalog, Schema: schema, Name: name, Type: tableType,
			Comment: stringValue(status["comment"]), Properties: properties,
		})
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}

func (p *Provider) loadMySQLExpandedTable(
	ctx context.Context,
	catalog string,
	schema string,
	table string,
	queryer metadataQueryer,
) (*uq.TableMetadata, error) {
	tables, err := p.listMySQLExpandedTables(ctx, catalog, schema, queryer)
	if err != nil {
		return nil, err
	}
	var result *uq.TableMetadata
	for index := range tables {
		if tables[index].Name == table {
			copyValue := tables[index]
			result = &copyValue
			break
		}
	}
	if result == nil {
		return nil, metadataError(uq.MetadataNotFound,
			fmt.Sprintf("table %q does not exist in schema %q", table, schema), nil)
	}
	rows, _, err := p.readMySQLExpandedColumns(ctx, schema, table, queryer)
	if err != nil {
		return nil, err
	}
	columns := make([]uq.ColumnMetadata, 0, len(rows))
	for _, row := range rows {
		column, err := p.expandedColumnMetadata(row)
		if err != nil {
			return nil, err
		}
		columns = append(columns, column)
	}
	sort.Slice(columns, func(i, j int) bool {
		if columns[i].OrdinalPosition == columns[j].OrdinalPosition {
			return columns[i].Name < columns[j].Name
		}
		return columns[i].OrdinalPosition < columns[j].OrdinalPosition
	})
	result.Columns = columns
	return result, nil
}

func (p *Provider) readMySQLExpandedColumns(
	ctx context.Context,
	schema string,
	table string,
	queryer metadataQueryer,
) ([]map[string]any, []string, error) {
	quotedSchema, err := mysqlIdentifier(schema, "MySQL schema name")
	if err != nil {
		return nil, nil, err
	}
	quotedTable, err := mysqlIdentifier(table, "MySQL table name")
	if err != nil {
		return nil, nil, err
	}
	rows, columns, err := p.metadataQuery(
		ctx, queryer,
		"SHOW FULL COLUMNS FROM "+quotedTable+" FROM "+quotedSchema,
		"MySQL SHOW FULL COLUMNS",
		[]string{"field", "type", "collation", "null", "key", "default", "extra", "comment"})
	if err != nil {
		return nil, nil, err
	}
	return normalizeMySQLColumnRows(rows, columns)
}

func normalizeMySQLColumnRows(rows []map[string]any, columns []string) ([]map[string]any, []string, error) {
	if len(columns) == 0 {
		return nil, nil, metadataError(uq.MetadataMapping,
			"MySQL SHOW FULL COLUMNS returned no columns", nil)
	}
	result := make([]map[string]any, 0, len(rows))
	for index, row := range rows {
		field, err := requiredMetadataString(row, "field", "MySQL column name")
		if err != nil {
			return nil, nil, err
		}
		field, err = metadataName(field, "column name")
		if err != nil {
			return nil, nil, err
		}
		nativeType, err := requiredMetadataString(row, "type", "MySQL column type")
		if err != nil {
			return nil, nil, err
		}
		baseType, precision, scale, timePrecision, characterLength, err := mysqlTypeMetadata(nativeType)
		if err != nil {
			return nil, nil, err
		}
		nullable, err := requiredMetadataString(row, "null", "MySQL column nullable marker")
		if err != nil {
			return nil, nil, err
		}
		keyValue, ok := row["key"]
		if !ok {
			return nil, nil, metadataError(uq.MetadataMapping, "MySQL column key marker is missing", nil)
		}
		key := stringValue(keyValue)
		comment := stringValue(row["comment"])
		collation := stringValue(row["collation"])
		characterSet := ""
		if separator := strings.IndexByte(collation, '_'); separator > 0 {
			characterSet = collation[:separator]
		} else if collation != "" {
			characterSet = collation
		}
		normalized := map[string]any{
			"column_name":              field,
			"data_type":                baseType,
			"native_type":              nativeType,
			"is_nullable":              nullable,
			"column_default":           row["default"],
			"ordinal_position":         int64(index + 1),
			"comment":                  comment,
			"extra":                    stringValue(row["extra"]),
			"character_set_name":       characterSet,
			"collation_name":           collation,
			"character_maximum_length": characterLength,
			"numeric_precision":        precision,
			"numeric_scale":            scale,
			"datetime_precision":       timePrecision,
			"is_primary_key":           strings.EqualFold(strings.TrimSpace(key), "PRI"),
		}
		result = append(result, normalized)
	}
	return result, columns, nil
}

func mysqlTypeMetadata(native string) (string, any, any, any, any, error) {
	text := strings.TrimSpace(native)
	if text == "" {
		return "", nil, nil, nil, nil, metadataError(uq.MetadataMapping, "MySQL column type is empty", nil)
	}
	lower := strings.ToLower(text)
	base := lower
	if index := strings.IndexAny(base, "( \t\r\n"); index >= 0 {
		base = base[:index]
	}
	var numericPrecision, numericScale, timePrecision, characterLength any
	open := strings.IndexByte(lower, '(')
	if open >= 0 {
		close := strings.IndexByte(lower[open+1:], ')')
		if close < 0 {
			return "", nil, nil, nil, nil, metadataError(uq.MetadataMapping,
				"MySQL column type has an unterminated argument list", nil)
		}
		arguments := strings.Split(lower[open+1:open+1+close], ",")
		parseArgument := func(value string) (int64, error) {
			parsed, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
			if err != nil || parsed < 0 {
				return 0, metadataError(uq.MetadataMapping, "MySQL column type has an invalid numeric argument", err)
			}
			return parsed, nil
		}
		switch base {
		case "decimal", "numeric":
			if len(arguments) != 2 {
				return "", nil, nil, nil, nil, metadataError(uq.MetadataMapping,
					"MySQL decimal type must contain precision and scale", nil)
			}
			precision, err := parseArgument(arguments[0])
			if err != nil {
				return "", nil, nil, nil, nil, err
			}
			scale, err := parseArgument(arguments[1])
			if err != nil {
				return "", nil, nil, nil, nil, err
			}
			numericPrecision, numericScale = precision, scale
		case "time", "datetime", "timestamp":
			if len(arguments) != 1 {
				return "", nil, nil, nil, nil, metadataError(uq.MetadataMapping,
					"MySQL temporal type must contain one precision argument", nil)
			}
			precision, err := parseArgument(arguments[0])
			if err != nil {
				return "", nil, nil, nil, nil, err
			}
			timePrecision = precision
		case "char", "varchar":
			if len(arguments) != 1 {
				return "", nil, nil, nil, nil, metadataError(uq.MetadataMapping,
					"MySQL character type must contain one length argument", nil)
			}
			length, err := parseArgument(arguments[0])
			if err != nil {
				return "", nil, nil, nil, nil, err
			}
			characterLength = length
		}
	}
	return base, numericPrecision, numericScale, timePrecision, characterLength, nil
}

func (p *Provider) expandedColumnMetadata(row map[string]any) (uq.ColumnMetadata, error) {
	name, err := requiredMetadataString(row, "column_name", "column name")
	if err != nil {
		return uq.ColumnMetadata{}, err
	}
	name, err = metadataName(name, "column name")
	if err != nil {
		return uq.ColumnMetadata{}, err
	}
	ordinal, err := requiredMetadataInt(row, "ordinal_position", "column ordinal")
	if err != nil {
		return uq.ColumnMetadata{}, err
	}
	if ordinal <= 0 {
		return uq.ColumnMetadata{}, metadataError(uq.MetadataMapping, "column ordinal must be positive", nil)
	}
	defaultValue := stringValuePointer(row["column_default"])
	properties := map[string]string{}
	if p.mysqlInstance {
		for source, target := range map[string]string{
			"native_type": "nativeType", "extra": "extra",
			"character_set_name": "characterSet", "collation_name": "collation",
		} {
			if value := stringValue(row[source]); value != "" {
				properties[target] = value
			}
		}
	} else {
		for source, target := range map[string]string{
			"udt_schema": "udtSchema", "native_type": "udtName",
			"domain_schema": "domainSchema", "domain_name": "domainName", "extra": "extra",
		} {
			if value := stringValue(row[source]); value != "" {
				properties[target] = value
			}
		}
	}
	dataType, err := canonicalMetadataType(p.config.Engine, row)
	if err != nil {
		return uq.ColumnMetadata{}, err
	}
	nullable, err := requiredMetadataNullable(row, "is_nullable")
	if err != nil {
		return uq.ColumnMetadata{}, err
	}
	primaryKey, err := requiredMetadataBool(row, "is_primary_key", "primary key marker")
	if err != nil {
		return uq.ColumnMetadata{}, err
	}
	return uq.ColumnMetadata{
		Name: name, DataType: dataType, Nullable: nullable,
		Comment: stringValue(row["comment"]), OrdinalPosition: ordinal,
		DefaultValue: defaultValue, PrimaryKey: primaryKey, Properties: properties,
	}, nil
}

func (p *Provider) LoadTable(ctx context.Context, catalog, schema, table string) (resultValue *uq.TableMetadata, resultErr error) {
	defer func() { resultErr = p.exposeClickHouseError(resultErr) }()
	if err := p.requireCatalog(catalog); err != nil {
		return nil, err
	}
	if p.config.Engine == EngineDoris {
		return p.loadDorisTable(ctx, catalog, schema, table)
	}
	if p.mysqlInstance || p.postgresqlDatabase {
		return p.loadExpandedTable(ctx, catalog, schema, table)
	}
	if p.config.Engine == EngineClickHouse {
		if _, err := metadataName(table, "ClickHouse table name"); err != nil {
			return nil, err
		}
	} else if err := validateName(table, "table"); err != nil {
		return nil, err
	}
	tables, err := p.ListTables(ctx, catalog, schema)
	if err != nil {
		return nil, err
	}
	var result *uq.TableMetadata
	for i := range tables {
		if tables[i].Name == table {
			copyValue := tables[i]
			result = &copyValue
			break
		}
	}
	if result == nil {
		return nil, metadataError(uq.MetadataNotFound, fmt.Sprintf("table %q does not exist in schema %q", table, schema), nil)
	}

	columnQuery, args := p.tableDetailQuery(schema, table)
	columnRows, err := p.query(ctx, columnQuery, args...)
	if err != nil && p.config.Engine == EngineClickHouse && isUnsupportedClickHouseShowColumns(err) {
		columnRows, err = p.query(ctx, clickHouseLegacyColumnsSQL, schema, table)
		if err == nil {
			err = validateClickHouseLegacyColumns(columnRows)
		}
	}
	if err != nil {
		return nil, err
	}
	if p.config.Engine == EngineClickHouse {
		description, describeErr := p.query(ctx, "DESCRIBE TABLE "+qualifiedName(schema, table))
		if describeErr != nil {
			if !isOptionalMetadataFailure(describeErr) {
				return nil, describeErr
			}
		} else {
			columnRows = orderClickHouseColumnRows(columnRows, description)
		}
	}
	columns := make([]uq.ColumnMetadata, 0, len(columnRows))
	for index, row := range columnRows {
		if p.config.Engine == EngineClickHouse {
			columns = append(columns, clickHouseColumn(row, index+1))
			continue
		}
		name := stringValue(row["column_name"])
		properties := map[string]string{}
		if extra := stringValue(row["extra"]); extra != "" {
			properties["extra"] = extra
		}
		var defaultValue *string
		if value, ok := row["column_default"]; ok && value != nil {
			text := stringValue(value)
			defaultValue = &text
		}
		columns = append(columns, uq.ColumnMetadata{
			Name: name, DataType: stringValue(row["data_type"]),
			Nullable: nullableValue(row["is_nullable"]), Comment: stringValue(row["comment"]),
			OrdinalPosition: intValue(row["ordinal_position"]), DefaultValue: defaultValue,
			PrimaryKey: boolValue(row["is_primary_key"]),
			Properties: properties,
		})
	}
	sort.Slice(columns, func(i, j int) bool {
		if columns[i].OrdinalPosition == columns[j].OrdinalPosition {
			return columns[i].Name < columns[j].Name
		}
		return columns[i].OrdinalPosition < columns[j].OrdinalPosition
	})
	result.Columns = columns
	return result, nil
}

const clickHouseLegacyColumnsSQL = "SELECT name AS field, type, startsWith(type, 'Nullable') AS `null`, " +
	"trim(concatWithSeparator(' ', if(is_in_primary_key, 'PRI', ''), if(is_in_sorting_key, 'SOR', ''))) AS `key`, " +
	"if(default_kind IN ('ALIAS', 'DEFAULT', 'MATERIALIZED'), default_expression, NULL) AS `default`, comment " +
	"FROM system.columns WHERE database = ? AND table = ? ORDER BY position"

func isUnsupportedClickHouseShowColumns(err error) bool {
	if !isUnclassifiedClickHouseError(err) {
		return false
	}
	message := strings.ToLower(clickHouseUnderlyingMessage(err))
	return strings.Contains(message, "code: 62") && strings.Contains(message, "syntax error") &&
		strings.Contains(message, "columns") && strings.Contains(message, "expected one of: databases")
}

func validateClickHouseLegacyColumns(rows []map[string]any) error {
	if len(rows) == 0 {
		return metadataError(uq.MetadataMapping, "system.columns returned no visible columns", nil)
	}
	for _, row := range rows {
		for _, name := range []string{"field", "type", "null", "key", "default", "comment"} {
			value, ok := row[name]
			if !ok || (name != "default" && value == nil) {
				return metadataError(uq.MetadataMapping, "system.columns returned invalid column metadata: "+name, nil)
			}
		}
		if stringValue(row["field"]) == "" || stringValue(row["type"]) == "" {
			return metadataError(uq.MetadataMapping, "system.columns returned an empty column name or type", nil)
		}
	}
	return nil
}

func (p *Provider) ListColumns(ctx context.Context, catalog, schema, table string) ([]uq.ColumnMetadata, error) {
	loaded, err := p.LoadTable(ctx, catalog, schema, table)
	if err != nil {
		return nil, err
	}
	return loaded.Columns, nil
}

func (p *Provider) loadExpandedTable(ctx context.Context, catalog, schema, table string) (*uq.TableMetadata, error) {
	safeSchema, err := metadataName(schema, "schema")
	if err != nil {
		return nil, err
	}
	safeTable, err := metadataName(table, "table")
	if err != nil {
		return nil, err
	}
	conn, err := p.db.Conn(ctx)
	if err != nil {
		return nil, p.classifyError(err)
	}
	defer conn.Close()
	if p.mysqlInstance {
		return p.loadMySQLExpandedTable(ctx, catalog, safeSchema, safeTable, conn)
	}

	var tableQuery string
	tableQuery = "SELECT t.table_name, t.table_type, COALESCE(pg_catalog.obj_description(c.oid), '') AS table_comment, '' AS table_engine, '' AS table_collation FROM information_schema.tables t LEFT JOIN pg_catalog.pg_namespace n ON n.nspname = t.table_schema LEFT JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = t.table_name WHERE t.table_schema = $1 AND t.table_name = $2 ORDER BY t.table_name"
	tableRows, _, err := p.metadataQuery(ctx, conn, tableQuery, "metadata table", []string{
		"table_name", "table_type", "table_comment", "table_engine", "table_collation",
	}, safeSchema, safeTable)
	if err != nil {
		return nil, err
	}
	if len(tableRows) == 0 {
		return nil, metadataError(uq.MetadataNotFound,
			fmt.Sprintf("table %q does not exist in schema %q", safeTable, safeSchema), nil)
	}
	rawType, err := requiredMetadataString(tableRows[0], "table_type", "table type")
	if err != nil {
		return nil, err
	}
	tableType, include, err := normalizeMetadataTableType(rawType)
	if err != nil {
		return nil, err
	}
	if !include {
		return nil, metadataError(uq.MetadataNotFound,
			fmt.Sprintf("table %q does not exist in schema %q", safeTable, safeSchema), nil)
	}
	properties := map[string]string{"nativeTableType": rawType}
	if value := stringValue(tableRows[0]["table_engine"]); value != "" {
		properties["engine"] = value
	}
	if value := stringValue(tableRows[0]["table_collation"]); value != "" {
		properties["collation"] = value
	}
	result := &uq.TableMetadata{
		Catalog: catalog, Schema: safeSchema, Name: safeTable, Type: tableType,
		Comment: stringValue(tableRows[0]["table_comment"]), Properties: properties,
	}

	columnQuery, required := p.expandedColumnQuery(safeSchema, safeTable)
	columnRows, _, err := p.metadataQuery(ctx, conn, columnQuery, "metadata columns", required, safeSchema, safeTable)
	if err != nil {
		return nil, err
	}
	columns := make([]uq.ColumnMetadata, 0, len(columnRows))
	for _, row := range columnRows {
		column, err := p.expandedColumnMetadata(row)
		if err != nil {
			return nil, err
		}
		columns = append(columns, column)
	}
	sort.Slice(columns, func(i, j int) bool {
		if columns[i].OrdinalPosition == columns[j].OrdinalPosition {
			return columns[i].Name < columns[j].Name
		}
		return columns[i].OrdinalPosition < columns[j].OrdinalPosition
	})
	result.Columns = columns
	return result, nil
}

func (p *Provider) expandedColumnQuery(schema, table string) (string, []string) {
	return "SELECT c.column_name AS column_name, c.data_type AS data_type, c.udt_schema AS udt_schema, c.udt_name AS native_type, c.domain_schema AS domain_schema, c.domain_name AS domain_name, c.is_nullable AS is_nullable, c.column_default AS column_default, c.ordinal_position AS ordinal_position, COALESCE(pg_catalog.col_description(pc.oid, pca.attnum), '') AS comment, '' AS extra, c.character_maximum_length AS character_maximum_length, c.numeric_precision AS numeric_precision, c.numeric_scale AS numeric_scale, c.datetime_precision AS datetime_precision, EXISTS (SELECT 1 FROM pg_catalog.pg_constraint con JOIN pg_catalog.pg_attribute pa ON pa.attrelid = con.conrelid AND pa.attnum = ANY(con.conkey) WHERE con.contype = 'p' AND con.conrelid = pc.oid AND pa.attnum = c.ordinal_position) AS is_primary_key FROM information_schema.columns c JOIN pg_catalog.pg_namespace pn ON pn.nspname = c.table_schema JOIN pg_catalog.pg_class pc ON pc.relnamespace = pn.oid AND pc.relname = c.table_name LEFT JOIN pg_catalog.pg_attribute pca ON pca.attrelid = pc.oid AND pca.attnum = c.ordinal_position AND NOT pca.attisdropped WHERE c.table_schema = $1 AND c.table_name = $2 ORDER BY c.ordinal_position", []string{
		"column_name", "data_type", "udt_schema", "native_type", "domain_schema", "domain_name", "is_nullable", "column_default", "ordinal_position", "comment", "extra", "character_maximum_length", "numeric_precision", "numeric_scale", "datetime_precision", "is_primary_key",
	}
}

func (p *Provider) ListPartitions(context.Context, string, string, string, int) ([]uq.PartitionMetadata, error) {
	return nil, metadataError(
		uq.MetadataUnavailable,
		"SQL metadata provider does not expose table partitions",
		nil,
	)
}

// ListDatabasePrivileges exposes database-wide privileges through the public provider interface.
func (p *Provider) ListDatabasePrivileges(ctx context.Context, catalog string) (resultValues []uq.DatabasePrivilegeMetadata, resultErr error) {
	defer func() { resultErr = p.exposeClickHouseError(resultErr) }()
	if err := p.requireCatalog(catalog); err != nil {
		return nil, err
	}
	if p.mysqlInstance {
		return p.listMySQLInstancePrivileges(ctx, catalog)
	}
	if p.postgresqlDatabase {
		return p.listPostgreSQLDatabasePrivileges(ctx, catalog)
	}
	if p.config.Engine != EngineClickHouse {
		if p.config.Engine == EngineDoris {
			return p.listDorisDatabasePrivileges(ctx, catalog)
		}
		schemas, err := p.ListSchemas(ctx, catalog, false)
		if err != nil {
			return nil, err
		}
		result := make([]uq.DatabasePrivilegeMetadata, 0, len(schemas))
		for _, schema := range schemas {
			result = append(result, uq.DatabasePrivilegeMetadata{Catalog: catalog, Name: schema.Name})
		}
		return result, nil
	}

	schemas, err := p.ListSchemas(ctx, catalog, false)
	if err != nil {
		return nil, err
	}
	clusters, err := p.optionalBoolean(ctx, "SHOW CLUSTERS", func(rows []map[string]any) bool { return len(rows) > 0 })
	if err != nil {
		return nil, err
	}
	engineGrant, err := p.optionalCheckGrant(ctx, "CHECK GRANT TABLE ENGINE ON Distributed")
	if err != nil {
		return nil, err
	}
	remoteGrant, err := p.optionalCheckGrant(ctx, "CHECK GRANT REMOTE ON *.*")
	if err != nil {
		return nil, err
	}

	result := make([]uq.DatabasePrivilegeMetadata, 0, len(schemas))
	for _, schema := range schemas {
		if p.config.Engine == EngineClickHouse {
			if _, err := metadataName(schema.Name, "ClickHouse schema name"); err != nil {
				return nil, err
			}
		} else if err := validateName(schema.Name, "schema"); err != nil {
			return nil, err
		}
		if uq.IsSystemSchema(EngineClickHouse, schema.Name) {
			result = append(result, uq.DatabasePrivilegeMetadata{Catalog: catalog, Name: schema.Name})
			continue
		}
		target := quoteIdentifier(schema.Name) + ".*"
		canSelect, err := p.checkGrant(ctx, "CHECK GRANT SELECT ON "+target)
		if err != nil {
			if isUnsupportedClickHouseCheckGrant(err) {
				result = append(result, uq.DatabasePrivilegeMetadata{Catalog: catalog, Name: schema.Name})
				continue
			}
			return nil, err
		}
		canInsert, err := p.checkGrant(ctx, "CHECK GRANT INSERT ON "+target)
		if err != nil {
			return nil, err
		}
		canUpdate, err := p.checkGrant(ctx, "CHECK GRANT ALTER UPDATE ON "+target)
		if err != nil {
			return nil, err
		}
		canDelete, err := p.checkGrant(ctx, "CHECK GRANT ALTER DELETE ON "+target)
		if err != nil {
			return nil, err
		}
		canCreate, err := p.checkGrant(ctx, "CHECK GRANT CREATE TABLE ON "+target)
		if err != nil {
			return nil, err
		}
		canDistributed := distributedCapability(canCreate, clusters, engineGrant, remoteGrant)
		result = append(result, uq.DatabasePrivilegeMetadata{
			Catalog: catalog, Name: schema.Name,
			CanSelect: boolPointer(canSelect), CanInsert: boolPointer(canInsert),
			CanUpdate: boolPointer(canUpdate), CanDelete: boolPointer(canDelete),
			CanCreateTable: boolPointer(canCreate), CanCreateDistributedTable: canDistributed,
		})
	}
	return result, nil
}

// ClickHouse 23.3 and 24.8 recognize CHECK TABLE but not CHECK GRANT. Do not turn
// other syntax errors, permission failures, or connectivity failures into
// unknown privileges.
func isUnsupportedClickHouseCheckGrant(err error) bool {
	if !isUnclassifiedClickHouseError(err) {
		return false
	}
	message := strings.ToLower(clickHouseUnderlyingMessage(err))
	return strings.Contains(message, "code: 62") && isUnsupportedClickHouseGrantSyntax(message)
}

func isUnsupportedClickHouseGrantSyntax(message string) bool {
	if !strings.Contains(message, "syntax error") {
		return false
	}
	if strings.Contains(message, "expected table") {
		return true
	}
	start := strings.Index(message, "syntax error:")
	expected := strings.LastIndex(message, "expected one of:")
	const alternatives = "expected one of: all tables, table"
	if start < 0 || expected <= start || !strings.HasPrefix(message[start:], "syntax error: failed at position 7 ('grant'):") ||
		!strings.HasPrefix(message[expected:], alternatives) {
		return false
	}
	end := expected + len(alternatives)
	return end == len(message) || strings.ContainsRune(". \t\r\n(", rune(message[end]))
}

func isUnclassifiedClickHouseError(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var network net.Error
	if errors.As(err, &network) {
		return false
	}
	for current := err; current != nil; current = errors.Unwrap(current) {
		if classified, ok := current.(*uq.MetadataError); ok && classified.Class != uq.MetadataUnknown {
			return false
		}
	}
	return true
}

func clickHouseUnderlyingMessage(err error) string {
	var classified *uq.MetadataError
	if errors.As(err, &classified) && classified.Cause != nil {
		return classified.Cause.Error()
	}
	return err.Error()
}

func (p *Provider) listMySQLInstancePrivileges(ctx context.Context, catalog string) ([]uq.DatabasePrivilegeMetadata, error) {
	conn, err := p.db.Conn(ctx)
	if err != nil {
		return nil, p.classifyError(err)
	}
	defer conn.Close()
	schemaRows, schemaColumns, err := p.metadataQuery(ctx, conn,
		"SHOW DATABASES", "MySQL SHOW DATABASES", nil)
	if err != nil {
		return nil, err
	}
	if len(schemaColumns) == 0 {
		return nil, metadataError(uq.MetadataMapping, "MySQL SHOW DATABASES returned no columns", nil)
	}
	schemaColumn := schemaColumns[0]
	schemas := make([]string, 0, len(schemaRows))
	for _, row := range schemaRows {
		name, err := requiredMetadataString(row, schemaColumn, "MySQL schema name")
		if err != nil {
			return nil, err
		}
		name, err = metadataName(name, "MySQL schema name")
		if err != nil {
			return nil, err
		}
		if !isMySQLSystemSchema(name) {
			schemas = append(schemas, name)
		}
	}
	roles, err := p.readMySQLActiveRoles(ctx, conn)
	if err != nil {
		return nil, err
	}
	using := make([]string, 0, len(roles))
	for _, role := range roles {
		using = append(using, fmt.Sprintf("'%s'@'%s'", escapeMySQLString(role[0]), escapeMySQLString(role[1])))
	}
	grantQuery := "SHOW GRANTS"
	if len(using) > 0 {
		grantQuery = "SHOW GRANTS FOR CURRENT_USER USING " + strings.Join(using, ", ")
	}
	grantRows, grantColumns, err := p.metadataQuery(ctx, conn, grantQuery, "MySQL SHOW GRANTS", nil)
	if err != nil {
		return nil, err
	}
	if len(grantColumns) == 0 {
		return nil, metadataError(uq.MetadataMapping, "MySQL SHOW GRANTS returned no columns", nil)
	}
	lines := make([]string, 0, len(grantRows))
	for _, row := range grantRows {
		line, ok := row[grantColumns[0]]
		if !ok || line == nil || stringValue(line) == "" {
			return nil, metadataError(uq.MetadataMapping, "MySQL SHOW GRANTS returned an empty grant row", nil)
		}
		lines = append(lines, stringValue(line))
	}
	global, database, revoked, err := parseMySQLGrants(lines)
	if err != nil {
		return nil, err
	}
	result := make([]uq.DatabasePrivilegeMetadata, 0, len(schemas))
	for _, schema := range schemas {
		effective := make(map[string]bool)
		for privilege := range global {
			if !revoked[schema][privilege] {
				effective[privilege] = true
			}
		}
		for privilege := range database[schema] {
			effective[privilege] = true
		}
		result = append(result, uq.DatabasePrivilegeMetadata{
			Catalog: catalog, Name: schema,
			CanSelect: boolPointer(effective["SELECT"]), CanInsert: boolPointer(effective["INSERT"]),
			CanUpdate: boolPointer(effective["UPDATE"]), CanDelete: boolPointer(effective["DELETE"]),
			CanCreateTable: boolPointer(effective["CREATE"]),
		})
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}

func (p *Provider) readMySQLActiveRoles(ctx context.Context, queryer metadataQueryer) ([][2]string, error) {
	rows, _, err := p.metadataQuery(ctx, queryer,
		"SELECT CURRENT_ROLE() AS current_role", "MySQL CURRENT_ROLE", []string{"current_role"})
	if err != nil {
		return nil, err
	}
	if len(rows) != 1 {
		return nil, metadataError(uq.MetadataMapping,
			fmt.Sprintf("MySQL CURRENT_ROLE returned %d rows; expected one", len(rows)), nil)
	}
	value, err := requiredMetadataString(rows[0], "current_role", "MySQL current role")
	if err != nil {
		return nil, err
	}
	if strings.EqualFold(strings.TrimSpace(value), "NONE") {
		return nil, nil
	}
	return parseMySQLActiveRoles(value)
}

func parseMySQLActiveRoles(value string) ([][2]string, error) {
	if strings.EqualFold(strings.TrimSpace(value), "NONE") {
		return nil, nil
	}
	parts, err := splitMySQLAccountList(value)
	if err != nil {
		return nil, err
	}
	roles := make([][2]string, 0, len(parts))
	for _, part := range parts {
		at, err := mysqlAccountSeparator(part)
		if err != nil {
			return nil, err
		}
		role, err := mysqlAccountPart(part[:at], "MySQL role name")
		if err != nil {
			return nil, err
		}
		host, err := mysqlAccountPart(part[at+1:], "MySQL role host")
		if err != nil {
			return nil, err
		}
		roles = append(roles, [2]string{role, host})
	}
	return roles, nil
}

func splitMySQLAccountList(value string) ([]string, error) {
	parts := make([]string, 0, 1)
	start := 0
	var quote byte
	for index := 0; index < len(value); index++ {
		character := value[index]
		if quote != 0 {
			if character == quote {
				if index+1 < len(value) && value[index+1] == quote {
					index++
				} else {
					quote = 0
				}
			}
			continue
		}
		if character == '`' || character == '\'' {
			quote = character
		} else if character == ',' {
			part := strings.TrimSpace(value[start:index])
			if part == "" {
				return nil, metadataError(uq.MetadataMapping, "MySQL CURRENT_ROLE returned an empty role", nil)
			}
			parts = append(parts, part)
			start = index + 1
		}
	}
	if quote != 0 {
		return nil, metadataError(uq.MetadataMapping, "MySQL CURRENT_ROLE returned an unterminated role", nil)
	}
	part := strings.TrimSpace(value[start:])
	if part == "" {
		return nil, metadataError(uq.MetadataMapping, "MySQL CURRENT_ROLE returned an empty role", nil)
	}
	return append(parts, part), nil
}

func mysqlAccountSeparator(value string) (int, error) {
	var quote byte
	separator := -1
	for index := 0; index < len(value); index++ {
		character := value[index]
		if quote != 0 {
			if character == quote {
				if index+1 < len(value) && value[index+1] == quote {
					index++
				} else {
					quote = 0
				}
			}
			continue
		}
		if character == '`' || character == '\'' {
			quote = character
		} else if character == '@' {
			if separator >= 0 {
				return 0, metadataError(uq.MetadataMapping, "MySQL CURRENT_ROLE returned an invalid account", nil)
			}
			separator = index
		}
	}
	if quote != 0 || separator <= 0 || separator+1 >= len(value) {
		return 0, metadataError(uq.MetadataMapping, "MySQL CURRENT_ROLE returned an invalid account", nil)
	}
	return separator, nil
}

func mysqlAccountPart(value, field string) (string, error) {
	text := strings.TrimSpace(value)
	if len(text) >= 2 && ((text[0] == '`' && text[len(text)-1] == '`') ||
		(text[0] == '\'' && text[len(text)-1] == '\'')) {
		quote := text[0]
		text = text[1 : len(text)-1]
		text = strings.ReplaceAll(text, string([]byte{quote, quote}), string(quote))
	} else if strings.ContainsAny(text, "`'") {
		return "", metadataError(uq.MetadataMapping, "MySQL CURRENT_ROLE returned an invalid account part", nil)
	}
	return metadataName(text, field)
}

func (p *Provider) listPostgreSQLDatabasePrivileges(ctx context.Context, catalog string) ([]uq.DatabasePrivilegeMetadata, error) {
	conn, err := p.db.Conn(ctx)
	if err != nil {
		return nil, p.classifyError(err)
	}
	defer conn.Close()
	rows, _, err := p.metadataQuery(ctx, conn,
		"SELECT schema_name AS schema_name, has_schema_privilege(current_user, schema_name, 'CREATE') AS can_create FROM information_schema.schemata WHERE schema_name NOT IN ('information_schema','pg_catalog','pg_toast') ORDER BY schema_name",
		"PostgreSQL schema privileges", []string{"schema_name", "can_create"})
	if err != nil {
		return nil, err
	}
	result := make([]uq.DatabasePrivilegeMetadata, 0, len(rows))
	for _, row := range rows {
		name, err := requiredMetadataString(row, "schema_name", "PostgreSQL schema name")
		if err != nil {
			return nil, err
		}
		name, err = metadataName(name, "PostgreSQL schema name")
		if err != nil {
			return nil, err
		}
		if isPostgreSQLSystemSchema(name) {
			continue
		}
		canCreate, err := requiredMetadataBool(row, "can_create", "schema CREATE privilege")
		if err != nil {
			return nil, err
		}
		result = append(result, uq.DatabasePrivilegeMetadata{Catalog: catalog, Name: name, CanCreateTable: boolPointer(canCreate)})
	}
	return result, nil
}

func (p *Provider) GetCatalogProperties(_ context.Context, catalog string) (map[string]string, error) {
	if err := p.requireCatalog(catalog); err != nil {
		return nil, err
	}
	return map[string]string{
		"engine":            p.config.Engine,
		"database":          p.config.InitialDatabase,
		"metadataTransport": "sql",
	}, nil
}

func (p *Provider) Close() error {
	if p.config.CloseDB {
		return p.db.Close()
	}
	return nil
}

func (p *Provider) tableDetailQuery(schema, table string) (string, []any) {
	switch p.config.Engine {
	case EngineClickHouse:
		return "SHOW FULL COLUMNS FROM " + qualifiedName(schema, table), nil
	case EngineMySQL:
		return "SHOW FULL COLUMNS FROM " + qualifiedName(schema, table), nil
	case EnginePostgreSQL:
		return "SELECT cols.column_name, CASE WHEN cols.data_type = 'USER-DEFINED' THEN cols.udt_name ELSE cols.data_type END AS data_type, cols.is_nullable, cols.column_default, cols.ordinal_position, COALESCE(pg_catalog.col_description(pc.oid, cols.ordinal_position), '') AS comment, '' AS extra, EXISTS (SELECT 1 FROM information_schema.table_constraints tc JOIN information_schema.key_column_usage kcu ON kcu.constraint_name = tc.constraint_name AND kcu.constraint_schema = tc.constraint_schema AND kcu.table_schema = tc.table_schema AND kcu.table_name = tc.table_name WHERE tc.constraint_type = 'PRIMARY KEY' AND kcu.table_schema = cols.table_schema AND kcu.table_name = cols.table_name AND kcu.column_name = cols.column_name) AS is_primary_key FROM information_schema.columns cols JOIN pg_catalog.pg_namespace pn ON pn.nspname = cols.table_schema JOIN pg_catalog.pg_class pc ON pc.relnamespace = pn.oid AND pc.relname = cols.table_name WHERE cols.table_schema = $1 AND cols.table_name = $2 ORDER BY cols.ordinal_position",
			[]any{schema, table}
	default:
		panic("validated engine has no table detail query")
	}
}

func (p *Provider) listClickHouseTables(ctx context.Context, catalog, schema string) ([]uq.TableMetadata, error) {
	rows, err := p.query(ctx, "SHOW TABLES FROM "+quoteIdentifier(schema))
	if err != nil {
		if isNotFoundFailure(err) {
			return []uq.TableMetadata{}, nil
		}
		return nil, err
	}
	names := make([]string, 0, len(rows))
	for _, row := range rows {
		name := stringValue(firstValue(row))
		if !isInternalTable(name) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	result := make([]uq.TableMetadata, 0, len(names))
	for _, name := range names {
		if _, err := metadataName(name, "ClickHouse table name"); err != nil {
			return nil, err
		}
		comment := ""
		ddlRows, queryErr := p.query(ctx, "SHOW CREATE TABLE "+qualifiedName(schema, name))
		if queryErr != nil {
			if !isOptionalMetadataFailure(queryErr) {
				return nil, queryErr
			}
		} else if len(ddlRows) > 0 {
			comment, _ = extractTableComment(stringValue(firstValue(ddlRows[0])))
		}
		result = append(result, uq.TableMetadata{
			Catalog: catalog, Schema: schema, Name: name, Type: "TABLE", Comment: comment,
		})
	}
	return result, nil
}

func (p *Provider) checkGrant(ctx context.Context, query string) (bool, error) {
	rows, err := p.query(ctx, query)
	if err != nil {
		return false, err
	}
	return requiredCheckGrantResult(rows)
}

func (p *Provider) optionalBoolean(ctx context.Context, query string, mapper func([]map[string]any) bool) (*bool, error) {
	rows, err := p.query(ctx, query)
	if err != nil {
		if isOptionalMetadataFailure(err) {
			return nil, nil
		}
		return nil, err
	}
	return boolPointer(mapper(rows)), nil
}

func (p *Provider) optionalCheckGrant(ctx context.Context, query string) (*bool, error) {
	rows, err := p.query(ctx, query)
	if err != nil {
		if (p.config.Engine == EngineClickHouse && isUnsupportedClickHouseCheckGrant(err)) || isOptionalMetadataFailure(err) {
			return nil, nil
		}
		return nil, err
	}
	value, err := requiredCheckGrantResult(rows)
	if err != nil {
		return nil, err
	}
	return boolPointer(value), nil
}

func requiredCheckGrantResult(rows []map[string]any) (bool, error) {
	if len(rows) == 0 || firstValue(rows[0]) == nil {
		return false, metadataError(uq.MetadataMapping, "CHECK GRANT returned no result row", nil)
	}
	switch strings.ToLower(strings.TrimSpace(stringValue(firstValue(rows[0])))) {
	case "1", "true", "yes":
		return true, nil
	case "0", "false", "no":
		return false, nil
	default:
		return false, metadataError(uq.MetadataMapping, "CHECK GRANT returned an invalid result value", nil)
	}
}

func (p *Provider) query(ctx context.Context, query string, args ...any) ([]map[string]any, error) {
	rows, err := p.db.QueryContext(ctx, query, args...)
	if err != nil {
		if p.config.Engine == EngineDoris {
			return nil, classifyDorisError(err)
		}
		return nil, p.classifyQueryError(query, err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return nil, p.classifyQueryError(query, err)
	}
	result := make([]map[string]any, 0)
	for rows.Next() {
		values := make([]any, len(columns))
		pointers := make([]any, len(columns))
		for i := range values {
			pointers[i] = &values[i]
		}
		if err := rows.Scan(pointers...); err != nil {
			return nil, p.classifyQueryError(query, err)
		}
		row := make(map[string]any, len(columns))
		for i, column := range columns {
			row[strings.ToLower(column)] = values[i]
		}
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		return nil, p.classifyQueryError(query, err)
	}
	return result, nil
}

func (p *Provider) classifyQueryError(query string, err error) error {
	if p.config.Engine == EngineClickHouse && isUnclassifiedClickHouseError(err) {
		var serverError *chproto.Exception
		if errors.As(err, &serverError) && serverError.Code == 62 {
			message := strings.ToLower(serverError.Message)
			unsupportedColumns := strings.HasPrefix(query, "SHOW FULL COLUMNS FROM ") &&
				strings.Contains(message, "syntax error") && strings.Contains(message, "columns") &&
				strings.Contains(message, "expected one of: databases")
			unsupportedGrant := strings.HasPrefix(query, "CHECK GRANT ") &&
				isUnsupportedClickHouseGrantSyntax(message)
			if unsupportedColumns || unsupportedGrant {
				return metadataError(uq.MetadataUnknown, safeDatabaseErrorMessage(uq.MetadataUnknown), err)
			}
		}
	}
	return p.classifyError(err)
}

type metadataQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func (p *Provider) metadataQuery(
	ctx context.Context,
	queryer metadataQueryer,
	query string,
	operation string,
	required []string,
	args ...any,
) ([]map[string]any, []string, error) {
	rows, err := queryer.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, nil, p.classifyError(err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return nil, nil, metadataError(uq.MetadataMapping, operation+" returned invalid column metadata", err)
	}
	normalizedColumns := make([]string, len(columns))
	seen := make(map[string]bool, len(columns))
	for index, column := range columns {
		label := strings.ToLower(strings.TrimSpace(column))
		if label == "" {
			return nil, nil, metadataError(uq.MetadataMapping,
				fmt.Sprintf("%s returned an empty column label at position %d", operation, index+1), nil)
		}
		if seen[label] {
			return nil, nil, metadataError(uq.MetadataMapping,
				fmt.Sprintf("%s returned duplicate column %q", operation, label), nil)
		}
		seen[label] = true
		normalizedColumns[index] = label
	}
	for _, requiredColumn := range required {
		label := strings.ToLower(strings.TrimSpace(requiredColumn))
		if !seen[label] {
			return nil, nil, metadataError(uq.MetadataMapping,
				fmt.Sprintf("%s is missing required column %q", operation, label), nil)
		}
	}
	result := make([]map[string]any, 0)
	for rows.Next() {
		values := make([]any, len(columns))
		pointers := make([]any, len(columns))
		for index := range values {
			pointers[index] = &values[index]
		}
		if err := rows.Scan(pointers...); err != nil {
			return nil, nil, metadataError(uq.MetadataMapping, operation+" returned an invalid row", err)
		}
		row := make(map[string]any, len(columns))
		for index, column := range normalizedColumns {
			row[column] = values[index]
		}
		for _, requiredColumn := range required {
			label := strings.ToLower(strings.TrimSpace(requiredColumn))
			if _, ok := row[label]; !ok {
				return nil, nil, metadataError(uq.MetadataMapping,
					fmt.Sprintf("%s returned a row without %q", operation, label), nil)
			}
		}
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, p.classifyError(err)
	}
	return result, normalizedColumns, nil
}

func metadataName(value, field string) (string, error) {
	if value == "" {
		return "", metadataError(uq.MetadataInvalidRequest, field+" must not be empty", nil)
	}
	for _, character := range value {
		if unicode.IsControl(character) {
			return "", metadataError(uq.MetadataInvalidRequest,
				fmt.Sprintf("invalid control character in metadata %s", field), nil)
		}
	}
	return value, nil
}

func requiredMetadataString(row map[string]any, key, field string) (string, error) {
	value, ok := row[key]
	if !ok || value == nil {
		return "", metadataError(uq.MetadataMapping, field+" is null or missing", nil)
	}
	result := stringValue(value)
	if result == "" {
		return "", metadataError(uq.MetadataMapping, field+" is empty", nil)
	}
	return result, nil
}

func requiredMetadataInt(row map[string]any, key, field string) (int, error) {
	value, ok := row[key]
	if !ok || value == nil {
		return 0, metadataError(uq.MetadataMapping, field+" is null or missing", nil)
	}
	if reflectBool(value) {
		return 0, metadataError(uq.MetadataMapping, field+" is not an integer", nil)
	}
	text := strings.TrimSpace(stringValue(value))
	parsed, err := strconv.Atoi(text)
	if err != nil {
		return 0, metadataError(uq.MetadataMapping, field+" is not an integer", err)
	}
	return parsed, nil
}

func optionalMetadataInt(row map[string]any, key, field string) (*int, error) {
	value, ok := row[key]
	if !ok {
		return nil, metadataError(uq.MetadataMapping, field+" is missing", nil)
	}
	if value == nil {
		return nil, nil
	}
	parsed, err := requiredMetadataInt(row, key, field)
	if err != nil {
		return nil, err
	}
	return &parsed, nil
}

func requiredMetadataBool(row map[string]any, key, field string) (bool, error) {
	value, ok := row[key]
	if !ok || value == nil {
		return false, metadataError(uq.MetadataMapping, field+" is null or missing", nil)
	}
	if typed, ok := value.(bool); ok {
		return typed, nil
	}
	switch strings.ToLower(strings.TrimSpace(stringValue(value))) {
	case "0", "false", "f", "no", "n":
		return false, nil
	case "1", "true", "t", "yes", "y":
		return true, nil
	default:
		return false, metadataError(uq.MetadataMapping, field+" has an invalid boolean value", nil)
	}
}

func requiredMetadataNullable(row map[string]any, key string) (bool, error) {
	value, err := requiredMetadataString(row, key, "column nullable marker")
	if err != nil {
		return false, err
	}
	switch strings.ToUpper(strings.TrimSpace(value)) {
	case "YES":
		return true, nil
	case "NO":
		return false, nil
	default:
		return false, metadataError(uq.MetadataMapping, "column nullable marker is invalid", nil)
	}
}

func normalizeMetadataTableType(value string) (string, bool, error) {
	switch strings.ToUpper(strings.TrimSpace(value)) {
	case "BASE TABLE", "TABLE", "PARTITIONED TABLE", "FOREIGN", "FOREIGN TABLE":
		return "TABLE", true, nil
	case "VIEW", "MATERIALIZED VIEW":
		return "VIEW", true, nil
	case "SYSTEM VIEW", "LOCAL TEMPORARY", "GLOBAL TEMPORARY":
		return "", false, nil
	default:
		return "", false, metadataError(uq.MetadataMapping,
			fmt.Sprintf("unsupported table type %q", value), nil)
	}
}

func canonicalMetadataType(engine string, row map[string]any) (string, error) {
	dataType, err := requiredMetadataString(row, "data_type", "column type")
	if err != nil {
		return "", err
	}
	nativeType, err := requiredMetadataString(row, "native_type", "native column type")
	if err != nil {
		return "", err
	}
	base := strings.ToLower(strings.TrimSpace(dataType))
	native := strings.ToLower(strings.TrimSpace(nativeType))
	precision, err := optionalMetadataInt(row, "numeric_precision", "numeric precision")
	if err != nil {
		return "", err
	}
	scale, err := optionalMetadataInt(row, "numeric_scale", "numeric scale")
	if err != nil {
		return "", err
	}
	timePrecision, err := optionalMetadataInt(row, "datetime_precision", "datetime precision")
	if err != nil {
		return "", err
	}
	characterLength, err := optionalMetadataInt(row, "character_maximum_length", "character length")
	if err != nil {
		return "", err
	}
	decimal := func() (string, error) {
		if precision == nil && scale == nil {
			return "decimal", nil
		}
		if precision == nil || scale == nil || *precision <= 0 || *scale < 0 || *scale > *precision {
			return "", metadataError(uq.MetadataMapping, "decimal precision or scale is invalid", nil)
		}
		return fmt.Sprintf("decimal(%d,%d)", *precision, *scale), nil
	}
	timeType := func(name string) (string, error) {
		if timePrecision == nil {
			return name, nil
		}
		if *timePrecision < 0 || *timePrecision > 6 {
			return "", metadataError(uq.MetadataMapping, "time precision is invalid", nil)
		}
		return fmt.Sprintf("%s(%d)", name, *timePrecision), nil
	}
	sized := func(name string) (string, error) {
		if characterLength != nil {
			if *characterLength <= 0 {
				return "", metadataError(uq.MetadataMapping, fmt.Sprintf("%s length is invalid", name), nil)
			}
			return fmt.Sprintf("%s(%d)", name, *characterLength), nil
		}
		pattern := regexp.MustCompile("^" + regexp.QuoteMeta(name) + "\\(([0-9]+)\\)")
		if match := pattern.FindStringSubmatch(native); len(match) == 2 {
			return name + "(" + match[1] + ")", nil
		}
		if strings.HasPrefix(native, name+"(") {
			return "", metadataError(uq.MetadataMapping, fmt.Sprintf("%s length is invalid", name), nil)
		}
		return name, nil
	}
	if engine == EngineMySQL {
		switch base {
		case "bit":
			if native == "bit(1)" {
				return "boolean", nil
			}
			return "binary", nil
		case "tinyint":
			return "byte", nil
		case "smallint":
			return "short", nil
		case "int", "integer", "mediumint":
			return "integer", nil
		case "bigint":
			return "long", nil
		case "float":
			return "float", nil
		case "double", "real":
			return "double", nil
		case "decimal", "numeric":
			return decimal()
		case "date":
			return "date", nil
		case "time":
			return timeType("time")
		case "datetime":
			return timeType("timestamp")
		case "timestamp":
			return timeType("timestamp_tz")
		case "char":
			return sized("char")
		case "varchar":
			return sized("varchar")
		case "text":
			return "string", nil
		case "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob":
			return "binary", nil
		default:
			return nativeType, nil
		}
	}
	if base == "user-defined" || base == "domain" {
		base = native
	}
	switch base {
	case "boolean", "bool":
		return "boolean", nil
	case "smallint", "int2":
		return "short", nil
	case "integer", "int4":
		return "integer", nil
	case "bigint", "int8":
		return "long", nil
	case "real", "float4":
		return "float", nil
	case "double precision", "float8":
		return "double", nil
	case "numeric", "decimal":
		return decimal()
	case "date":
		return "date", nil
	case "time", "time without time zone":
		return timeType("time")
	case "timestamp", "timestamp without time zone":
		return timeType("timestamp")
	case "timestamp with time zone", "timestamptz":
		return timeType("timestamp_tz")
	case "character varying", "varchar":
		return sized("varchar")
	case "character", "bpchar":
		return sized("char")
	case "text":
		return "string", nil
	case "bytea":
		return "binary", nil
	default:
		return nativeType, nil
	}
}

func reflectBool(value any) bool {
	switch value.(type) {
	case bool:
		return true
	default:
		return false
	}
}

func stringValuePointer(value any) *string {
	if value == nil {
		return nil
	}
	text := stringValue(value)
	return &text
}

func isMySQLSystemSchema(name string) bool {
	return uq.IsSystemSchema(EngineMySQL, name)
}

func isPostgreSQLSystemSchema(name string) bool {
	return uq.IsSystemSchema(EnginePostgreSQL, name)
}

func escapeMySQLString(value string) string {
	return strings.ReplaceAll(strings.ReplaceAll(value, "\\", "\\\\"), "'", "''")
}

func parseMySQLGrants(lines []string) (map[string]bool, map[string]map[string]bool, map[string]map[string]bool, error) {
	global := make(map[string]bool)
	database := make(map[string]map[string]bool)
	revoked := make(map[string]map[string]bool)
	grantPattern := regexp.MustCompile(`(?is)^\s*GRANT\s+(.+?)\s+ON\s+(.+?)\s+TO\s+.+$`)
	revokePattern := regexp.MustCompile(`(?is)^\s*REVOKE\s+(.+?)\s+ON\s+(.+?)\s+FROM\s+.+$`)
	modelPrivileges := map[string]bool{"SELECT": true, "INSERT": true, "UPDATE": true, "DELETE": true, "CREATE": true}
	for _, line := range lines {
		match := grantPattern.FindStringSubmatch(line)
		isRevoke := false
		if match == nil {
			match = revokePattern.FindStringSubmatch(line)
			isRevoke = match != nil
		}
		if match == nil {
			continue
		}
		scope, name, ok, err := mysqlGrantScope(match[2])
		if err != nil {
			return nil, nil, nil, err
		}
		if !ok {
			continue
		}
		privileges := make(map[string]bool)
		normalized := strings.ToUpper(strings.TrimSpace(match[1]))
		if normalized == "ALL" || normalized == "ALL PRIVILEGES" {
			for privilege := range modelPrivileges {
				privileges[privilege] = true
			}
		} else {
			for _, token := range strings.Split(normalized, ",") {
				token = strings.TrimSpace(token)
				if modelPrivileges[token] {
					privileges[token] = true
				}
			}
		}
		if scope == "global" {
			for privilege := range privileges {
				if isRevoke {
					delete(global, privilege)
				} else {
					global[privilege] = true
				}
			}
			continue
		}
		if isRevoke {
			if revoked[name] == nil {
				revoked[name] = make(map[string]bool)
			}
			for privilege := range privileges {
				revoked[name][privilege] = true
			}
		} else {
			if database[name] == nil {
				database[name] = make(map[string]bool)
			}
			for privilege := range privileges {
				database[name][privilege] = true
			}
		}
	}
	return global, database, revoked, nil
}

func mysqlGrantScope(value string) (string, string, bool, error) {
	target := strings.TrimSpace(value)
	if target == "*.*" {
		return "global", "", true, nil
	}
	inQuote := false
	dot := -1
	for index := 0; index < len(target); index++ {
		switch target[index] {
		case '`':
			if inQuote && index+1 < len(target) && target[index+1] == '`' {
				index++
			} else {
				inQuote = !inQuote
			}
		case '.':
			if !inQuote {
				dot = index
			}
		}
		if dot >= 0 {
			break
		}
	}
	if dot < 0 || strings.TrimSpace(target[dot+1:]) != "*" {
		return "", "", false, nil
	}
	rawDatabase := strings.TrimSpace(target[:dot])
	quoted := strings.HasPrefix(rawDatabase, "`") && strings.HasSuffix(rawDatabase, "`")
	database := rawDatabase
	if quoted {
		database = strings.ReplaceAll(rawDatabase[1:len(rawDatabase)-1], "``", "`")
	}
	if database == "" {
		return "", "", false, metadataError(uq.MetadataMapping, "MySQL grant returned an empty database scope", nil)
	}
	if !quoted && (strings.Contains(database, "%") || strings.Contains(database, "_")) {
		return "", "", false, metadataError(uq.MetadataMapping, "MySQL wildcard database grant cannot be mapped safely", nil)
	}
	return "database", database, true, nil
}

func (p *Provider) requireCatalog(catalog string) error {
	if catalog != p.config.LogicalCatalog {
		return metadataError(uq.MetadataNotFound, fmt.Sprintf("catalog %q is not bound to provider %q", catalog, p.config.LogicalCatalog), nil)
	}
	return nil
}

func (p *Provider) requireSchemaScope(ctx context.Context, schema string) error {
	if p.config.Engine != EngineMySQL && p.config.Engine != EngineDoris {
		return nil
	}
	if p.config.Engine == EngineDoris && p.dorisInstance {
		return nil
	}
	configured := p.config.DefaultSchema
	if configured == "" {
		var err error
		configured, err = p.currentMySQLSchema(ctx)
		if err != nil {
			return err
		}
	}
	if schema != configured {
		return metadataError(uq.MetadataNotFound,
			fmt.Sprintf("schema %q is not bound to provider %q", schema, p.config.LogicalCatalog), nil)
	}
	return nil
}

func (p *Provider) currentMySQLSchema(ctx context.Context) (string, error) {
	rows, err := p.query(ctx, "SELECT DATABASE() AS schema_name WHERE DATABASE() IS NOT NULL")
	if err != nil {
		return "", err
	}
	if len(rows) == 0 || stringValue(rows[0]["schema_name"]) == "" {
		return "", metadataError(uq.MetadataInvalidConfig,
			"MySQL metadata provider requires a current database", nil)
	}
	return stringValue(rows[0]["schema_name"]), nil
}

func validateName(value, field string) error {
	if value == "" {
		return metadataError(uq.MetadataInvalidConfig, field+" must not be empty", nil)
	}
	for _, char := range value {
		if !(char == '_' || char == '-' || char == '$' || char == '.' || char >= '0' && char <= '9' || char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z') {
			return metadataError(uq.MetadataInvalidRequest, fmt.Sprintf("invalid %s %q", field, value), nil)
		}
	}
	return nil
}

func (p *Provider) classifyError(err error) error {
	if p.mysqlInstance || p.postgresqlDatabase {
		return classifyExpandedError(err)
	}
	return classifyError(err)
}

func (p *Provider) exposeClickHouseError(err error) error {
	if err == nil || p.config.Engine != EngineClickHouse {
		return err
	}
	var metadataErr *uq.MetadataError
	if errors.As(err, &metadataErr) && metadataErr.Cause != nil &&
		metadataErr.Msg == safeDatabaseErrorMessage(metadataErr.Class) {
		message := (&uq.MetadataError{Cause: metadataErr.Cause}).Error()
		return &uq.MetadataError{Class: metadataErr.Class, Msg: message, Cause: metadataErr.Cause}
	}
	return err
}

func classifyError(err error) error {
	var existing *uq.MetadataError
	if errors.As(err, &existing) {
		return existing
	}
	if errors.Is(err, context.Canceled) {
		return metadataError(uq.MetadataUnknown, safeDatabaseErrorMessage(uq.MetadataUnknown), err)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return metadataError(uq.MetadataTimeout, safeDatabaseErrorMessage(uq.MetadataTimeout), err)
	}
	var network net.Error
	if errors.As(err, &network) {
		class := uq.MetadataNetwork
		if network.Timeout() {
			class = uq.MetadataTimeout
		}
		return metadataError(class, safeDatabaseErrorMessage(class), err)
	}
	lower := strings.ToLower(err.Error())
	class := uq.MetadataUnknown
	switch {
	case strings.Contains(lower, "access denied"), strings.Contains(lower, "permission denied"),
		strings.Contains(lower, "not authorized"), strings.Contains(lower, "not enough privileges"),
		strings.Contains(lower, "insufficient privilege"), strings.Contains(lower, "command denied"):
		class = uq.MetadataPermission
	case strings.Contains(lower, "authentication"), strings.Contains(lower, "password authentication failed"):
		class = uq.MetadataAuthentication
	case strings.Contains(lower, "connection refused"), strings.Contains(lower, "connection reset"), strings.Contains(lower, "no such host"):
		class = uq.MetadataNetwork
	case strings.Contains(lower, "timeout"), strings.Contains(lower, "timed out"):
		class = uq.MetadataTimeout
	}
	return metadataError(class, safeDatabaseErrorMessage(class), err)
}

func classifyExpandedError(err error) error {
	var existing *uq.MetadataError
	if errors.As(err, &existing) {
		return existing
	}
	if number, _, ok := mysqlErrorDetails(err); ok {
		switch number {
		case 1045:
			return metadataError(uq.MetadataAuthentication, safeDatabaseErrorMessage(uq.MetadataAuthentication), err)
		case 1044, 1142, 1227:
			return metadataError(uq.MetadataPermission, safeDatabaseErrorMessage(uq.MetadataPermission), err)
		case 1049, 1146:
			return metadataError(uq.MetadataNotFound, safeDatabaseErrorMessage(uq.MetadataNotFound), err)
		}
	}
	if errors.Is(err, context.Canceled) {
		return metadataError(uq.MetadataUnknown, safeDatabaseErrorMessage(uq.MetadataUnknown), err)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return metadataError(uq.MetadataTimeout, safeDatabaseErrorMessage(uq.MetadataTimeout), err)
	}
	var network net.Error
	if errors.As(err, &network) {
		class := uq.MetadataNetwork
		if network.Timeout() {
			class = uq.MetadataTimeout
		}
		return metadataError(class, safeDatabaseErrorMessage(class), err)
	}
	lower := strings.ToLower(err.Error())
	class := uq.MetadataUnknown
	switch {
	case strings.Contains(lower, "access denied") &&
		(strings.Contains(lower, "for user") || strings.Contains(lower, "using password")):
		class = uq.MetadataAuthentication
	case strings.Contains(lower, "access denied"), strings.Contains(lower, "permission denied"),
		strings.Contains(lower, "command denied"), strings.Contains(lower, "insufficient privilege"),
		strings.Contains(lower, "not enough privilege"), strings.Contains(lower, "not authorized"):
		class = uq.MetadataPermission
	case strings.Contains(lower, "authentication"), strings.Contains(lower, "password authentication failed"):
		class = uq.MetadataAuthentication
	case strings.Contains(lower, "connection refused"), strings.Contains(lower, "connection reset"), strings.Contains(lower, "no such host"):
		class = uq.MetadataNetwork
	case strings.Contains(lower, "timeout"), strings.Contains(lower, "timed out"):
		class = uq.MetadataTimeout
	}
	return metadataError(class, safeDatabaseErrorMessage(class), err)
}

func safeDatabaseErrorMessage(class uq.MetadataErrorClass) string {
	return fmt.Sprintf("database metadata request failed (%s)", class)
}

func metadataError(class uq.MetadataErrorClass, message string, cause error) error {
	return &uq.MetadataError{Class: class, Msg: message, Cause: cause}
}

func stringValue(value any) string {
	switch typed := value.(type) {
	case nil:
		return ""
	case []byte:
		return string(typed)
	case string:
		return typed
	default:
		return fmt.Sprint(value)
	}
}

func intValue(value any) int {
	parsed, _ := strconv.Atoi(stringValue(value))
	return parsed
}

func boolValue(value any) bool {
	switch typed := value.(type) {
	case bool:
		return typed
	case int64:
		return typed != 0
	case int32:
		return typed != 0
	case uint8:
		return typed != 0
	}
	valueText := strings.ToLower(stringValue(value))
	return valueText == "true" || valueText == "yes" || valueText == "1"
}

func nullableValue(value any) bool {
	return strings.EqualFold(stringValue(value), "YES") || boolValue(value)
}

func firstValue(row map[string]any) any {
	for _, value := range row {
		return value
	}
	return nil
}

func isInternalDatabase(name string) bool {
	return uq.IsSystemSchema(EngineClickHouse, name)
}

func isInternalTable(name string) bool {
	return strings.HasPrefix(name, ".inner.") || strings.HasPrefix(name, ".inner_id.")
}

func quoteIdentifier(value string) string {
	value = strings.ReplaceAll(value, "\\", "\\\\")
	value = strings.ReplaceAll(value, "`", "\\`")
	return "`" + value + "`"
}

func mysqlIdentifier(value, field string) (string, error) {
	safe, err := metadataName(value, field)
	if err != nil {
		return "", err
	}
	return "`" + strings.ReplaceAll(safe, "`", "``") + "`", nil
}

func qualifiedName(schema, table string) string {
	return quoteIdentifier(schema) + "." + quoteIdentifier(table)
}

func boolPointer(value bool) *bool { return &value }

func distributedCapability(canCreate bool, clusters, engineGrant, remoteGrant *bool) *bool {
	switch {
	case !canCreate || clusters != nil && !*clusters || remoteGrant != nil && !*remoteGrant:
		return boolPointer(false)
	case clusters != nil && *clusters && engineGrant != nil && *engineGrant &&
		remoteGrant != nil && *remoteGrant:
		return boolPointer(true)
	default:
		return nil
	}
}

func clickHouseColumn(row map[string]any, ordinal int) uq.ColumnMetadata {
	tokens := keyTokens(stringValue(row["key"]))
	var defaultValue *string
	if value, ok := row["default"]; ok && value != nil {
		if nullable, isNullable := value.(*string); isNullable {
			if nullable != nil {
				text := *nullable
				defaultValue = &text
			}
		} else {
			text := stringValue(value)
			defaultValue = &text
		}
	}
	return uq.ColumnMetadata{
		Name: stringValue(row["field"]), DataType: stringValue(row["type"]),
		Nullable: nullableValue(row["null"]),
		Comment:  stringValue(row["comment"]), OrdinalPosition: ordinal,
		DefaultValue: defaultValue, PrimaryKey: tokens["PRI"],
		Properties: map[string]string{},
	}
}

func orderClickHouseColumnRows(rows, description []map[string]any) []map[string]any {
	positions := make(map[string]int, len(description))
	for index, row := range description {
		positions[stringValue(row["name"])] = index
	}
	ordered := append([]map[string]any(nil), rows...)
	sort.SliceStable(ordered, func(i, j int) bool {
		left, leftFound := positions[stringValue(ordered[i]["field"])]
		right, rightFound := positions[stringValue(ordered[j]["field"])]
		switch {
		case leftFound && rightFound:
			return left < right
		case leftFound:
			return true
		case rightFound:
			return false
		default:
			return false
		}
	})
	return ordered
}

func keyTokens(value string) map[string]bool {
	result := make(map[string]bool)
	for _, token := range strings.FieldsFunc(value, func(r rune) bool { return r == ',' || r == ' ' || r == '\t' || r == '\n' || r == '\r' }) {
		trimmed := strings.ToUpper(strings.TrimSpace(token))
		if trimmed != "" {
			result[trimmed] = true
		}
	}
	return result
}

func isOptionalMetadataFailure(err error) bool {
	var classified *uq.MetadataError
	if errors.As(err, &classified) {
		switch classified.Class {
		case uq.MetadataPermission, uq.MetadataNotFound, uq.MetadataInvalidRequest:
			return true
		case uq.MetadataNetwork, uq.MetadataTimeout, uq.MetadataUnavailable, uq.MetadataOverloaded:
			return false
		}
	}
	lower := strings.ToLower(err.Error())
	for _, fragment := range []string{
		"access denied", "not enough privileges", "syntax error", "unknown query", "doesn't exist",
		"does not exist", "not found",
	} {
		if strings.Contains(lower, fragment) {
			return true
		}
	}
	return false
}

func isNotFoundFailure(err error) bool {
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "doesn't exist") || strings.Contains(lower, "does not exist") ||
		strings.Contains(lower, "not found") ||
		strings.Contains(lower, "unknown database")
}

func extractTableComment(ddl string) (string, bool) {
	index, depth := 0, 0
	var candidate string
	found := false
	for index < len(ddl) {
		switch ddl[index] {
		case '\'', '"', '`':
			index = skipQuoted(ddl, index, ddl[index])
		case '-':
			if index+1 < len(ddl) && ddl[index+1] == '-' {
				index = skipLineComment(ddl, index+2)
			} else {
				index++
			}
		case '/':
			if index+1 < len(ddl) && ddl[index+1] == '*' {
				index = skipBlockComment(ddl, index+2)
			} else {
				index++
			}
		case '(':
			depth++
			index++
		case ')':
			if depth > 0 {
				depth--
			}
			index++
		default:
			if depth == 0 && tokenAt(ddl, index, "COMMENT") {
				start := skipWhitespaceAndComments(ddl, index+len("COMMENT"))
				if start < len(ddl) && ddl[start] == '\'' {
					candidate, index = parseSingleQuoted(ddl, start)
					found = true
				} else {
					index += len("COMMENT")
				}
			} else {
				index++
			}
		}
	}
	return candidate, found
}

func tokenAt(text string, index int, token string) bool {
	end := index + len(token)
	return end <= len(text) && strings.EqualFold(text[index:end], token) &&
		(index == 0 || !identifierByte(text[index-1])) &&
		(end == len(text) || !identifierByte(text[end]))
}

func identifierByte(value byte) bool {
	return value == '_' || value >= '0' && value <= '9' || value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z'
}

func skipQuoted(text string, start int, quote byte) int {
	for index := start + 1; index < len(text); {
		if text[index] == '\\' {
			index += 2
			continue
		}
		if text[index] == quote {
			if index+1 < len(text) && text[index+1] == quote {
				index += 2
				continue
			}
			return index + 1
		}
		index++
	}
	return len(text)
}

func skipLineComment(text string, start int) int {
	if end := strings.IndexByte(text[start:], '\n'); end >= 0 {
		return start + end + 1
	}
	return len(text)
}

func skipBlockComment(text string, start int) int {
	if end := strings.Index(text[start:], "*/"); end >= 0 {
		return start + end + 2
	}
	return len(text)
}

func skipWhitespaceAndComments(text string, start int) int {
	index := start
	for index < len(text) {
		for index < len(text) && (text[index] == ' ' || text[index] == '\t' || text[index] == '\n' || text[index] == '\r') {
			index++
		}
		if index+1 < len(text) && text[index:index+2] == "--" {
			index = skipLineComment(text, index+2)
		} else if index+1 < len(text) && text[index:index+2] == "/*" {
			index = skipBlockComment(text, index+2)
		} else {
			break
		}
	}
	return index
}

func parseSingleQuoted(text string, start int) (string, int) {
	var value strings.Builder
	for index := start + 1; index < len(text); {
		switch text[index] {
		case '\\':
			if index+1 >= len(text) {
				return value.String(), len(text)
			}
			escaped := text[index+1]
			switch escaped {
			case 'n':
				value.WriteByte('\n')
			case 'r':
				value.WriteByte('\r')
			case 't':
				value.WriteByte('\t')
			case '0':
				value.WriteByte(0)
			default:
				value.WriteByte(escaped)
			}
			index += 2
		case '\'':
			if index+1 < len(text) && text[index+1] == '\'' {
				value.WriteByte('\'')
				index += 2
			} else {
				return value.String(), index + 1
			}
		default:
			value.WriteByte(text[index])
			index++
		}
	}
	return value.String(), len(text)
}
