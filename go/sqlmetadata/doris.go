package sqlmetadata

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"unicode"

	uq "github.com/jiangxt2/unified-query/go/v2"
)

// ListDorisCatalogs returns native catalog names and types for the current identity.
func (p *Provider) ListDorisCatalogs(ctx context.Context) ([]uq.DorisCatalogMetadata, error) {
	rows, err := p.queryNativeDoris(ctx, "SHOW CATALOGS")
	if err != nil {
		return nil, err
	}
	catalogs := make([]uq.DorisCatalogMetadata, 0, len(rows))
	for _, row := range rows {
		name, err := requiredDorisRowString(row, "catalogname", "SHOW CATALOGS CatalogName")
		if err != nil {
			return nil, err
		}
		if _, err := validateDorisSegment(name, "catalog"); err != nil {
			return nil, err
		}
		typ, err := requiredDorisRowString(row, "type", "SHOW CATALOGS Type")
		if err != nil {
			return nil, err
		}
		catalogs = append(catalogs, uq.DorisCatalogMetadata{Name: name, CatalogType: typ})
	}
	sort.Slice(catalogs, func(i, j int) bool { return catalogs[i].Name < catalogs[j].Name })
	return catalogs, nil
}

// ListDorisDatabases returns visible databases under the given native catalog.
func (p *Provider) ListDorisDatabases(ctx context.Context, catalog string) ([]uq.SchemaMetadata, error) {
	quoted, err := quoteDorisSegment(catalog, "catalog")
	if err != nil {
		return nil, err
	}
	rows, err := p.queryNativeDoris(ctx, "SHOW DATABASES FROM "+quoted)
	if err != nil {
		return nil, err
	}
	databases := make([]uq.SchemaMetadata, 0, len(rows))
	for _, row := range rows {
		name, err := dorisDatabaseRowName(row)
		if err != nil {
			return nil, err
		}
		if _, err := validateDorisSegment(name, "database"); err != nil {
			return nil, err
		}
		databases = append(databases, uq.SchemaMetadata{Catalog: catalog, Name: name})
	}
	sort.Slice(databases, func(i, j int) bool { return databases[i].Name < databases[j].Name })
	return databases, nil
}

// ListDorisTables returns the visible references in one native catalog and database.
func (p *Provider) ListDorisTables(ctx context.Context, catalog, database string) ([]uq.DorisTableReference, error) {
	quotedCatalog, err := quoteDorisSegment(catalog, "catalog")
	if err != nil {
		return nil, err
	}
	quotedDatabase, err := quoteDorisSegment(database, "database")
	if err != nil {
		return nil, err
	}
	relation := quotedCatalog + "." + quotedDatabase
	rows, err := p.queryNativeDoris(ctx, "SHOW TABLES FROM "+relation)
	if err != nil {
		return nil, err
	}
	tables := make([]uq.DorisTableReference, 0, len(rows))
	for _, row := range rows {
		name, err := dorisTableRowName(row, "SHOW TABLES")
		if err != nil {
			return nil, err
		}
		quotedName, err := quoteDorisSegment(name, "table")
		if err != nil {
			return nil, err
		}
		tables = append(tables, uq.DorisTableReference{
			Catalog: catalog, Database: database, Name: name, QualifiedName: relation + "." + quotedName,
		})
	}
	sort.Slice(tables, func(i, j int) bool { return tables[i].Name < tables[j].Name })
	return tables, nil
}

// FindDorisTables matches literal names within one native catalog, optionally one database.
func (p *Provider) FindDorisTables(
	ctx context.Context, catalog, table string, options uq.DorisTableLookupOptions,
) (uq.DorisTableLookup, error) {
	if _, err := validateDorisSegment(table, "table"); err != nil {
		return uq.DorisTableLookup{}, err
	}
	if options.MaxResults < 0 {
		return uq.DorisTableLookup{}, metadataError(uq.MetadataInvalidRequest, "MaxResults must be nonnegative", nil)
	}
	databases := []uq.SchemaMetadata{{Name: options.Database}}
	if options.Database == "" {
		var err error
		databases, err = p.ListDorisDatabases(ctx, catalog)
		if err != nil {
			return uq.DorisTableLookup{}, err
		}
	}

	result := uq.DorisTableLookup{Matches: make([]uq.DorisTableReference, 0)}
	for _, database := range databases {
		candidates, err := p.ListDorisTables(ctx, catalog, database.Name)
		if err != nil {
			return uq.DorisTableLookup{}, err
		}
		for _, candidate := range candidates {
			if candidate.Name != table {
				continue
			}
			if options.MaxResults > 0 && len(result.Matches) == options.MaxResults {
				result.Truncated = true
				return result, nil
			}
			result.Matches = append(result.Matches, candidate)
		}
	}
	return result, nil
}

func (p *Provider) queryNativeDoris(ctx context.Context, query string) ([]map[string]any, error) {
	if p.config.Engine != EngineDoris {
		return nil, metadataError(uq.MetadataUnavailable, "native Doris metadata requires a Doris provider", nil)
	}
	return p.query(ctx, query)
}

func validateDorisSegment(value, field string) (string, error) {
	if value == "" {
		return "", metadataError(uq.MetadataInvalidRequest, field+" must not be empty", nil)
	}
	for _, char := range value {
		if unicode.IsControl(char) {
			return "", metadataError(uq.MetadataInvalidRequest,
				fmt.Sprintf("invalid control character in Doris %s", field), nil)
		}
	}
	return value, nil
}

func quoteDorisSegment(value, field string) (string, error) {
	validated, err := validateDorisSegment(value, field)
	if err != nil {
		return "", err
	}
	return "`" + strings.ReplaceAll(validated, "`", "``") + "`", nil
}

func dorisDatabaseName(database string) (string, error) {
	quotedDatabase, err := quoteDorisSegment(database, "database")
	if err != nil {
		return "", err
	}
	return "`internal`." + quotedDatabase, nil
}

func dorisQualifiedName(database, table string) (string, error) {
	qualifiedDatabase, err := dorisDatabaseName(database)
	if err != nil {
		return "", err
	}
	quotedTable, err := quoteDorisSegment(table, "table")
	if err != nil {
		return "", err
	}
	return qualifiedDatabase + "." + quotedTable, nil
}

func (p *Provider) listDorisSchemas(
	ctx context.Context,
	catalog string,
	includeSystem bool,
) ([]uq.SchemaMetadata, error) {
	rows, err := p.query(ctx, "SHOW DATABASES FROM `internal`")
	if err != nil {
		return nil, err
	}
	result := make([]uq.SchemaMetadata, 0, len(rows))
	for _, row := range rows {
		name, err := dorisDatabaseRowName(row)
		if err != nil {
			return nil, err
		}
		if _, err := validateDorisSegment(name, "database"); err != nil {
			return nil, err
		}
		if !includeSystem && isDorisSystemSchema(name) {
			continue
		}
		result = append(result, uq.SchemaMetadata{Catalog: catalog, Name: name})
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}

// Doris 3.x documents these databases as built-in system databases.
func isDorisSystemSchema(name string) bool {
	return uq.IsSystemSchema(EngineDoris, name)
}

func dorisDatabaseRowName(row map[string]any) (string, error) {
	for _, key := range []string{"database", "database_name", "name"} {
		if value, ok := row[key]; ok {
			return requiredDorisString(value, "SHOW DATABASES name")
		}
	}
	if len(row) == 1 {
		for _, value := range row {
			return requiredDorisString(value, "SHOW DATABASES name")
		}
	}
	return "", metadataError(uq.MetadataMapping, "SHOW DATABASES name is missing or empty", nil)
}

func (p *Provider) listDorisTables(
	ctx context.Context,
	catalog, schema string,
) ([]uq.TableMetadata, error) {
	tables, err := p.rawDorisTables(ctx, catalog, schema)
	if err != nil {
		return nil, err
	}
	for index := range tables {
		comment, err := p.dorisTableComment(ctx, tables[index])
		if err != nil {
			return nil, err
		}
		tables[index].Comment = comment
	}
	return tables, nil
}

func (p *Provider) rawDorisTables(
	ctx context.Context,
	catalog, schema string,
) ([]uq.TableMetadata, error) {
	safeSchema, err := validateDorisSegment(schema, "database")
	if err != nil {
		return nil, err
	}
	qualifiedDatabase, err := dorisDatabaseName(safeSchema)
	if err != nil {
		return nil, err
	}
	rows, err := p.query(ctx, "SHOW FULL TABLES FROM "+qualifiedDatabase)
	if err != nil {
		return nil, err
	}
	result := make([]uq.TableMetadata, 0, len(rows))
	for _, row := range rows {
		name, err := dorisTableRowName(row, "SHOW FULL TABLES")
		if err != nil {
			return nil, err
		}
		if _, err := validateDorisSegment(name, "table"); err != nil {
			return nil, err
		}
		nativeType, err := requiredDorisRowString(row, "table_type", "SHOW FULL TABLES Table_type")
		if err != nil {
			return nil, err
		}
		table := uq.TableMetadata{
			Catalog: catalog, Schema: safeSchema, Name: name, Type: nativeType,
		}
		table.Properties = map[string]string{"dorisNativeTableType": nativeType}
		if strings.EqualFold(nativeType, "BASE TABLE") {
			table.Type = "TABLE"
		} else {
			table.Type = strings.ToUpper(nativeType)
		}
		table.StorageFormat = optionalDorisRowString(row, "storage_format")
		if value := optionalDorisRowString(row, "inverted_index_storage_format"); value != "" {
			table.Properties["dorisInvertedIndexStorageFormat"] = value
		}
		result = append(result, table)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}

func dorisTableRowName(row map[string]any, operation string) (string, error) {
	for key, value := range row {
		if strings.HasPrefix(key, "tables_in_") {
			return requiredDorisString(value, operation+" name")
		}
	}
	if value, ok := row["table"]; ok {
		return requiredDorisString(value, operation+" name")
	}
	return "", metadataError(uq.MetadataMapping, operation+" name is missing or empty", nil)
}

func (p *Provider) loadDorisTable(
	ctx context.Context,
	catalog, schema, table string,
) (*uq.TableMetadata, error) {
	if err := p.requireCatalog(catalog); err != nil {
		return nil, err
	}
	safeSchema, err := validateDorisSegment(schema, "database")
	if err != nil {
		return nil, err
	}
	safeTable, err := validateDorisSegment(table, "table")
	if err != nil {
		return nil, err
	}
	tables, err := p.rawDorisTables(ctx, catalog, safeSchema)
	if err != nil {
		return nil, err
	}
	var result *uq.TableMetadata
	for index := range tables {
		if tables[index].Name == safeTable {
			copyValue := tables[index]
			result = &copyValue
			break
		}
	}
	if result == nil {
		return nil, metadataError(uq.MetadataNotFound,
			fmt.Sprintf("table %q does not exist in schema %q", safeTable, safeSchema), nil)
	}
	qualifiedName, err := dorisQualifiedName(safeSchema, safeTable)
	if err != nil {
		return nil, err
	}
	rows, err := p.query(ctx, "SHOW FULL COLUMNS FROM "+qualifiedName)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, metadataError(uq.MetadataMapping,
			fmt.Sprintf("SHOW FULL COLUMNS returned no columns for %q", safeSchema+"."+safeTable), nil)
	}
	columns := make([]uq.ColumnMetadata, 0, len(rows))
	for index, row := range rows {
		column, err := dorisColumn(row, index+1)
		if err != nil {
			return nil, err
		}
		columns = append(columns, column)
	}
	comment, err := p.dorisTableComment(ctx, *result)
	if err != nil {
		return nil, err
	}
	result.Comment = comment
	result.Columns = columns
	return result, nil
}

func dorisColumn(row map[string]any, ordinal int) (uq.ColumnMetadata, error) {
	name, err := requiredDorisRowString(row, "field", "SHOW FULL COLUMNS Field")
	if err != nil {
		return uq.ColumnMetadata{}, err
	}
	if _, err := validateDorisSegment(name, "column"); err != nil {
		return uq.ColumnMetadata{}, err
	}
	nativeType, err := requiredDorisRowString(row, "type", "SHOW FULL COLUMNS Type")
	if err != nil {
		return uq.ColumnMetadata{}, err
	}
	nullableText, err := requiredDorisRowString(row, "null", "SHOW FULL COLUMNS Null")
	if err != nil {
		return uq.ColumnMetadata{}, err
	}
	var nullable bool
	switch strings.ToUpper(nullableText) {
	case "YES":
		nullable = true
	case "NO":
		nullable = false
	default:
		return uq.ColumnMetadata{}, metadataError(uq.MetadataMapping,
			fmt.Sprintf("unsupported Doris nullable value %q for column %q", nullableText, name), nil)
	}
	var defaultValue *string
	if value, ok := row["default"]; ok && value != nil {
		text := stringValue(value)
		defaultValue = &text
	}
	properties := map[string]string{"dorisNativeType": nativeType}
	if value := optionalDorisRowString(row, "key"); value != "" {
		properties["dorisColumnKey"] = value
	}
	if value := optionalDorisRowString(row, "extra"); value != "" {
		properties["extra"] = value
	}
	return uq.ColumnMetadata{
		Name: name, DataType: normalizeDorisType(nativeType), Nullable: nullable,
		Comment: optionalDorisRowString(row, "comment"), OrdinalPosition: ordinal,
		DefaultValue: defaultValue, Properties: properties,
	}, nil
}

func (p *Provider) dorisTableComment(ctx context.Context, table uq.TableMetadata) (string, error) {
	isView := strings.EqualFold(table.Type, "VIEW")
	operation := "TABLE"
	column := "create table"
	if isView {
		operation = "VIEW"
		column = "create view"
	}
	qualifiedName, err := dorisQualifiedName(table.Schema, table.Name)
	if err != nil {
		return "", err
	}
	rows, err := p.query(ctx, "SHOW CREATE "+operation+" "+qualifiedName)
	if err != nil {
		if isView && isDorisViewCommentPermissionError(err) {
			return "", nil
		}
		return "", err
	}
	if len(rows) != 1 {
		return "", metadataError(uq.MetadataMapping,
			fmt.Sprintf("SHOW CREATE %s returned %d rows; expected exactly one", operation, len(rows)), nil)
	}
	ddl, err := requiredDorisRowString(rows[0], column, "SHOW CREATE "+operation+" "+column)
	if err != nil {
		return "", err
	}
	comment, _ := extractTableComment(ddl)
	return comment, nil
}

func requiredDorisRowString(row map[string]any, key, field string) (string, error) {
	value, ok := row[key]
	if !ok {
		return "", metadataError(uq.MetadataMapping, field+" is missing or empty", nil)
	}
	return requiredDorisString(value, field)
}

func requiredDorisString(value any, field string) (string, error) {
	if value == nil || stringValue(value) == "" {
		return "", metadataError(uq.MetadataMapping, field+" is missing or empty", nil)
	}
	return stringValue(value), nil
}

func optionalDorisRowString(row map[string]any, key string) string {
	value, ok := row[key]
	if !ok || value == nil {
		return ""
	}
	return stringValue(value)
}

func normalizeDorisType(value string) string {
	text := strings.TrimSpace(value)
	lower := strings.ToLower(text)
	if lower == "boolean" || lower == "tinyint(1)" {
		return "boolean"
	}
	base, parameters, hasParameters := dorisTypeParts(lower)
	switch base {
	case "tinyint":
		return "byte"
	case "smallint":
		return "short"
	case "int", "integer":
		return "integer"
	case "bigint":
		return "long"
	case "float", "double":
		if !hasParameters {
			return base
		}
	case "decimal", "decimalv3":
		parts := strings.Split(parameters, ",")
		if hasParameters && len(parts) == 2 {
			return "decimal(" + strings.TrimSpace(parts[0]) + "," + strings.TrimSpace(parts[1]) + ")"
		}
	case "date":
		if !hasParameters {
			return "date"
		}
	case "datetime", "datetimev2":
		if !hasParameters {
			return "timestamp(0)"
		}
		if strings.TrimSpace(parameters) != "" {
			return "timestamp(" + strings.TrimSpace(parameters) + ")"
		}
	case "char", "varchar":
		if hasParameters && strings.TrimSpace(parameters) != "" {
			return base + "(" + strings.TrimSpace(parameters) + ")"
		}
	case "string", "text":
		if !hasParameters {
			return "string"
		}
	}
	return text
}

func dorisTypeParts(value string) (string, string, bool) {
	open := strings.IndexByte(value, '(')
	if open < 0 || !strings.HasSuffix(value, ")") {
		return value, "", false
	}
	return strings.TrimSpace(value[:open]), value[open+1 : len(value)-1], true
}

func (p *Provider) listDorisDatabasePrivileges(
	ctx context.Context,
	catalog string,
) ([]uq.DatabasePrivilegeMetadata, error) {
	schemas, err := p.listDorisSchemas(ctx, catalog, false)
	if err != nil {
		return nil, err
	}
	rows, err := p.query(ctx, "SHOW GRANTS")
	if err != nil {
		return nil, err
	}
	if len(rows) != 1 {
		return nil, metadataError(uq.MetadataMapping,
			fmt.Sprintf("SHOW GRANTS returned %d rows; expected exactly one", len(rows)), nil)
	}
	databases := make([]string, 0, len(schemas))
	for _, schema := range schemas {
		databases = append(databases, schema.Name)
	}
	return dorisDatabasePrivileges(catalog, databases, rows[0])
}

func dorisDatabasePrivileges(
	catalog string,
	databases []string,
	row map[string]any,
) ([]uq.DatabasePrivilegeMetadata, error) {
	globalText, err := dorisGrantText(row, "globalprivs")
	if err != nil {
		return nil, err
	}
	global, err := dorisPrivilegeTokens(globalText, "GlobalPrivs")
	if err != nil {
		return nil, err
	}
	catalogText, err := dorisGrantText(row, "catalogprivs")
	if err != nil {
		return nil, err
	}
	catalogGrants, err := dorisScopedPrivileges(catalogText, "CatalogPrivs")
	if err != nil {
		return nil, err
	}
	databaseText, err := dorisGrantText(row, "databaseprivs")
	if err != nil {
		return nil, err
	}
	databaseGrants, err := dorisScopedPrivileges(databaseText, "DatabasePrivs")
	if err != nil {
		return nil, err
	}
	internal := make(map[string]bool)
	for scope, privileges := range catalogGrants {
		if strings.EqualFold(scope, "internal") {
			mergePrivileges(internal, privileges)
		}
	}
	globalSelect := global["SELECT_PRIV"] || global["ADMIN_PRIV"]
	globalLoad := global["LOAD_PRIV"] || global["ADMIN_PRIV"]
	sort.Strings(databases)
	result := make([]uq.DatabasePrivilegeMetadata, 0, len(databases))
	for _, database := range databases {
		scoped := databaseGrants["internal."+database]
		canSelect := globalSelect || internal["SELECT_PRIV"] || scoped["SELECT_PRIV"]
		canLoad := globalLoad || internal["LOAD_PRIV"] || scoped["LOAD_PRIV"]
		result = append(result, uq.DatabasePrivilegeMetadata{
			Catalog: catalog, Name: database,
			CanSelect: boolPointer(canSelect), CanInsert: boolPointer(canLoad),
			CanUpdate: boolPointer(canSelect && canLoad), CanDelete: boolPointer(canLoad),
			CanCreateTable: nil, CanCreateDistributedTable: nil,
		})
	}
	return result, nil
}

func dorisGrantText(row map[string]any, key string) (string, error) {
	value, ok := row[key]
	if !ok {
		return "", metadataError(uq.MetadataMapping,
			fmt.Sprintf("SHOW GRANTS is missing required column %q", key), nil)
	}
	if value == nil {
		return "", nil
	}
	text := strings.TrimSpace(stringValue(value))
	if text == "" || strings.EqualFold(text, "NULL") {
		return "", nil
	}
	return text, nil
}

func dorisPrivilegeTokens(value, field string) (map[string]bool, error) {
	result := make(map[string]bool)
	if value == "" {
		return result, nil
	}
	for _, token := range strings.Split(value, ",") {
		normalized := strings.ToUpper(strings.TrimSpace(token))
		if normalized == "" {
			return nil, metadataError(uq.MetadataMapping,
				fmt.Sprintf("malformed %s privilege token", field), nil)
		}
		result[normalized] = true
	}
	return result, nil
}

func dorisScopedPrivileges(value, field string) (map[string]map[string]bool, error) {
	result := make(map[string]map[string]bool)
	if value == "" {
		return result, nil
	}
	for _, entry := range strings.Split(value, ";") {
		separator := strings.LastIndex(entry, ": ")
		if separator <= 0 || separator+2 >= len(entry) {
			return nil, metadataError(uq.MetadataMapping,
				fmt.Sprintf("malformed %s scope entry", field), nil)
		}
		scope := strings.TrimSpace(entry[:separator])
		if scope == "" {
			return nil, metadataError(uq.MetadataMapping,
				fmt.Sprintf("malformed %s scope entry", field), nil)
		}
		privileges, err := dorisPrivilegeTokens(entry[separator+2:], field)
		if err != nil {
			return nil, err
		}
		if result[scope] == nil {
			result[scope] = make(map[string]bool)
		}
		mergePrivileges(result[scope], privileges)
	}
	return result, nil
}

func mergePrivileges(target, source map[string]bool) {
	for privilege := range source {
		target[privilege] = true
	}
}

func classifyDorisError(err error) error {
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
	return classifyError(err)
}

func isDorisViewCommentPermissionError(err error) bool {
	wireError, ok := mysqlWireErrorDetails(err)
	if !ok {
		return false
	}
	return (wireError.number == 1142 && wireError.state == "42000") ||
		(wireError.number == 1105 && wireError.state == "HY000" &&
			strings.HasPrefix(wireError.message, "errCode = 2, detailMessage = SHOW CREATE TABLE command denied to user '"))
}

type mysqlWireError struct {
	number  uint64
	state   string
	message string
}

func mysqlErrorDetails(err error) (uint64, string, bool) {
	wireError, ok := mysqlWireErrorDetails(err)
	return wireError.number, wireError.state, ok
}

func mysqlWireErrorDetails(err error) (mysqlWireError, bool) {
	for current := err; current != nil; current = errors.Unwrap(current) {
		value := reflect.ValueOf(current)
		if value.Kind() == reflect.Pointer {
			if value.IsNil() {
				continue
			}
			value = value.Elem()
		}
		if value.Kind() != reflect.Struct || value.Type().Name() != "MySQLError" ||
			value.Type().PkgPath() != "github.com/go-sql-driver/mysql" {
			continue
		}
		number := value.FieldByName("Number")
		state := value.FieldByName("SQLState")
		if !number.IsValid() || !state.IsValid() || state.Kind() != reflect.Array {
			return mysqlWireError{}, false
		}
		numberValue, ok := unsignedReflectValue(number)
		if !ok || state.Type().Elem().Kind() != reflect.Uint8 {
			return mysqlWireError{}, false
		}
		bytes := make([]byte, state.Len())
		for index := 0; index < state.Len(); index++ {
			bytes[index] = byte(state.Index(index).Uint())
		}
		details := mysqlWireError{number: numberValue, state: string(bytes)}
		if message := value.FieldByName("Message"); message.Kind() == reflect.String {
			details.message = message.String()
		}
		return details, true
	}
	return mysqlWireError{}, false
}

func unsignedReflectValue(value reflect.Value) (uint64, bool) {
	switch value.Kind() {
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return value.Uint(), true
	default:
		return 0, false
	}
}
