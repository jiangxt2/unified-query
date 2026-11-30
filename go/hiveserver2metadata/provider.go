// Package hiveserver2metadata implements predefined HiveServer2 metadata operations.
package hiveserver2metadata

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/beltran/gohive/hiveserver"

	uq "github.com/jiangxt2/unified-query/go/v2"
)

const fetchSize int64 = 1024

type cliClient interface {
	OpenSession(context.Context, *hiveserver.TOpenSessionReq) (*hiveserver.TOpenSessionResp, error)
	CloseSession(context.Context, *hiveserver.TCloseSessionReq) (*hiveserver.TCloseSessionResp, error)
	GetSchemas(context.Context, *hiveserver.TGetSchemasReq) (*hiveserver.TGetSchemasResp, error)
	GetTables(context.Context, *hiveserver.TGetTablesReq) (*hiveserver.TGetTablesResp, error)
	GetColumns(context.Context, *hiveserver.TGetColumnsReq) (*hiveserver.TGetColumnsResp, error)
	GetResultSetMetadata(context.Context, *hiveserver.TGetResultSetMetadataReq) (*hiveserver.TGetResultSetMetadataResp, error)
	FetchResults(context.Context, *hiveserver.TFetchResultsReq) (*hiveserver.TFetchResultsResp, error)
	CloseOperation(context.Context, *hiveserver.TCloseOperationReq) (*hiveserver.TCloseOperationResp, error)
}

type clientFactory func(context.Context, normalizedConfig) (cliClient, thrift.TTransport, error)

type Provider struct {
	catalog       string
	config        normalizedConfig
	dial          clientFactory
	closed        atomic.Bool
	operationMu   sync.Mutex
	nextOperation uint64
	operations    map[uint64]context.CancelFunc
}

func New(config uq.DirectMetadataConfig, logicalCatalog string) (*Provider, error) {
	return newProvider(config, logicalCatalog, dialClient)
}

func newProvider(config uq.DirectMetadataConfig, logicalCatalog string, dial clientFactory) (*Provider, error) {
	if config.Engine.Canonical() != uq.EngineHive {
		return nil, invalidConfig("HiveServer2 provider requires the hive engine", nil)
	}
	if strings.TrimSpace(logicalCatalog) == "" {
		return nil, invalidConfig("logical Hive catalog must not be empty", nil)
	}
	normalized, err := normalizeConfig(config)
	if err != nil {
		return nil, err
	}
	return &Provider{
		catalog: logicalCatalog, config: normalized, dial: dial,
		operations: make(map[uint64]context.CancelFunc),
	}, nil
}

func (p *Provider) Source() uq.MetadataSource { return uq.MetadataSourceJDBC }
func (p *Provider) Engine() string            { return string(uq.EngineHive) }

func (p *Provider) ListCatalogs(context.Context) ([]uq.CatalogMetadata, error) {
	if p.closed.Load() {
		return nil, unavailable("HiveServer2 metadata provider is closed", nil)
	}
	return []uq.CatalogMetadata{{
		Name:     p.catalog,
		Type:     "RELATIONAL",
		Provider: string(uq.EngineHive),
		Properties: map[string]string{
			"engine":            string(uq.EngineHive),
			"database":          p.config.database,
			"metadataTransport": "hiveserver2",
		},
	}}, nil
}

func (p *Provider) ListSchemas(
	ctx context.Context,
	catalog string,
	includeSystemSchemas ...bool,
) ([]uq.SchemaMetadata, error) {
	includeSystem, err := uq.ResolveIncludeSystemSchemas(includeSystemSchemas...)
	if err != nil {
		return nil, err
	}
	if err := p.requireCatalog(catalog); err != nil {
		return nil, err
	}
	rows, err := p.run(ctx, "GetSchemas", func(
		ctx context.Context, client cliClient, session *hiveserver.TSessionHandle,
	) (*hiveserver.TOperationHandle, *hiveserver.TStatus, error) {
		request := hiveserver.NewTGetSchemasReq()
		request.SessionHandle = session
		request.SchemaName = hiveserver.TPatternOrIdentifierPtr("%")
		response, callErr := client.GetSchemas(ctx, request)
		if response == nil {
			return nil, nil, callErr
		}
		return response.OperationHandle, response.Status, callErr
	})
	if err != nil {
		return nil, err
	}
	names := make(map[string]struct{})
	for _, row := range rows {
		name, rowErr := requiredString(row, "TABLE_SCHEM", "schema name")
		if rowErr != nil {
			return nil, rowErr
		}
		names[name] = struct{}{}
	}
	sortedNames := make([]string, 0, len(names))
	for name := range names {
		sortedNames = append(sortedNames, name)
	}
	sort.Strings(sortedNames)
	result := make([]uq.SchemaMetadata, 0, len(sortedNames))
	for _, name := range sortedNames {
		if !includeSystem && isHiveSystemSchema(name) {
			continue
		}
		result = append(result, uq.SchemaMetadata{Catalog: p.catalog, Name: name})
	}
	return result, nil
}

func (p *Provider) ListTables(
	ctx context.Context, catalog, schema string,
) ([]uq.TableMetadata, error) {
	if err := p.requireCatalog(catalog); err != nil {
		return nil, err
	}
	safeSchema, err := validateIdentifier(schema, "schema")
	if err != nil {
		return nil, err
	}
	if err := p.requireSchema(ctx, safeSchema); err != nil {
		return nil, err
	}
	rows, err := p.getTables(ctx, safeSchema, "%")
	if err != nil {
		return nil, err
	}
	result := make([]uq.TableMetadata, 0, len(rows))
	for _, row := range rows {
		actualSchema, rowErr := requiredString(row, "TABLE_SCHEM", "table schema")
		if rowErr != nil {
			return nil, rowErr
		}
		if actualSchema != safeSchema {
			continue
		}
		table, rowErr := p.mapTable(row)
		if rowErr != nil {
			return nil, rowErr
		}
		result = append(result, table)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}

func (p *Provider) LoadTable(
	ctx context.Context, catalog, schema, table string,
) (*uq.TableMetadata, error) {
	if err := p.requireCatalog(catalog); err != nil {
		return nil, err
	}
	safeSchema, err := validateIdentifier(schema, "schema")
	if err != nil {
		return nil, err
	}
	safeTable, err := validateIdentifier(table, "table")
	if err != nil {
		return nil, err
	}
	if err := p.requireSchema(ctx, safeSchema); err != nil {
		return nil, err
	}
	tableRows, err := p.getTables(ctx, safeSchema, safeTable)
	if err != nil {
		return nil, err
	}
	var mapped *uq.TableMetadata
	for _, row := range tableRows {
		actualSchema, rowErr := requiredString(row, "TABLE_SCHEM", "table schema")
		if rowErr != nil {
			return nil, rowErr
		}
		actualTable, rowErr := requiredString(row, "TABLE_NAME", "table name")
		if rowErr != nil {
			return nil, rowErr
		}
		if actualSchema != safeSchema || actualTable != safeTable {
			continue
		}
		value, rowErr := p.mapTable(row)
		if rowErr != nil {
			return nil, rowErr
		}
		if mapped != nil {
			return nil, mapping(fmt.Sprintf("duplicate Hive table metadata for %q", safeSchema+"."+safeTable), nil)
		}
		mapped = &value
	}
	if mapped == nil {
		return nil, &uq.MetadataError{Class: uq.MetadataNotFound,
			Msg: fmt.Sprintf("Hive table %q does not exist", safeSchema+"."+safeTable)}
	}
	columns, err := p.getColumns(ctx, safeSchema, safeTable)
	if err != nil {
		return nil, err
	}
	mapped.Columns = columns
	return mapped, nil
}

func (p *Provider) ListColumns(
	ctx context.Context, catalog, schema, table string,
) ([]uq.ColumnMetadata, error) {
	loaded, err := p.LoadTable(ctx, catalog, schema, table)
	if err != nil {
		return nil, err
	}
	return loaded.Columns, nil
}

func (p *Provider) ListPartitions(
	context.Context, string, string, string, int,
) ([]uq.PartitionMetadata, error) {
	return nil, &uq.MetadataError{Class: uq.MetadataUnavailable,
		Msg: "HiveServer2 metadata does not expose table partitions"}
}

func (p *Provider) GetCatalogProperties(
	_ context.Context, catalog string,
) (map[string]string, error) {
	if err := p.requireCatalog(catalog); err != nil {
		return nil, err
	}
	return map[string]string{
		"engine":            string(uq.EngineHive),
		"database":          p.config.database,
		"metadataTransport": "hiveserver2",
	}, nil
}

func (p *Provider) ListDatabasePrivileges(
	ctx context.Context, catalog string,
) ([]uq.DatabasePrivilegeMetadata, error) {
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

// Hive 4 documents sys and information_schema as optional system schemas.
func isHiveSystemSchema(name string) bool {
	return uq.IsSystemSchema(string(uq.EngineHive), name)
}

func (p *Provider) Close() error {
	p.closed.Store(true)
	p.operationMu.Lock()
	cancels := make([]context.CancelFunc, 0, len(p.operations))
	for id, cancel := range p.operations {
		cancels = append(cancels, cancel)
		delete(p.operations, id)
	}
	p.operationMu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	return nil
}

func (p *Provider) beginOperation(ctx context.Context) (context.Context, func(), error) {
	if p.closed.Load() {
		return nil, nil, unavailable("HiveServer2 metadata provider is closed", nil)
	}
	operationCtx, cancel := p.operationContext(ctx)
	p.operationMu.Lock()
	defer p.operationMu.Unlock()
	if p.closed.Load() {
		cancel()
		return nil, nil, unavailable("HiveServer2 metadata provider is closed", nil)
	}
	p.nextOperation++
	id := p.nextOperation
	p.operations[id] = cancel
	return operationCtx, func() {
		p.operationMu.Lock()
		delete(p.operations, id)
		p.operationMu.Unlock()
		cancel()
	}, nil
}

func (p *Provider) requireSchema(ctx context.Context, schema string) error {
	rows, err := p.run(ctx, "GetSchemas", func(
		ctx context.Context, client cliClient, session *hiveserver.TSessionHandle,
	) (*hiveserver.TOperationHandle, *hiveserver.TStatus, error) {
		request := hiveserver.NewTGetSchemasReq()
		request.SessionHandle = session
		request.SchemaName = hiveserver.TPatternOrIdentifierPtr(
			hiveserver.TPatternOrIdentifier(escapePattern(schema)))
		response, callErr := client.GetSchemas(ctx, request)
		if response == nil {
			return nil, nil, callErr
		}
		return response.OperationHandle, response.Status, callErr
	})
	if err != nil {
		return err
	}
	for _, row := range rows {
		name, rowErr := requiredString(row, "TABLE_SCHEM", "schema name")
		if rowErr != nil {
			return rowErr
		}
		if name == schema {
			return nil
		}
	}
	return &uq.MetadataError{Class: uq.MetadataNotFound,
		Msg: fmt.Sprintf("Hive schema %q does not exist", schema)}
}

func (p *Provider) getTables(
	ctx context.Context, schema, tablePattern string,
) ([]map[string]any, error) {
	return p.run(ctx, "GetTables", func(
		ctx context.Context, client cliClient, session *hiveserver.TSessionHandle,
	) (*hiveserver.TOperationHandle, *hiveserver.TStatus, error) {
		request := hiveserver.NewTGetTablesReq()
		request.SessionHandle = session
		request.SchemaName = hiveserver.TPatternOrIdentifierPtr(
			hiveserver.TPatternOrIdentifier(escapePattern(schema)))
		request.TableName = hiveserver.TPatternOrIdentifierPtr(
			hiveserver.TPatternOrIdentifier(escapePattern(tablePattern)))
		response, callErr := client.GetTables(ctx, request)
		if response == nil {
			return nil, nil, callErr
		}
		return response.OperationHandle, response.Status, callErr
	})
}

func (p *Provider) getColumns(
	ctx context.Context, schema, table string,
) ([]uq.ColumnMetadata, error) {
	rows, err := p.run(ctx, "GetColumns", func(
		ctx context.Context, client cliClient, session *hiveserver.TSessionHandle,
	) (*hiveserver.TOperationHandle, *hiveserver.TStatus, error) {
		request := hiveserver.NewTGetColumnsReq()
		request.SessionHandle = session
		request.SchemaName = hiveserver.TPatternOrIdentifierPtr(
			hiveserver.TPatternOrIdentifier(escapePattern(schema)))
		request.TableName = hiveserver.TPatternOrIdentifierPtr(
			hiveserver.TPatternOrIdentifier(escapePattern(table)))
		request.ColumnName = hiveserver.TPatternOrIdentifierPtr("%")
		response, callErr := client.GetColumns(ctx, request)
		if response == nil {
			return nil, nil, callErr
		}
		return response.OperationHandle, response.Status, callErr
	})
	if err != nil {
		return nil, err
	}
	result := make([]uq.ColumnMetadata, 0, len(rows))
	ordinals := make(map[int]struct{})
	for _, row := range rows {
		actualSchema, rowErr := requiredString(row, "TABLE_SCHEM", "column schema")
		if rowErr != nil {
			return nil, rowErr
		}
		actualTable, rowErr := requiredString(row, "TABLE_NAME", "column table")
		if rowErr != nil {
			return nil, rowErr
		}
		if actualSchema != schema || actualTable != table {
			continue
		}
		ordinal, rowErr := requiredInt(row, "ORDINAL_POSITION", "column ordinal")
		if rowErr != nil {
			return nil, rowErr
		}
		if ordinal <= 0 {
			return nil, mapping(fmt.Sprintf("invalid Hive ordinal %d", ordinal), nil)
		}
		if _, duplicate := ordinals[ordinal]; duplicate {
			return nil, mapping(fmt.Sprintf("duplicate Hive ordinal %d", ordinal), nil)
		}
		ordinals[ordinal] = struct{}{}
		nullableValue, nullableKnown, rowErr := optionalInt(row, "NULLABLE", "column nullable")
		if rowErr != nil {
			return nil, rowErr
		}
		nullable := !nullableKnown
		properties := map[string]string(nil)
		switch {
		case !nullableKnown:
			properties = map[string]string{"hiveNullable": "unknown"}
		case nullableValue == 0:
		case nullableValue == 1:
			nullable = true
		case nullableValue == 2:
			nullable = true
			properties = map[string]string{"hiveNullable": "unknown"}
		default:
			return nil, mapping(fmt.Sprintf("invalid Hive nullable value %d", nullableValue), nil)
		}
		name, rowErr := requiredString(row, "COLUMN_NAME", "column name")
		if rowErr != nil {
			return nil, rowErr
		}
		dataType, rowErr := requiredString(row, "TYPE_NAME", "column type")
		if rowErr != nil {
			return nil, rowErr
		}
		dataType, rowErr = columnDataType(row, schema, table, dataType)
		if rowErr != nil {
			return nil, rowErr
		}
		comment, rowErr := optionalString(row, "REMARKS")
		if rowErr != nil {
			return nil, rowErr
		}
		result = append(result, uq.ColumnMetadata{
			Name: name, DataType: dataType, Nullable: nullable,
			Comment: comment, OrdinalPosition: ordinal,
			Properties: properties,
		})
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].OrdinalPosition == result[j].OrdinalPosition {
			return result[i].Name < result[j].Name
		}
		return result[i].OrdinalPosition < result[j].OrdinalPosition
	})
	return result, nil
}

type startOperation func(
	context.Context, cliClient, *hiveserver.TSessionHandle,
) (*hiveserver.TOperationHandle, *hiveserver.TStatus, error)

func (p *Provider) run(
	ctx context.Context, operationName string, start startOperation,
) ([]map[string]any, error) {
	if p.closed.Load() {
		return nil, unavailable("HiveServer2 metadata provider is closed", nil)
	}
	operationCtx, stopOperation, err := p.beginOperation(ctx)
	if err != nil {
		return nil, err
	}
	defer stopOperation()
	client, transport, err := p.dial(operationCtx, p.config)
	if err != nil {
		return nil, classifyOperationError(operationCtx, err)
	}
	var closeOnce sync.Once
	closeTransport := func() { closeOnce.Do(func() { _ = transport.Close() }) }
	stopCancellation := closeOnCancellation(operationCtx, closeTransport)
	defer stopCancellation()
	defer closeTransport()

	openRequest := hiveserver.NewTOpenSessionReq()
	openRequest.ClientProtocol = hiveserver.TProtocolVersion_HIVE_CLI_SERVICE_PROTOCOL_V6
	openRequest.Username = &p.config.username
	openRequest.Password = &p.config.password
	openRequest.Configuration = map[string]string{"use:database": p.config.database}
	openResponse, err := client.OpenSession(operationCtx, openRequest)
	if openResponse != nil && openResponse.SessionHandle != nil {
		defer p.closeSession(client, openResponse.SessionHandle)
	}
	if err != nil {
		return nil, classifyOpenSessionError(operationCtx, err)
	}
	if openResponse == nil {
		return nil, mapping("HiveServer2 OpenSession returned no response", nil)
	}
	if err := openSessionStatusError(openResponse.Status); err != nil {
		return nil, err
	}
	if openResponse.SessionHandle == nil {
		return nil, mapping("HiveServer2 OpenSession returned no session handle", nil)
	}
	session := openResponse.SessionHandle

	operation, status, err := start(operationCtx, client, session)
	if operation != nil {
		defer p.closeOperation(client, operation)
	}
	if err != nil {
		return nil, classifyOperationError(operationCtx, err)
	}
	if err := operationStatusError(operationName, status); err != nil {
		return nil, err
	}
	if operation == nil {
		return nil, mapping("HiveServer2 metadata operation returned no handle", nil)
	}
	metadataRequest := hiveserver.NewTGetResultSetMetadataReq()
	metadataRequest.OperationHandle = operation
	metadataResponse, err := client.GetResultSetMetadata(operationCtx, metadataRequest)
	if err != nil {
		return nil, classifyOperationError(operationCtx, err)
	}
	if metadataResponse == nil {
		return nil, mapping("HiveServer2 metadata operation returned no result schema response", nil)
	}
	if err := operationStatusError(operationName, metadataResponse.Status); err != nil {
		return nil, err
	}
	labels, err := resultLabels(operationName, metadataResponse.Schema)
	if err != nil {
		return nil, err
	}

	rows := make([]map[string]any, 0)
	pollDelay := 10 * time.Millisecond
	for {
		fetchRequest := hiveserver.NewTFetchResultsReq()
		fetchRequest.OperationHandle = operation
		fetchRequest.Orientation = hiveserver.TFetchOrientation_FETCH_NEXT
		fetchRequest.MaxRows = fetchSize
		fetchResponse, fetchErr := client.FetchResults(operationCtx, fetchRequest)
		if fetchErr != nil {
			return nil, classifyOperationError(operationCtx, fetchErr)
		}
		if fetchResponse == nil {
			return nil, mapping("HiveServer2 FetchResults returned no response", nil)
		}
		if fetchResponse.Status != nil &&
			fetchResponse.Status.StatusCode == hiveserver.TStatusCode_STILL_EXECUTING_STATUS {
			if err := waitContext(operationCtx, pollDelay); err != nil {
				return nil, classifyOperationError(operationCtx, err)
			}
			pollDelay = nextPollDelay(pollDelay)
			continue
		}
		if err := operationStatusError(operationName, fetchResponse.Status); err != nil {
			return nil, err
		}
		batch, err := decodeRows(fetchResponse.Results, labels)
		if err != nil {
			return nil, err
		}
		rows = append(rows, batch...)
		// Hive 3.1.3 can leave hasMoreRows false on a non-empty batch. Hive JDBC
		// also ignores that flag and fetches until the server returns no rows.
		if len(batch) == 0 && !fetchResponse.GetHasMoreRows() {
			break
		}
		if len(batch) == 0 {
			if err := waitContext(operationCtx, pollDelay); err != nil {
				return nil, classifyOperationError(operationCtx, err)
			}
			pollDelay = nextPollDelay(pollDelay)
		} else {
			pollDelay = 10 * time.Millisecond
		}
	}
	return rows, nil
}

func (p *Provider) operationContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if p.config.operationTimeout <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, p.config.operationTimeout)
}

func (p *Provider) closeOperation(client cliClient, handle *hiveserver.TOperationHandle) {
	ctx, cancel := context.WithTimeout(context.Background(), p.config.cleanupTimeout())
	defer cancel()
	request := hiveserver.NewTCloseOperationReq()
	request.OperationHandle = handle
	_, _ = client.CloseOperation(ctx, request)
}

func (p *Provider) closeSession(client cliClient, handle *hiveserver.TSessionHandle) {
	ctx, cancel := context.WithTimeout(context.Background(), p.config.cleanupTimeout())
	defer cancel()
	request := hiveserver.NewTCloseSessionReq()
	request.SessionHandle = handle
	_, _ = client.CloseSession(ctx, request)
}

func (p *Provider) mapTable(row map[string]any) (uq.TableMetadata, error) {
	schema, err := requiredString(row, "TABLE_SCHEM", "table schema")
	if err != nil {
		return uq.TableMetadata{}, err
	}
	name, err := requiredString(row, "TABLE_NAME", "table name")
	if err != nil {
		return uq.TableMetadata{}, err
	}
	tableType, err := requiredString(row, "TABLE_TYPE", "table type")
	if err != nil {
		return uq.TableMetadata{}, err
	}
	comment, err := optionalString(row, "REMARKS")
	if err != nil {
		return uq.TableMetadata{}, err
	}
	return uq.TableMetadata{
		Catalog: p.catalog, Schema: schema, Name: name,
		Type: tableType, Comment: comment,
	}, nil
}

func (p *Provider) requireCatalog(catalog string) error {
	if catalog != p.catalog {
		return &uq.MetadataError{Class: uq.MetadataNotFound,
			Msg: fmt.Sprintf("catalog %q is not bound to HiveServer2 provider %q", catalog, p.catalog)}
	}
	return nil
}

func statusError(operation string, status *hiveserver.TStatus) error {
	if status == nil {
		return mapping("HiveServer2 "+operation+" returned no TStatus", nil)
	}
	switch status.StatusCode {
	case hiveserver.TStatusCode_SUCCESS_STATUS, hiveserver.TStatusCode_SUCCESS_WITH_INFO_STATUS:
		return nil
	case hiveserver.TStatusCode_INVALID_HANDLE_STATUS:
		return mapping("HiveServer2 "+operation+" returned INVALID_HANDLE_STATUS", nil)
	case hiveserver.TStatusCode_ERROR_STATUS:
		// Remote exception class-name markers remain fail closed until a real
		// Hive 3.1.3 IT proves that a specific marker is stable.
		return &uq.MetadataError{Class: uq.MetadataUnknown,
			Msg: "HiveServer2 " + operation + " failed"}
	default:
		return mapping(fmt.Sprintf("HiveServer2 %s returned invalid TStatus %s", operation, status.StatusCode), nil)
	}
}

func openSessionStatusError(status *hiveserver.TStatus) error {
	err := statusError("OpenSession", status)
	if err == nil {
		return nil
	}
	var classified *uq.MetadataError
	if errors.As(err, &classified) && classified.Class == uq.MetadataUnknown &&
		isOpenSessionAuthenticationStatus(status) {
		return &uq.MetadataError{
			Class: uq.MetadataAuthentication, Msg: "HiveServer2 authentication failed", Cause: classified.Cause,
		}
	}
	return err
}

func operationStatusError(operation string, status *hiveserver.TStatus) error {
	err := statusError(operation, status)
	if err == nil || operation != "GetColumns" || status == nil ||
		status.StatusCode != hiveserver.TStatusCode_ERROR_STATUS || !isSqlStandardPermission(status) {
		return err
	}
	var classified *uq.MetadataError
	if errors.As(err, &classified) {
		return &uq.MetadataError{
			Class: uq.MetadataPermission, Msg: "HiveServer2 metadata permission denied", Cause: classified.Cause,
		}
	}
	return err
}

func isSqlStandardPermission(status *hiveserver.TStatus) bool {
	return statusHasRemoteException(status,
		"org.apache.hadoop.hive.ql.security.authorization.plugin.HiveAccessControlException")
}

func isOpenSessionAuthenticationStatus(status *hiveserver.TStatus) bool {
	for _, className := range []string{
		"javax.security.sasl.SaslException",
		"javax.security.auth.login.LoginException",
		"org.apache.hive.service.auth.AuthenticationException",
	} {
		if statusHasRemoteException(status, className) {
			return true
		}
	}
	return status != nil && strings.Contains(status.GetErrorMessage(), "Error validating the login")
}

func statusHasRemoteException(status *hiveserver.TStatus, className string) bool {
	if status == nil {
		return false
	}
	marker := "*" + className + ":"
	for _, message := range status.InfoMessages {
		if strings.HasPrefix(strings.TrimSpace(message), marker) {
			return true
		}
	}
	return false
}

func resultLabels(operation string, schema *hiveserver.TTableSchema) ([]string, error) {
	if schema == nil || schema.Columns == nil {
		return nil, mapping("HiveServer2 metadata result has no result schema", nil)
	}
	labels := make([]string, len(schema.Columns))
	seen := make(map[string]struct{}, len(schema.Columns))
	for index, column := range schema.Columns {
		if column == nil || strings.TrimSpace(column.ColumnName) == "" {
			return nil, mapping("HiveServer2 metadata result has an invalid column label", nil)
		}
		label := strings.ToUpper(strings.TrimSpace(column.ColumnName))
		if _, duplicate := seen[label]; duplicate {
			return nil, mapping("HiveServer2 metadata result has duplicate column "+label, nil)
		}
		seen[label] = struct{}{}
		labels[index] = label
	}
	required := map[string][]string{
		"GetSchemas": {"TABLE_SCHEM"},
		"GetTables":  {"TABLE_SCHEM", "TABLE_NAME", "TABLE_TYPE"},
		"GetColumns": {"TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME", "TYPE_NAME",
			"NULLABLE", "ORDINAL_POSITION"},
	}[operation]
	for _, label := range required {
		if _, exists := seen[label]; !exists {
			return nil, mapping("HiveServer2 metadata result is missing required column "+label, nil)
		}
	}
	return labels, nil
}

func requiredString(row map[string]any, label, field string) (string, error) {
	value, exists := row[label]
	if !exists || value == nil {
		return "", mapping("Hive metadata "+field+" is null or missing", nil)
	}
	text, ok := value.(string)
	if !ok || text == "" {
		return "", mapping("Hive metadata "+field+" is empty or not a string", nil)
	}
	return text, nil
}

func optionalString(row map[string]any, label string) (string, error) {
	value, exists := row[label]
	if !exists || value == nil {
		return "", nil
	}
	text, ok := value.(string)
	if !ok {
		return "", mapping("Hive metadata optional column "+label+" is not a string", nil)
	}
	return text, nil
}

func requiredInt(row map[string]any, label, field string) (int, error) {
	value, exists := row[label]
	if !exists || value == nil {
		return 0, mapping("Hive metadata "+field+" is null or missing", nil)
	}
	switch typed := value.(type) {
	case int32:
		return int(typed), nil
	case int64:
		return int(typed), nil
	case int:
		return typed, nil
	default:
		return 0, mapping("Hive metadata "+field+" is not an integer", nil)
	}
}

func optionalInt(row map[string]any, label, field string) (int, bool, error) {
	value, exists := row[label]
	if !exists {
		return 0, false, mapping("Hive metadata "+field+" is missing", nil)
	}
	if value == nil {
		return 0, false, nil
	}
	parsed, err := requiredInt(row, label, field)
	return parsed, true, err
}

func columnDataType(row map[string]any, schema, table, typeName string) (string, error) {
	if !strings.EqualFold(typeName, "DECIMAL") || strings.Contains(typeName, "(") {
		return typeName, nil
	}
	precision, hasPrecision, err := optionalQualifierInt(row, "COLUMN_SIZE", "decimal precision")
	if err != nil {
		return "", err
	}
	scale, hasScale, err := optionalQualifierInt(row, "DECIMAL_DIGITS", "decimal scale")
	if err != nil {
		return "", err
	}
	if !hasPrecision && !hasScale {
		return "", mapping(fmt.Sprintf(
			"invalid Hive decimal qualifiers for %q: precision and scale are missing",
			schema+"."+table), nil)
	}
	if !hasPrecision || !hasScale || precision <= 0 || scale < 0 || scale > precision {
		return "", mapping(fmt.Sprintf(
			"invalid Hive decimal qualifiers for %q: precision=%d, scale=%d",
			schema+"."+table, precision, scale), nil)
	}
	return fmt.Sprintf("%s(%d,%d)", typeName, precision, scale), nil
}

func optionalQualifierInt(row map[string]any, label, field string) (int, bool, error) {
	value, exists := row[label]
	if !exists || value == nil {
		return 0, false, nil
	}
	parsed, err := requiredInt(row, label, field)
	return parsed, true, err
}

func validateIdentifier(value, field string) (string, error) {
	if value == "" {
		return "", &uq.MetadataError{Class: uq.MetadataInvalidRequest,
			Msg: fmt.Sprintf("invalid %s %q", field, value)}
	}
	for _, char := range value {
		valid := char == '_' || char == '-' || char == '$' || char == '.' ||
			char >= 'A' && char <= 'Z' || char >= 'a' && char <= 'z' ||
			char >= '0' && char <= '9'
		if !valid {
			return "", &uq.MetadataError{Class: uq.MetadataInvalidRequest,
				Msg: fmt.Sprintf("invalid %s %q", field, value)}
		}
	}
	return value, nil
}

func escapePattern(value string) string {
	if value == "%" {
		return value
	}
	return strings.NewReplacer(
		"\\", "\\\\", "%", "\\%", "_", "\\_", ".", "\\.", "$", "\\$",
		"^", "\\^", "{", "\\{", "[", "\\[", "(", "\\(", "|", "\\|",
		")", "\\)", "*", "\\*", "+", "\\+", "?", "\\?",
	).Replace(value)
}

func waitContext(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func nextPollDelay(current time.Duration) time.Duration {
	const maximum = 500 * time.Millisecond
	if current >= maximum/2 {
		return maximum
	}
	return current * 2
}

func closeOnCancellation(ctx context.Context, closeTransport func()) func() {
	stopped := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			closeTransport()
		case <-stopped:
		}
	}()
	return func() { close(stopped) }
}

func classifyError(err error) error {
	if err == nil {
		return nil
	}
	var classified *uq.MetadataError
	if errors.As(err, &classified) {
		return classified
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return &uq.MetadataError{Class: uq.MetadataTimeout, Msg: "HiveServer2 metadata request timed out", Cause: err}
	}
	if errors.Is(err, context.Canceled) {
		return &uq.MetadataError{Class: uq.MetadataUnknown, Msg: "HiveServer2 metadata request was canceled", Cause: err}
	}
	if errors.Is(err, net.ErrClosed) {
		return &uq.MetadataError{Class: uq.MetadataUnknown, Msg: "HiveServer2 transport was closed", Cause: err}
	}
	var network net.Error
	if errors.As(err, &network) {
		class := uq.MetadataNetwork
		if network.Timeout() {
			class = uq.MetadataTimeout
		}
		return &uq.MetadataError{Class: class,
			Msg: fmt.Sprintf("HiveServer2 metadata request failed (%s)", class), Cause: err}
	}
	var transport thrift.TTransportException
	if errors.As(err, &transport) {
		switch transport.TypeId() {
		case thrift.TIMED_OUT:
			return &uq.MetadataError{Class: uq.MetadataTimeout, Msg: "HiveServer2 transport timed out", Cause: err}
		case thrift.NOT_OPEN, thrift.END_OF_FILE:
			return &uq.MetadataError{Class: uq.MetadataNetwork, Msg: "HiveServer2 transport connection failed", Cause: err}
		default:
			return &uq.MetadataError{Class: uq.MetadataUnknown, Msg: "HiveServer2 transport failed", Cause: err}
		}
	}
	if errors.Is(err, io.EOF) {
		return &uq.MetadataError{Class: uq.MetadataNetwork, Msg: "HiveServer2 transport reached EOF", Cause: err}
	}
	return &uq.MetadataError{Class: uq.MetadataUnknown,
		Msg: "HiveServer2 metadata request failed", Cause: err}
}

func classifyOperationError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if contextErr := ctx.Err(); contextErr != nil {
		return classifyError(contextErr)
	}
	return classifyError(err)
}

func classifyOpenSessionError(ctx context.Context, err error) error {
	classified := classifyOperationError(ctx, err)
	if ctx.Err() == nil && openSessionAuthenticationMessage(err) {
		return &uq.MetadataError{Class: uq.MetadataAuthentication, Msg: "HiveServer2 authentication failed", Cause: err}
	}
	return classified
}

func openSessionAuthenticationMessage(err error) bool {
	for current := err; current != nil; current = errors.Unwrap(current) {
		message := current.Error()
		if strings.Contains(message, "Error validating the login") ||
			strings.Contains(message, "SASL(-13): authentication failure") {
			return true
		}
	}
	return false
}

func mapping(message string, cause error) error {
	return &uq.MetadataError{Class: uq.MetadataMapping, Msg: message, Cause: cause}
}

func invalidConfig(message string, cause error) error {
	return &uq.MetadataError{Class: uq.MetadataInvalidConfig, Msg: message, Cause: cause}
}

func unavailable(message string, cause error) error {
	return &uq.MetadataError{Class: uq.MetadataUnavailable, Msg: message, Cause: cause}
}
