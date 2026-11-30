package hiveserver2metadata

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/beltran/gohive/hiveserver"

	uq "github.com/jiangxt2/unified-query/go/v2"
)

type trackingTransport struct {
	thrift.TTransport
	closes int
}

func (t *trackingTransport) Close() error {
	t.closes++
	return t.TTransport.Close()
}

type fakeClient struct {
	active            string
	labels            map[string][]string
	batches           map[string][]*hiveserver.TRowSet
	batchIndex        int
	hasMoreRows       map[string][]bool
	statusByOperation map[string]*hiveserver.TStatus
	fetchStatus       *hiveserver.TStatus
	fetchErr          error
	blockOpen         bool
	blockFetch        bool
	fetchStarted      chan struct{}
	fetchStartOnce    sync.Once
	openStatus        *hiveserver.TStatus
	openRequests      []*hiveserver.TOpenSessionReq
	schemaRequests    []*hiveserver.TGetSchemasReq
	tableRequests     []*hiveserver.TGetTablesReq
	columnRequests    []*hiveserver.TGetColumnsReq
	fetchRequests     []*hiveserver.TFetchResultsReq
	closedOperations  int
	closedSessions    int
	metadataRequests  int
	operationHandle   *hiveserver.TOperationHandle
	sessionHandle     *hiveserver.TSessionHandle
}

func newFakeClient() *fakeClient {
	return &fakeClient{
		labels:            make(map[string][]string),
		batches:           make(map[string][]*hiveserver.TRowSet),
		hasMoreRows:       make(map[string][]bool),
		statusByOperation: make(map[string]*hiveserver.TStatus),
		operationHandle:   &hiveserver.TOperationHandle{},
		sessionHandle:     &hiveserver.TSessionHandle{},
	}
}

func (c *fakeClient) status(operation string) *hiveserver.TStatus {
	if status := c.statusByOperation[operation]; status != nil {
		return status
	}
	return successStatus()
}

func (c *fakeClient) activate(operation string) {
	c.active = operation
	c.batchIndex = 0
}

func (c *fakeClient) OpenSession(
	ctx context.Context, request *hiveserver.TOpenSessionReq,
) (*hiveserver.TOpenSessionResp, error) {
	c.openRequests = append(c.openRequests, request)
	if c.blockOpen {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	status := c.openStatus
	if status == nil {
		status = successStatus()
	}
	return &hiveserver.TOpenSessionResp{
		Status: status, SessionHandle: c.sessionHandle,
		ServerProtocolVersion: hiveserver.TProtocolVersion_HIVE_CLI_SERVICE_PROTOCOL_V6,
	}, nil
}

func (c *fakeClient) CloseSession(
	context.Context, *hiveserver.TCloseSessionReq,
) (*hiveserver.TCloseSessionResp, error) {
	c.closedSessions++
	return &hiveserver.TCloseSessionResp{Status: successStatus()}, nil
}

func (c *fakeClient) GetSchemas(
	_ context.Context, request *hiveserver.TGetSchemasReq,
) (*hiveserver.TGetSchemasResp, error) {
	c.activate("GetSchemas")
	c.schemaRequests = append(c.schemaRequests, request)
	return &hiveserver.TGetSchemasResp{Status: c.status(c.active), OperationHandle: c.operationHandle}, nil
}

func (c *fakeClient) GetTables(
	_ context.Context, request *hiveserver.TGetTablesReq,
) (*hiveserver.TGetTablesResp, error) {
	c.activate("GetTables")
	c.tableRequests = append(c.tableRequests, request)
	return &hiveserver.TGetTablesResp{Status: c.status(c.active), OperationHandle: c.operationHandle}, nil
}

func (c *fakeClient) GetColumns(
	_ context.Context, request *hiveserver.TGetColumnsReq,
) (*hiveserver.TGetColumnsResp, error) {
	c.activate("GetColumns")
	c.columnRequests = append(c.columnRequests, request)
	return &hiveserver.TGetColumnsResp{Status: c.status(c.active), OperationHandle: c.operationHandle}, nil
}

func (c *fakeClient) GetResultSetMetadata(
	context.Context, *hiveserver.TGetResultSetMetadataReq,
) (*hiveserver.TGetResultSetMetadataResp, error) {
	c.metadataRequests++
	columns := make([]*hiveserver.TColumnDesc, len(c.labels[c.active]))
	for index, label := range c.labels[c.active] {
		columns[index] = &hiveserver.TColumnDesc{ColumnName: label, Position: int32(index)}
	}
	return &hiveserver.TGetResultSetMetadataResp{
		Status: successStatus(), Schema: &hiveserver.TTableSchema{Columns: columns},
	}, nil
}

func (c *fakeClient) FetchResults(
	ctx context.Context, request *hiveserver.TFetchResultsReq,
) (*hiveserver.TFetchResultsResp, error) {
	c.fetchRequests = append(c.fetchRequests, request)
	if c.blockFetch {
		c.fetchStartOnce.Do(func() { close(c.fetchStarted) })
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if c.fetchErr != nil {
		return nil, c.fetchErr
	}
	operationBatches := c.batches[c.active]
	if c.batchIndex >= len(operationBatches) {
		columns := make([]*hiveserver.TColumn, len(c.labels[c.active]))
		for index := range columns {
			// Hive 3.1.3 emits one zero padding byte for an empty terminal
			// column, even though there are no values to mark as null.
			columns[index] = stringColumn([]string{}, 0)
		}
		more := false
		return &hiveserver.TFetchResultsResp{
			Status: successStatus(), HasMoreRows: &more, Results: columnarRows(columns...),
		}, nil
	}
	rowSet := operationBatches[c.batchIndex]
	c.batchIndex++
	more := c.batchIndex < len(operationBatches)
	if overrides := c.hasMoreRows[c.active]; c.batchIndex <= len(overrides) {
		more = overrides[c.batchIndex-1]
	}
	status := successStatus()
	if c.fetchStatus != nil && c.active == "GetColumns" {
		status = c.fetchStatus
	}
	return &hiveserver.TFetchResultsResp{
		Status: status, HasMoreRows: &more, Results: rowSet,
	}, nil
}

func TestEmptyColumnAcceptsOnlyHive313ZeroNullBitmapPadding(t *testing.T) {
	values, err := applyNulls([]string{}, []byte{0})
	if err != nil || len(values) != 0 {
		t.Fatalf("valid Hive 3.1.3 empty-column padding was rejected: %#v %v", values, err)
	}
	_, err = applyNulls([]string{}, []byte{1})
	var metadataErr *uq.MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataMapping {
		t.Fatalf("non-zero empty-column padding was accepted: %v", err)
	}
}

func TestColumnAcceptsHive313ExactByteBoundaryNullBitmapPadding(t *testing.T) {
	values, err := applyNulls(
		[]string{"0", "1", "2", "3", "4", "5", "6", "placeholder"},
		[]byte{0x80, 0},
	)
	if err != nil || len(values) != 8 || values[7] != nil {
		t.Fatalf("valid Hive 3.1.3 byte-boundary padding was rejected: %#v %v", values, err)
	}
	_, err = applyNulls(make([]string, 8), []byte{0x80, 1})
	var metadataErr *uq.MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataMapping {
		t.Fatalf("non-zero byte-boundary padding was accepted: %v", err)
	}
}

func TestOpenSessionStatusClassificationPreservesMalformedStatus(t *testing.T) {
	assertClass := func(status *hiveserver.TStatus, expected uq.MetadataErrorClass) {
		t.Helper()
		err := openSessionStatusError(status)
		var metadataErr *uq.MetadataError
		if !errors.As(err, &metadataErr) || metadataErr.Class != expected {
			t.Fatalf("expected %s, got %v", expected, err)
		}
	}
	assertClass(nil, uq.MetadataMapping)
	assertClass(&hiveserver.TStatus{
		StatusCode: hiveserver.TStatusCode_INVALID_HANDLE_STATUS,
	}, uq.MetadataMapping)
	message := "invalid credentials"
	assertClass(&hiveserver.TStatus{
		StatusCode:   hiveserver.TStatusCode_ERROR_STATUS,
		ErrorMessage: &message,
	}, uq.MetadataUnknown)
	assertClass(&hiveserver.TStatus{
		StatusCode:   hiveserver.TStatusCode_ERROR_STATUS,
		ErrorMessage: &message,
		InfoMessages: []string{
			"*org.apache.hive.service.auth.AuthenticationException:invalid credentials:1:0",
		},
	}, uq.MetadataAuthentication)
}

func (c *fakeClient) CloseOperation(
	context.Context, *hiveserver.TCloseOperationReq,
) (*hiveserver.TCloseOperationResp, error) {
	c.closedOperations++
	return &hiveserver.TCloseOperationResp{Status: successStatus()}, nil
}

type fakeFactory struct {
	client     *fakeClient
	transports []*trackingTransport
	configs    []normalizedConfig
}

func (f *fakeFactory) dial(
	_ context.Context, config normalizedConfig,
) (cliClient, thrift.TTransport, error) {
	transport := &trackingTransport{TTransport: thrift.NewTMemoryBufferLen(32)}
	f.transports = append(f.transports, transport)
	f.configs = append(f.configs, config)
	return f.client, transport, nil
}

func successStatus() *hiveserver.TStatus {
	return &hiveserver.TStatus{StatusCode: hiveserver.TStatusCode_SUCCESS_STATUS}
}

func errorStatus(message string) *hiveserver.TStatus {
	sqlState := "42000"
	return &hiveserver.TStatus{
		StatusCode:   hiveserver.TStatusCode_ERROR_STATUS,
		ErrorMessage: &message,
		SqlState:     &sqlState,
	}
}

func remotePermissionStatus(message string) *hiveserver.TStatus {
	return &hiveserver.TStatus{
		StatusCode:   hiveserver.TStatusCode_ERROR_STATUS,
		ErrorMessage: &message,
		InfoMessages: []string{
			"*org.apache.hadoop.hive.ql.security.authorization.plugin.HiveAccessControlException:" +
				message + ":1:0",
		},
	}
}

func columnarRows(columns ...*hiveserver.TColumn) *hiveserver.TRowSet {
	return &hiveserver.TRowSet{Columns: columns, Rows: []*hiveserver.TRow{}}
}

func stringColumn(values []string, nulls ...byte) *hiveserver.TColumn {
	return &hiveserver.TColumn{StringVal: &hiveserver.TStringColumn{Values: values, Nulls: nulls}}
}

func int32Column(values []int32, nulls ...byte) *hiveserver.TColumn {
	return &hiveserver.TColumn{I32Val: &hiveserver.TI32Column{Values: values, Nulls: nulls}}
}

func configureStandardResults(client *fakeClient) {
	client.labels["GetSchemas"] = []string{"table_cat", "table_schem"}
	client.batches["GetSchemas"] = []*hiveserver.TRowSet{columnarRows(
		stringColumn([]string{"", ""}), stringColumn([]string{"db_one", "default"}),
	)}
	client.labels["GetTables"] = []string{
		"table_cat", "table_schem", "table_name", "table_type", "remarks",
	}
	client.batches["GetTables"] = []*hiveserver.TRowSet{columnarRows(
		stringColumn([]string{""}), stringColumn([]string{"db_one"}),
		stringColumn([]string{"items_2026"}), stringColumn([]string{"MANAGED_TABLE"}),
		stringColumn([]string{"items table"}),
	)}
	client.labels["GetColumns"] = []string{
		"table_cat", "table_schem", "table_name", "column_name", "type_name",
		"nullable", "ordinal_position", "remarks", "column_def",
	}
	client.batches["GetColumns"] = []*hiveserver.TRowSet{
		columnarRows(
			stringColumn([]string{"", ""}), stringColumn([]string{"db_one", "db_one"}),
			stringColumn([]string{"items_2026", "items_2026"}),
			stringColumn([]string{"id", "payload"}), stringColumn([]string{"int", "array<string>"}),
			int32Column([]int32{0, 1}), int32Column([]int32{1, 2}),
			stringColumn([]string{"identifier", ""}, 0x02), stringColumn([]string{"", ""}, 0x03),
		),
		columnarRows(
			stringColumn([]string{""}), stringColumn([]string{"db_one"}),
			stringColumn([]string{"items_2026"}), stringColumn([]string{"region"}),
			stringColumn([]string{"string"}), int32Column([]int32{2}), int32Column([]int32{3}),
			stringColumn([]string{"partition"}), stringColumn([]string{""}, 0x01),
		),
	}
}

func newTestProvider(t *testing.T, client *fakeClient) (*Provider, *fakeFactory) {
	t.Helper()
	factory := &fakeFactory{client: client}
	provider, err := newProvider(uq.DirectMetadataConfig{
		Engine: uq.EngineHive, Host: "hive", Port: 10000, Username: "hive-user", Password: "secret",
	}, "hive_catalog", factory.dial)
	if err != nil {
		t.Fatal(err)
	}
	return provider, factory
}

func TestProviderRejectsNonHiveEngine(t *testing.T) {
	_, err := New(uq.DirectMetadataConfig{
		Engine: uq.EngineMySQL, Host: "hive", Port: 10000,
	}, "hive_catalog")
	var metadataErr *uq.MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataInvalidConfig {
		t.Fatalf("expected HiveServer2 provider to reject non-Hive engine, got %v", err)
	}
}

func TestProviderMapsStructuredMetadataMultiBatchAndUnknownNullableJSON(t *testing.T) {
	client := newFakeClient()
	configureStandardResults(client)
	provider, factory := newTestProvider(t, client)

	catalogs, err := provider.ListCatalogs(context.Background())
	if err != nil || len(catalogs) != 1 || catalogs[0].Provider != "hive" ||
		catalogs[0].Properties["engine"] != "hive" ||
		catalogs[0].Properties["metadataTransport"] != "hiveserver2" {
		t.Fatalf("unexpected catalogs: %#v, %v", catalogs, err)
	}
	table, err := provider.LoadTable(context.Background(), "hive_catalog", "db_one", "items_2026")
	if err != nil {
		t.Fatal(err)
	}
	if table.Type != "MANAGED_TABLE" || table.Comment != "items table" {
		t.Fatalf("unexpected table: %#v", table)
	}
	if len(table.Columns) != 3 || table.Columns[1].DataType != "array<string>" ||
		table.Columns[2].Properties["hiveNullable"] != "unknown" || !table.Columns[2].Nullable {
		t.Fatalf("unexpected columns: %#v", table.Columns)
	}
	if table.Columns[1].Comment != "" || table.Columns[0].DefaultValue != nil ||
		len(table.PartitionKeys) != 0 || len(table.Partitions) != 0 {
		t.Fatalf("unexpected optional metadata: %#v", table)
	}
	encoded, err := json.Marshal(table.Columns[2])
	if err != nil || !strings.Contains(string(encoded), `"hiveNullable":"unknown"`) ||
		!strings.Contains(string(encoded), `"nullable":true`) {
		t.Fatalf("unknown nullable JSON lost: %s, %v", encoded, err)
	}
	if len(client.columnRequests) != 1 || client.columnRequests[0].GetSchemaName() != `db\_one` ||
		client.columnRequests[0].GetTableName() != `items\_2026` {
		t.Fatalf("patterns were not escaped: %#v", client.columnRequests)
	}
	if len(client.tableRequests) != 1 || len(client.tableRequests[0].TableTypes) != 0 {
		t.Fatalf("Hive-native table type filters must be left unset: %#v", client.tableRequests)
	}
	for _, request := range client.openRequests {
		if request.Configuration["use:database"] != "default" {
			t.Fatalf("default database was not applied to OpenSession: %#v", request.Configuration)
		}
	}
	if len(client.fetchRequests) != 7 {
		t.Fatalf("expected terminal empty fetches after schema, table and column batches, got %d", len(client.fetchRequests))
	}
	if client.closedOperations != 3 || client.closedSessions != 3 {
		t.Fatalf("resources not closed: operations=%d sessions=%d",
			client.closedOperations, client.closedSessions)
	}
	for _, transport := range factory.transports {
		if transport.closes == 0 {
			t.Fatal("transport was not closed")
		}
	}
}

func TestNonEmptyBatchDoesNotTrustHive313HasMoreRowsFalse(t *testing.T) {
	client := newFakeClient()
	configureStandardResults(client)
	client.batches["GetTables"] = []*hiveserver.TRowSet{
		columnarRows(
			stringColumn([]string{""}), stringColumn([]string{"db_one"}),
			stringColumn([]string{"base"}), stringColumn([]string{"MANAGED_TABLE"}),
			stringColumn([]string{""}),
		),
		columnarRows(
			stringColumn([]string{""}), stringColumn([]string{"db_one"}),
			stringColumn([]string{"view_one"}), stringColumn([]string{"VIEW"}),
			stringColumn([]string{""}),
		),
	}
	client.hasMoreRows["GetTables"] = []bool{false, false}
	provider, _ := newTestProvider(t, client)

	tables, err := provider.ListTables(context.Background(), "hive_catalog", "db_one")
	if err != nil {
		t.Fatal(err)
	}
	if len(tables) != 2 || tables[0].Name != "base" || tables[1].Name != "view_one" {
		t.Fatalf("Hive 3.1.3 pagination was truncated: %#v", tables)
	}
}

func TestSchemasPrivilegesAndUnavailablePartitionsKeepTriState(t *testing.T) {
	client := newFakeClient()
	configureStandardResults(client)
	client.batches["GetSchemas"] = []*hiveserver.TRowSet{columnarRows(
		stringColumn([]string{"", "", "", ""}),
		stringColumn([]string{"db_one", "default", "information_schema", "sys"}),
	)}
	provider, _ := newTestProvider(t, client)
	schemas, err := provider.ListSchemas(context.Background(), "hive_catalog")
	if err != nil || len(schemas) != 4 || schemas[0].Name != "db_one" || schemas[3].Name != "sys" {
		t.Fatalf("unexpected schemas: %#v, %v", schemas, err)
	}
	filtered, err := provider.ListSchemas(context.Background(), "hive_catalog", false)
	if err != nil || len(filtered) != 2 || filtered[0].Name != "db_one" || filtered[1].Name != "default" {
		t.Fatalf("unexpected filtered schemas: %#v, %v", filtered, err)
	}
	privileges, err := provider.ListDatabasePrivileges(context.Background(), "hive_catalog")
	if err != nil || len(privileges) != 2 || privileges[0].Name != "db_one" || privileges[1].Name != "default" {
		t.Fatalf("unexpected privileges: %#v, %v", privileges, err)
	}
	for _, privilege := range privileges {
		if privilege.CanSelect != nil || privilege.CanInsert != nil || privilege.CanUpdate != nil ||
			privilege.CanDelete != nil || privilege.CanCreateTable != nil ||
			privilege.CanCreateDistributedTable != nil {
			t.Fatalf("Hive privilege was inferred: %#v", privilege)
		}
	}
	encoded, _ := json.Marshal(privileges[0])
	if !strings.Contains(string(encoded), `"canSelect":null`) ||
		!strings.Contains(string(encoded), `"canCreateDistributedTable":null`) {
		t.Fatalf("nil privileges were not retained in JSON: %s", encoded)
	}
	_, err = provider.ListPartitions(context.Background(), "hive_catalog", "db_one", "items", 10)
	var metadataErr *uq.MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataUnavailable {
		t.Fatalf("expected unavailable partitions, got %v", err)
	}
}

func TestMappingFailuresDoNotReturnPartialMetadata(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*fakeClient)
	}{
		{"missing table type", func(client *fakeClient) {
			client.labels["GetTables"] = []string{"TABLE_SCHEM", "TABLE_NAME", "REMARKS"}
			client.batches["GetTables"] = []*hiveserver.TRowSet{columnarRows(
				stringColumn([]string{"db_one"}), stringColumn([]string{"items_2026"}), stringColumn([]string{""}),
			)}
		}},
		{"null table type", func(client *fakeClient) {
			client.batches["GetTables"][0].Columns[3].StringVal.Nulls = []byte{1}
		}},
		{"invalid nullable", func(client *fakeClient) {
			client.batches["GetColumns"][0].Columns[5].I32Val.Values[0] = 7
		}},
		{"duplicate ordinal", func(client *fakeClient) {
			client.batches["GetColumns"][0].Columns[6].I32Val.Values[1] = 1
		}},
		{"invalid null bitmap", func(client *fakeClient) {
			client.batches["GetColumns"][0].Columns[0].StringVal.Nulls = []byte{0, 0}
		}},
		{"null bitmap beyond row count", func(client *fakeClient) {
			client.batches["GetColumns"][0].Columns[0].StringVal.Nulls = []byte{0x80}
		}},
		{"missing columnar rows", func(client *fakeClient) {
			client.batches["GetColumns"][0].Columns = nil
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client := newFakeClient()
			configureStandardResults(client)
			test.mutate(client)
			provider, _ := newTestProvider(t, client)
			_, err := provider.LoadTable(
				context.Background(), "hive_catalog", "db_one", "items_2026")
			var metadataErr *uq.MetadataError
			if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataMapping {
				t.Fatalf("expected mapping error, got %v", err)
			}
		})
	}
}

func TestSQLNullNullableIsPreservedAsUnknown(t *testing.T) {
	client := newFakeClient()
	configureStandardResults(client)
	client.batches["GetColumns"][0].Columns[5].I32Val.Nulls = []byte{0x01}
	provider, _ := newTestProvider(t, client)
	table, err := provider.LoadTable(context.Background(), "hive_catalog", "db_one", "items_2026")
	if err != nil {
		t.Fatal(err)
	}
	if !table.Columns[0].Nullable || table.Columns[0].Properties["hiveNullable"] != "unknown" {
		t.Fatalf("SQL NULL nullable was not retained as unknown: %#v", table.Columns[0])
	}
}

func TestHive313DecimalQualifiersRestorePrecisionAndScale(t *testing.T) {
	client := newFakeClient()
	configureStandardResults(client)
	client.labels["GetColumns"] = append(
		client.labels["GetColumns"], "column_size", "decimal_digits")
	client.batches["GetColumns"][0].Columns = append(
		client.batches["GetColumns"][0].Columns,
		int32Column([]int32{18, 0}), int32Column([]int32{2, 0}))
	client.batches["GetColumns"][1].Columns = append(
		client.batches["GetColumns"][1].Columns,
		int32Column([]int32{0}), int32Column([]int32{0}))
	client.batches["GetColumns"][0].Columns[4].StringVal.Values[0] = "DECIMAL"

	provider, _ := newTestProvider(t, client)
	table, err := provider.LoadTable(context.Background(), "hive_catalog", "db_one", "items_2026")
	if err != nil {
		t.Fatal(err)
	}
	if table.Columns[0].DataType != "DECIMAL(18,2)" {
		t.Fatalf("Hive decimal qualifiers were lost: %#v", table.Columns[0])
	}
}

func TestUnqualifiedDecimalFailsClosedAsMapping(t *testing.T) {
	client := newFakeClient()
	configureStandardResults(client)
	client.batches["GetColumns"][0].Columns[4].StringVal.Values[0] = "DECIMAL"
	provider, _ := newTestProvider(t, client)
	_, err := provider.LoadTable(context.Background(), "hive_catalog", "db_one", "items_2026")
	var metadataErr *uq.MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataMapping {
		t.Fatalf("expected missing decimal qualifiers to be mapping, got %v", err)
	}
}

func TestMissingObjectsAndInvalidIdentifiersFailClosed(t *testing.T) {
	client := newFakeClient()
	configureStandardResults(client)
	provider, _ := newTestProvider(t, client)
	_, err := provider.LoadTable(context.Background(), "hive_catalog", "db_one", "items%")
	var metadataErr *uq.MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataInvalidRequest {
		t.Fatalf("expected invalid request, got %v", err)
	}

	client.batches["GetSchemas"] = []*hiveserver.TRowSet{columnarRows(
		stringColumn([]string{}), stringColumn([]string{}),
	)}
	_, err = provider.ListTables(context.Background(), "hive_catalog", "missing")
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataNotFound {
		t.Fatalf("expected missing schema, got %v", err)
	}

	configureStandardResults(client)
	client.batches["GetTables"] = []*hiveserver.TRowSet{columnarRows(
		stringColumn([]string{}), stringColumn([]string{}), stringColumn([]string{}),
		stringColumn([]string{}), stringColumn([]string{}),
	)}
	_, err = provider.LoadTable(context.Background(), "hive_catalog", "db_one", "missing")
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataNotFound {
		t.Fatalf("expected missing table, got %v", err)
	}
}

func TestIdentifierCompatibilityAndPatternEscapingMatchExistingGoProvider(t *testing.T) {
	tests := map[string]string{
		"foo.bar": `foo\.bar`,
		"tbl-1":   `tbl-1`,
		"name$":   `name\$`,
		"1table":  `1table`,
		"db_one":  `db\_one`,
	}
	for value, pattern := range tests {
		validated, err := validateIdentifier(value, "table")
		if err != nil || validated != value {
			t.Fatalf("existing identifier %q was rejected: %v", value, err)
		}
		if actual := escapePattern(value); actual != pattern {
			t.Fatalf("identifier %q escaped as %q, want %q", value, actual, pattern)
		}
	}
}

func TestGetColumnsStatusIsPermissionAndDoesNotAllowFallback(t *testing.T) {
	client := newFakeClient()
	configureStandardResults(client)
	client.statusByOperation["GetColumns"] = remotePermissionStatus("authorization denied")
	provider, factory := newTestProvider(t, client)
	_, err := provider.LoadTable(context.Background(), "hive_catalog", "db_one", "items_2026")
	var metadataErr *uq.MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataPermission ||
		metadataErr.Class.AllowsFallback() {
		t.Fatalf("expected fail-closed permission error, got %v", err)
	}
	if client.closedOperations != 3 || client.closedSessions != 3 || len(factory.transports) != 3 {
		t.Fatalf("failed request leaked resources")
	}
}

func TestGetColumnsUnknownStatusWithoutAuthorizationSQLStateStaysFailClosed(t *testing.T) {
	client := newFakeClient()
	configureStandardResults(client)
	message := "server failure"
	client.statusByOperation["GetColumns"] = &hiveserver.TStatus{
		StatusCode: hiveserver.TStatusCode_ERROR_STATUS, ErrorMessage: &message,
	}
	provider, _ := newTestProvider(t, client)
	_, err := provider.LoadTable(context.Background(), "hive_catalog", "db_one", "items_2026")
	var metadataErr *uq.MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataUnknown ||
		metadataErr.Class.AllowsFallback() {
		t.Fatalf("unknown status was promoted to a fallback or permission result: %v", err)
	}
	if client.closedOperations != 3 || client.closedSessions != 3 {
		t.Fatal("unknown GetColumns status leaked its operation or session")
	}
}

func TestGetColumnsFetchStatusIsPermissionAndDoesNotAllowFallback(t *testing.T) {
	client := newFakeClient()
	configureStandardResults(client)
	client.fetchStatus = remotePermissionStatus("authorization denied while fetching metadata")
	provider, factory := newTestProvider(t, client)
	_, err := provider.LoadTable(context.Background(), "hive_catalog", "db_one", "items_2026")
	var metadataErr *uq.MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataPermission ||
		metadataErr.Class.AllowsFallback() {
		t.Fatalf("expected fail-closed fetch permission error, got %v", err)
	}
	if client.closedOperations != 3 || client.closedSessions != 3 || len(factory.transports) != 3 ||
		factory.transports[2].closes == 0 {
		t.Fatal("failed fetch leaked operation, session or transport")
	}
}

func TestGeneric42000AndUnprovenRemoteInfrastructureMarkersStayFailClosed(t *testing.T) {
	client := newFakeClient()
	configureStandardResults(client)
	client.statusByOperation["GetColumns"] = errorStatus("generic Hive failure")
	provider, _ := newTestProvider(t, client)
	_, err := provider.LoadTable(context.Background(), "hive_catalog", "db_one", "items_2026")
	var metadataErr *uq.MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataUnknown {
		t.Fatalf("generic 42000 was not kept UNKNOWN: %v", err)
	}

	markers := []string{
		"java.net.SocketTimeoutException",
		"java.util.concurrent.TimeoutException",
		"java.net.ConnectException",
		"java.net.NoRouteToHostException",
		"java.net.UnknownHostException",
		"org.apache.thrift.transport.TTransportException",
		"org.apache.hadoop.hive.metastore.HiveMetaException",
	}
	for _, marker := range markers {
		client = newFakeClient()
		configureStandardResults(client)
		message := "unproven remote infrastructure failure"
		client.statusByOperation["GetSchemas"] = &hiveserver.TStatus{
			StatusCode:   hiveserver.TStatusCode_ERROR_STATUS,
			ErrorMessage: &message,
			InfoMessages: []string{"*" + marker + ":failure:1:0"},
		}
		provider, _ = newTestProvider(t, client)
		_, err = provider.ListSchemas(context.Background(), "hive_catalog")
		if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataUnknown ||
			metadataErr.Class.AllowsFallback() {
			t.Fatalf("unproven remote marker %s did not remain fail closed: %v", marker, err)
		}
	}
}

func TestGetColumnsPermissionMarkerWinsOverInfrastructureMarker(t *testing.T) {
	client := newFakeClient()
	configureStandardResults(client)
	message := "metadata access denied"
	client.statusByOperation["GetColumns"] = &hiveserver.TStatus{
		StatusCode:   hiveserver.TStatusCode_ERROR_STATUS,
		ErrorMessage: &message,
		InfoMessages: []string{
			"*org.apache.hadoop.hive.metastore.HiveMetaException:metadata failure:1:0",
			"*org.apache.hadoop.hive.ql.security.authorization.plugin.HiveAccessControlException:" +
				"metadata access denied:2:0",
		},
	}
	provider, _ := newTestProvider(t, client)
	_, err := provider.LoadTable(context.Background(), "hive_catalog", "db_one", "items_2026")
	var metadataErr *uq.MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataPermission ||
		metadataErr.Class.AllowsFallback() {
		t.Fatalf("permission marker was hidden by an infrastructure wrapper: %v", err)
	}
}

func TestEmptyBatchWithMoreRowsWaitsAndHonorsContextDeadline(t *testing.T) {
	client := newFakeClient()
	configureStandardResults(client)
	client.batches["GetSchemas"] = []*hiveserver.TRowSet{columnarRows(
		stringColumn([]string{}, 0), stringColumn([]string{}, 0),
	)}
	client.hasMoreRows["GetSchemas"] = []bool{true}
	provider, _ := newTestProvider(t, client)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Millisecond)
	defer cancel()
	_, err := provider.ListSchemas(ctx, "hive_catalog")
	var metadataErr *uq.MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataTimeout {
		t.Fatalf("empty has-more batch ignored the context deadline: %v", err)
	}
	if len(client.fetchRequests) != 1 {
		t.Fatalf("empty has-more batch spun without waiting: %d fetches", len(client.fetchRequests))
	}
}

func TestContextDeadlineAndNetworkErrorsCloseTransport(t *testing.T) {
	client := newFakeClient()
	client.blockOpen = true
	provider, factory := newTestProvider(t, client)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	_, err := provider.ListSchemas(ctx, "hive_catalog")
	var metadataErr *uq.MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataTimeout {
		t.Fatalf("expected timeout, got %v", err)
	}
	if len(factory.transports) != 1 || factory.transports[0].closes != 1 {
		t.Fatalf("deadline closed transport %d times", factory.transports[0].closes)
	}

	client = newFakeClient()
	configureStandardResults(client)
	client.fetchErr = &net.DNSError{IsTimeout: true, Err: "timeout", Name: "hive"}
	provider, factory = newTestProvider(t, client)
	_, err = provider.ListSchemas(context.Background(), "hive_catalog")
	if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataTimeout {
		t.Fatalf("expected network timeout, got %v", err)
	}
	if client.closedOperations != 1 || client.closedSessions != 1 || factory.transports[0].closes != 1 {
		t.Fatal("network error leaked operation, session or transport")
	}
}

func TestProviderCloseCancelsActiveOperationAndClosesTransport(t *testing.T) {
	client := newFakeClient()
	configureStandardResults(client)
	client.blockFetch = true
	client.fetchStarted = make(chan struct{})
	provider, factory := newTestProvider(t, client)

	result := make(chan error, 1)
	go func() {
		_, err := provider.ListSchemas(context.Background(), "hive_catalog")
		result <- err
	}()
	select {
	case <-client.fetchStarted:
	case <-time.After(time.Second):
		t.Fatal("HiveServer2 operation did not reach FetchResults")
	}

	if err := provider.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		var metadataErr *uq.MetadataError
		if !errors.As(err, &metadataErr) || metadataErr.Class != uq.MetadataUnknown {
			t.Fatalf("active operation was not canceled as caller cancellation: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("provider Close did not cancel the active operation")
	}
	if len(factory.transports) != 1 || factory.transports[0].closes != 1 ||
		client.closedOperations != 1 || client.closedSessions != 1 {
		t.Fatalf("active HiveServer2 resources were not closed: transports=%d operations=%d sessions=%d",
			factory.transports[0].closes, client.closedOperations, client.closedSessions)
	}
}

func TestCanceledBlockingSocketReadStaysUnknownInsteadOfNetwork(t *testing.T) {
	clientConnection, serverConnection := net.Pipe()
	defer serverConnection.Close()
	transport := thrift.NewTSocketFromConnConf(clientConnection, &thrift.TConfiguration{})
	ctx, cancel := context.WithCancel(context.Background())
	var closeOnce sync.Once
	closeTransport := func() { closeOnce.Do(func() { _ = transport.Close() }) }
	stop := closeOnCancellation(ctx, closeTransport)
	defer stop()
	defer closeTransport()

	readResult := make(chan error, 1)
	go func() {
		buffer := make([]byte, 1)
		_, err := transport.Read(buffer)
		readResult <- thrift.NewTTransportExceptionFromError(err)
	}()
	cancel()
	err := <-readResult
	classified := classifyOperationError(ctx, err)
	var metadataErr *uq.MetadataError
	if !errors.As(classified, &metadataErr) || metadataErr.Class != uq.MetadataUnknown ||
		metadataErr.Class.AllowsFallback() {
		t.Fatalf("caller cancellation was classified as fallback eligible: %v", classified)
	}

	classified = classifyError(net.ErrClosed)
	if !errors.As(classified, &metadataErr) || metadataErr.Class != uq.MetadataUnknown {
		t.Fatalf("closed local socket was classified as network: %v", classified)
	}
}

func TestConfigDefaultsValidationAndProviderClose(t *testing.T) {
	provider, factory := newTestProvider(t, newFakeClient())
	config := factory.configs
	if len(config) != 0 {
		t.Fatal("provider construction must be lazy and not dial HiveServer2")
	}
	if provider.config.database != "default" || provider.config.authMechanism != "PLAIN" ||
		provider.config.transportMode != "binary" || provider.config.httpPath != "cliservice" ||
		provider.config.connectTimeout != 10*time.Second {
		t.Fatalf("unexpected defaults: %#v", provider.config)
	}
	explicit, err := normalizeConfig(uq.DirectMetadataConfig{
		Engine: uq.EngineHive, Host: "hive", Port: 10000, Username: "hive-user",
	})
	if err != nil || explicit.authMechanism != "PLAIN" || explicit.transportMode != "binary" ||
		explicit.connectTimeout != 10*time.Second {
		t.Fatalf("explicit config was not normalized: %#v, %v", explicit, err)
	}
	transportConfig, err := normalizeConfig(uq.DirectMetadataConfig{
		Engine: uq.EngineHive, Host: "hive", Port: 10000, Username: "hive-user", Password: "secret",
		AuthMechanism: "nosasl", TransportMode: "HTTP", HTTPPath: "/custom/cliservice",
		ConnectTimeout: 2 * time.Second, OperationTimeout: 3 * time.Second,
	})
	if err != nil || transportConfig.authMechanism != "NOSASL" || transportConfig.transportMode != "http" ||
		transportConfig.httpPath != "custom/cliservice" || transportConfig.connectTimeout != 2*time.Second ||
		transportConfig.operationTimeout != 3*time.Second {
		t.Fatalf("Hive transport controls were not preserved: %#v, %v", transportConfig, err)
	}
	invalid := []uq.DirectMetadataConfig{
		{Port: 10000},
		{Host: "hive", Port: 0},
		{Host: "hive", Port: 65536},
		{Host: "hive", Port: 10000, TransportMode: "grpc"},
		{Host: "hive", Port: 10000, ConnectTimeout: -time.Second},
	}
	for _, value := range invalid {
		if _, err := normalizeConfig(value); err == nil {
			t.Fatalf("invalid config accepted: %#v", value)
		}
	}
	if err := provider.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := provider.ListCatalogs(context.Background()); err == nil {
		t.Fatal("closed provider accepted a request")
	}
}
