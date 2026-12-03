package unifiedquery

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

type fakeMetadataProvider struct {
	mu          sync.Mutex
	source      MetadataSource
	engine      string
	prefix      string
	failure     error
	calls       int
	lastCatalog string
	lastInclude bool
	partitions  []PartitionMetadata
	catalogs    []CatalogMetadata
	closes      int
}

type fakePrivilegeProvider struct {
	*fakeMetadataProvider
	privileges []DatabasePrivilegeMetadata
}

func (p *fakePrivilegeProvider) ListDatabasePrivileges(_ context.Context, catalog string) ([]DatabasePrivilegeMetadata, error) {
	if err := p.invoke(); err != nil {
		return nil, err
	}
	values := append([]DatabasePrivilegeMetadata(nil), p.privileges...)
	for index := range values {
		values[index].Catalog = catalog
	}
	return values, nil
}

func (p *fakeMetadataProvider) Source() MetadataSource { return p.source }
func (p *fakeMetadataProvider) Engine() string         { return p.engine }
func (p *fakeMetadataProvider) invoke() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	return p.failure
}
func (p *fakeMetadataProvider) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}
func (p *fakeMetadataProvider) ListCatalogs(context.Context) ([]CatalogMetadata, error) {
	if err := p.invoke(); err != nil {
		return nil, err
	}
	if p.catalogs != nil {
		return append([]CatalogMetadata(nil), p.catalogs...), nil
	}
	return []CatalogMetadata{{Name: "cat"}}, nil
}

func (p *fakeMetadataProvider) ListSchemas(
	_ context.Context,
	catalog string,
	includeSystemSchemas ...bool,
) ([]SchemaMetadata, error) {
	include, err := ResolveIncludeSystemSchemas(includeSystemSchemas...)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	p.calls++
	p.lastCatalog = catalog
	p.lastInclude = include
	err = p.failure
	p.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return []SchemaMetadata{{Catalog: "cat", Name: p.prefix + "schema_b"}, {Catalog: "cat", Name: p.prefix + "schema_a"}}, nil
}

func (p *fakeMetadataProvider) ListDatabasePrivileges(
	ctx context.Context,
	catalog string,
) ([]DatabasePrivilegeMetadata, error) {
	schemas, err := p.ListSchemas(ctx, catalog)
	if err != nil {
		return nil, err
	}
	result := make([]DatabasePrivilegeMetadata, len(schemas))
	for index, schema := range schemas {
		result[index] = DatabasePrivilegeMetadata{Catalog: catalog, Name: schema.Name}
	}
	return result, nil
}

func (p *fakeMetadataProvider) catalog() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.lastCatalog
}
func (p *fakeMetadataProvider) includeSystem() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.lastInclude
}
func (p *fakeMetadataProvider) ListTables(_ context.Context, catalog, schema string) ([]TableMetadata, error) {
	if err := p.invoke(); err != nil {
		return nil, err
	}
	return []TableMetadata{{Catalog: catalog, Schema: schema, Name: "table_b"}, {Catalog: catalog, Schema: schema, Name: "table_a"}}, nil
}
func (p *fakeMetadataProvider) LoadTable(_ context.Context, catalog, schema, table string) (*TableMetadata, error) {
	if err := p.invoke(); err != nil {
		return nil, err
	}
	return &TableMetadata{Catalog: catalog, Schema: schema, Name: table, Columns: []ColumnMetadata{
		{Name: "second", DataType: "string", OrdinalPosition: 2},
		{Name: "first", DataType: "integer", OrdinalPosition: 1},
	}}, nil
}
func (p *fakeMetadataProvider) ListColumns(ctx context.Context, catalog, schema, table string) ([]ColumnMetadata, error) {
	loaded, err := p.LoadTable(ctx, catalog, schema, table)
	if err != nil {
		return nil, err
	}
	return loaded.Columns, nil
}
func (p *fakeMetadataProvider) ListPartitions(context.Context, string, string, string, int) ([]PartitionMetadata, error) {
	if err := p.invoke(); err != nil {
		return nil, err
	}
	return p.partitions, nil
}
func (p *fakeMetadataProvider) GetCatalogProperties(context.Context, string) (map[string]string, error) {
	if err := p.invoke(); err != nil {
		return nil, err
	}
	return map[string]string{"engine": p.engine}, nil
}
func (p *fakeMetadataProvider) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closes++
	return nil
}
func (p *fakeMetadataProvider) closeCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.closes
}

func resolverConfig(strategy FallbackStrategy) MetadataResolverConfig {
	config := MetadataResolverConfig{Mode: strategy}
	if strategy != GravitinoOnly {
		config.Direct = &DirectMetadataConfig{
			Catalog: "cat", Engine: "mysql", Host: "database",
		}
	}
	if strategy != DirectOnly {
		config.Gravitino = &GravitinoMetadataConfig{
			Connection: GravitinoConfig{URI: "http://gravitino"}, Metalake: "lake",
		}
	}
	return config
}

func TestDatabasePrivilegesUseOneResolverAPIForGravitinoDirectAndFallback(t *testing.T) {
	ctx := context.Background()
	primary := &fakeMetadataProvider{source: MetadataSourceGravitino, engine: "gravitino"}
	directBase := &fakeMetadataProvider{source: MetadataSourceJDBC, engine: "mysql"}
	direct := &fakePrivilegeProvider{
		fakeMetadataProvider: directBase,
		privileges:           []DatabasePrivilegeMetadata{{Name: "schema", CanSelect: boolTestPointer(true)}},
	}

	gravitinoResolver, err := NewMetadataResolver(resolverConfig(GravitinoOnly), primary, nil)
	if err != nil {
		t.Fatal(err)
	}
	gravitino, err := gravitinoResolver.ListDatabasePrivileges(ctx, "cat")
	if err != nil || len(gravitino.Data) != 2 || gravitino.Data[0].CanSelect != nil || gravitino.Source != MetadataSourceGravitino {
		t.Fatalf("unexpected Gravitino privilege result: %#v, %v", gravitino, err)
	}

	directResolver, err := NewMetadataResolver(resolverConfig(DirectOnly), nil, direct)
	if err != nil {
		t.Fatal(err)
	}
	directResult, err := directResolver.ListDatabasePrivileges(ctx, "cat")
	if err != nil || len(directResult.Data) != 1 || directResult.Data[0].CanSelect == nil || !*directResult.Data[0].CanSelect {
		t.Fatalf("unexpected direct privilege result: %#v, %v", directResult, err)
	}

	primary.failure = &MetadataError{Class: MetadataNetwork, Msg: "offline"}
	fallbackResolver, err := NewMetadataResolver(resolverConfig(GravitinoThenDirect), primary, direct)
	if err != nil {
		t.Fatal(err)
	}
	fallback, err := fallbackResolver.ListDatabasePrivileges(ctx, "cat")
	if err != nil || !fallback.Fallback || fallback.Source != MetadataSourceJDBC {
		t.Fatalf("unexpected fallback privilege result: %#v, %v", fallback, err)
	}
}

func boolTestPointer(value bool) *bool { return &value }

func TestSystemSchemaRulesCoverEverySupportedEngine(t *testing.T) {
	tests := []struct {
		engine string
		name   string
		system bool
	}{
		{"clickhouse", "system", true},
		{"clickhouse", "INFORMATION_SCHEMA", true},
		{"clickhouse", "_temporary_and_external_tables", true},
		{"doris", "__internal_schema", true},
		{"doris", "mysql", true},
		{"mysql", "performance_schema", true},
		{"mysql", "sys", true},
		{"postgresql", "pg_catalog", true},
		{"postgresql", "pg_temp_7", true},
		{"postgresql", "pg_toast_temp_7", true},
		{"postgresql", "pg_extension_schema", true},
		{"hive", "sys", true},
		{"hive", "information_schema", true},
		{"mysql", "application", false},
		{"hive", "default", false},
	}
	for _, test := range tests {
		if actual := IsSystemSchema(test.engine, test.name); actual != test.system {
			t.Fatalf("IsSystemSchema(%q, %q) = %t, want %t",
				test.engine, test.name, actual, test.system)
		}
	}
}

func TestMetadataResolverConfigStringRedactsPasswords(t *testing.T) {
	config := MetadataResolverConfig{
		Mode: GravitinoThenDirect,
		Direct: &DirectMetadataConfig{
			Engine: "mysql", Host: "database", Username: "db-user", Password: "db-secret",
		},
		Gravitino: &GravitinoMetadataConfig{
			Connection: GravitinoConfig{
				URI:      "http://uri-user:uri-secret@gravitino?token=query-secret",
				Username: "api-user", Password: "api-secret",
			},
			Metalake: "lake",
		},
	}
	value := fmt.Sprintf("%+v", config)
	for _, secret := range []string{"db-secret", "api-secret", "uri-user", "uri-secret", "query-secret"} {
		if strings.Contains(value, secret) {
			t.Fatalf("resolver config leaked credential %q: %s", secret, value)
		}
	}
}

func TestMetadataResolverConfigJSONAndEnvironment(t *testing.T) {
	document := `{"metadata":{"mode":"GRAVITINO_THEN_DIRECT","direct":{"catalog":"sales","engine":"mysql","host":"database","port":3306,"username":"reader","password":"secret","database":"app"},"gravitino":{"connection":{"URI":"http://gravitino","Username":"api-user","Password":"api-secret","httpTimeoutSeconds":23},"metalake":"lake"}}}`
	config, err := ParseMetadataResolverConfigJSON([]byte(document))
	if err != nil {
		t.Fatal(err)
	}
	if config.Mode != GravitinoThenDirect || config.Direct == nil || config.Gravitino == nil ||
		config.Direct.Username != "reader" || config.Gravitino.Connection.Username != "api-user" ||
		config.Gravitino.Connection.HTTPTimeoutSeconds != 23 {
		t.Fatalf("unexpected resolver config: %#v", config)
	}
	t.Setenv("UQ_METADATA_CONFIG", document)
	loaded, err := LoadMetadataResolverConfigEnv("")
	if err != nil || !reflect.DeepEqual(loaded, config) {
		t.Fatalf("environment load mismatch: %#v %v", loaded, err)
	}
}

func TestMetadataResolverConfigAcceptsStructuredEndpointAndTimeoutSeconds(t *testing.T) {
	document := []byte(`{"metadata":{"mode":"GRAVITINO_THEN_DIRECT","direct":{"engine":"hive","host":"hive","connectTimeoutSeconds":2,"operationTimeoutSeconds":11},"gravitino":{"connection":{"host":"gravitino","port":8090},"metalake":"lake"}}}`)
	config, err := ParseMetadataResolverConfigJSON(document)
	if err != nil {
		t.Fatal(err)
	}
	if config.Gravitino.Connection.Host != "gravitino" || config.Gravitino.Connection.Port != 8090 ||
		config.Direct.ConnectTimeoutSeconds != 2 || config.Direct.OperationTimeoutSeconds != 11 {
		t.Fatalf("unexpected structured configuration: %#v", config)
	}
	normalized := (&DirectMetadataConfig{
		Engine: EngineHive, Host: "hive",
		ConnectTimeoutSeconds: 2, OperationTimeoutSeconds: 11,
	}).normalizeTimeouts()
	if normalized.ConnectTimeout != 2*time.Second || normalized.OperationTimeout != 11*time.Second {
		t.Fatalf("timeout seconds were not normalized: %#v", normalized)
	}
	client := NewGravitinoClient(GravitinoConfig{Host: "gravitino", Port: 8090})
	if client.uri != "http://gravitino:8090" {
		t.Fatalf("structured endpoint was not normalized: %q", client.uri)
	}
}

func TestMetadataResolverRejectsUnsafeEndpointURI(t *testing.T) {
	for _, uri := range []string{
		"https://admin:secret@gravitino",
		"https://gravitino?token=secret",
		"https://gravitino/prefix#fragment",
	} {
		t.Run(uri, func(t *testing.T) {
			document := fmt.Sprintf(
				`{"metadata":{"mode":"GRAVITINO_ONLY","gravitino":{"connection":{"URI":%q},"metalake":"lake"}}}`,
				uri)
			_, err := ParseMetadataResolverConfigJSON([]byte(document))
			var metadataErr *MetadataError
			if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataInvalidConfig {
				t.Fatalf("expected INVALID_CONFIG for unsafe resolver URI, got %v", err)
			}
		})
	}
}

func TestMetadataErrorMessageRedactsGenericSensitiveAssignments(t *testing.T) {
	classified := classifyMetadataError(fmt.Errorf("request failed: password=secret token=query-secret"))
	if strings.Contains(classified.Error(), "secret") || strings.Contains(classified.Error(), "query-secret") {
		t.Fatalf("sensitive assignment leaked: %v", classified)
	}
}

func TestMetadataResolverConfigRejectsUnknownFields(t *testing.T) {
	tests := []string{
		`{"metadata":{"mode":"DIRECT_ONLY","direct":{"engine":"mysql","host":"database","dsn":"legacy"}}}`,
		`{"metadata":{"mode":"DIRECT_ONLY","direct":{"engine":"hive","host":"hive","caFile":"ca.pem"}}}`,
		`{"metadata":{"mode":"DIRECT_ONLY","direct":{"engine":"hive","host":"hive","connectTimeout":10}}}`,
		`{"metadata":{"mode":"GRAVITINO_ONLY","gravitino":{"connection":{"URI":"http://gravitino"},"metalake":"lake"},"legacyRouting":"legacy"}}`,
	}
	for _, document := range tests {
		_, err := ParseMetadataResolverConfigJSON([]byte(document))
		var metadataErr *MetadataError
		if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataInvalidConfig {
			t.Fatalf("unknown legacy field was accepted: %v", err)
		}
	}
}

func TestMetadataResolverConfigParsesDorisFEListWithoutChangingItsShape(t *testing.T) {
	config, err := ParseMetadataResolverConfigJSON([]byte(
		`{"mode":"DIRECT_ONLY","direct":{"engine":"doris","host":" fe-a ,fe-b:9031,[::1]","port":9030}}`))
	if err != nil {
		t.Fatal(err)
	}
	want := DirectMetadataConfig{Engine: EngineDoris, Host: " fe-a ,fe-b:9031,[::1]", Port: 9030}
	if config.Direct == nil || *config.Direct != want {
		t.Fatalf("Doris FE list changed the public configuration: %v", config)
	}
}

func TestMetadataResolverConfigRejectsMalformedDorisFELists(t *testing.T) {
	for _, host := range []string{"fe-a,,fe-b", "fe-a:65536", "fe-a,https://secret-value@fe-b"} {
		document := fmt.Sprintf(`{"mode":"DIRECT_ONLY","direct":{"engine":"doris","host":%q}}`, host)
		_, err := ParseMetadataResolverConfigJSON([]byte(document))
		var metadataErr *MetadataError
		if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataInvalidConfig ||
			strings.Contains(err.Error(), "secret-value") {
			t.Fatalf("expected a safe INVALID_CONFIG result, got %v", err)
		}
	}
}

func TestMetadataResolverRejectsMissingConfigurationSections(t *testing.T) {
	for _, test := range []struct {
		name string
		data string
		want string
	}{
		{name: "direct", data: `{"metadata":{"mode":"DIRECT_ONLY"}}`, want: "DIRECT_ONLY requires direct metadata configuration"},
		{name: "gravitino", data: `{"metadata":{"mode":"GRAVITINO_ONLY"}}`, want: "GRAVITINO_ONLY requires Gravitino metadata configuration"},
		{name: "fallback both", data: `{"metadata":{"mode":"GRAVITINO_THEN_DIRECT"}}`, want: "GRAVITINO_THEN_DIRECT requires both direct and Gravitino metadata configuration"},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := ParseMetadataResolverConfigJSON([]byte(test.data))
			var metadataErr *MetadataError
			if !errors.As(err, &metadataErr) || metadataErr.Msg != test.want {
				t.Fatalf("expected %q, got %v", test.want, err)
			}
		})
	}
}

func TestMetadataResolverFallbackUsesConfiguredDirectProvider(t *testing.T) {
	primary := &fakeMetadataProvider{source: MetadataSourceGravitino, engine: "gravitino", failure: &MetadataError{Class: MetadataNetwork, Msg: "offline"}}
	direct := &fakeMetadataProvider{source: MetadataSourceJDBC, engine: "mysql", prefix: "direct_"}
	resolver, err := NewMetadataResolver(
		resolverConfig(GravitinoThenDirect),
		primary,
		direct,
	)
	if err != nil {
		t.Fatal(err)
	}
	result, err := resolver.ListSchemas(context.Background(), "cat")
	if err != nil {
		t.Fatal(err)
	}
	if !result.Fallback || result.Source != MetadataSourceJDBC || result.Data[0].Name != "direct_schema_a" {
		t.Fatalf("unexpected fallback result: %#v", result)
	}
	if direct.callCount() != 1 {
		t.Fatalf("direct provider call count = %d, want 1", direct.callCount())
	}
	if result.FallbackReason != "NETWORK: Gravitino metadata request failed" {
		t.Fatalf("fallback result must contain only a safe summary: %q", result.FallbackReason)
	}
	columns, err := resolver.ListColumns(context.Background(), "cat", "schema", "table")
	if err != nil || len(columns.Data) != 2 || columns.Data[0].Name != "first" {
		t.Fatalf("unexpected columns: %#v %v", columns, err)
	}
}

func TestMetadataResolverGravitinoOnlyUsesPrimaryProvider(t *testing.T) {
	primary := &fakeMetadataProvider{source: MetadataSourceGravitino, engine: "gravitino"}
	resolver, err := NewMetadataResolver(resolverConfig(GravitinoOnly), primary, nil)
	if err != nil {
		t.Fatal(err)
	}
	result, err := resolver.ListSchemas(context.Background(), "cat")
	if err != nil || result.Source != MetadataSourceGravitino || result.Fallback || primary.callCount() != 1 {
		t.Fatalf("unexpected Gravitino-only result: %#v, error=%v, calls=%d", result, err, primary.callCount())
	}
}

func TestMetadataResolverCatalogOperationsUseDirectRouteAndCloseOnce(t *testing.T) {
	ctx := context.Background()
	primary := &fakeMetadataProvider{source: MetadataSourceGravitino, engine: "gravitino"}
	direct := &fakeMetadataProvider{source: MetadataSourceJDBC, engine: "mysql"}
	config := resolverConfig(DirectOnly)
	resolver, err := NewMetadataResolver(config, primary, direct)
	if err != nil {
		t.Fatal(err)
	}

	tables, err := resolver.ListTables(ctx, "cat", "schema")
	if err != nil || len(tables.Data) != 2 || tables.Data[0].Name != "table_a" {
		t.Fatalf("unexpected tables: %#v %v", tables, err)
	}
	loaded, err := resolver.LoadTable(ctx, "cat", "schema", "table")
	if err != nil || loaded.Data.Name != "table" {
		t.Fatalf("unexpected table: %#v %v", loaded, err)
	}
	columns, err := resolver.ListColumns(ctx, "cat", "schema", "table")
	if err != nil || len(columns.Data) != 2 || columns.Data[0].Name != "first" {
		t.Fatalf("unexpected columns: %#v %v", columns, err)
	}
	properties, err := resolver.GetCatalogProperties(ctx, "cat")
	if err != nil || properties.Data["engine"] != "mysql" || primary.callCount() != 0 {
		t.Fatalf("unexpected properties: %#v %v", properties, err)
	}
	if err := resolver.Close(); err != nil {
		t.Fatal(err)
	}
	if err := resolver.Close(); err != nil {
		t.Fatal(err)
	}
	if primary.closeCount() != 1 || direct.closeCount() != 1 {
		t.Fatalf("providers closed primary=%d direct=%d", primary.closeCount(), direct.closeCount())
	}
}

func TestMetadataResolverListSchemasOptionalSystemFlag(t *testing.T) {
	direct := &fakeMetadataProvider{source: MetadataSourceJDBC, engine: "mysql"}
	resolver, err := NewMetadataResolver(resolverConfig(DirectOnly), nil, direct)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := resolver.ListSchemas(context.Background(), "cat"); err != nil || !direct.includeSystem() {
		t.Fatalf("omitted flag must include system schemas: %v", err)
	}
	if _, err := resolver.ListSchemas(context.Background(), "cat", false); err != nil || direct.includeSystem() {
		t.Fatalf("explicit false was not forwarded: %v", err)
	}
	_, err = resolver.ListSchemas(context.Background(), "cat", true, false)
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataInvalidRequest {
		t.Fatalf("multiple include flags must fail with INVALID_REQUEST: %v", err)
	}
}

func TestMetadataResolverForbiddenErrorsNeverFallback(t *testing.T) {
	classes := []MetadataErrorClass{
		MetadataAuthentication,
		MetadataPermission,
		MetadataNotFound,
		MetadataInvalidRequest,
		MetadataInvalidConfig,
		MetadataMapping,
		MetadataUnknown,
	}
	for _, class := range classes {
		t.Run(string(class), func(t *testing.T) {
			primary := &fakeMetadataProvider{source: MetadataSourceGravitino, engine: "gravitino", failure: &MetadataError{Class: class, Msg: string(class)}}
			direct := &fakeMetadataProvider{source: MetadataSourceJDBC, engine: "mysql"}
			resolver, err := NewMetadataResolver(resolverConfig(GravitinoThenDirect), primary, direct)
			if err != nil {
				t.Fatal(err)
			}
			_, err = resolver.ListSchemas(context.Background(), "cat")
			var metadataErr *MetadataError
			if !errorsAs(err, &metadataErr) || metadataErr.Class != class {
				t.Fatalf("expected %s, got %v", class, err)
			}
			if direct.callCount() != 0 {
				t.Fatalf("forbidden error triggered direct provider")
			}
		})
	}
}

func TestGravitinoRequestAndConfigurationErrorsFailClosed(t *testing.T) {
	tests := []struct {
		err            error
		class          MetadataErrorClass
		allowsFallback bool
	}{
		{&gravitinoHTTPError{method: "GET", url: "http://gravitino", statusCode: 400}, MetadataInvalidRequest, false},
		{errors.New("GET ://bad: unsupported protocol scheme"), MetadataInvalidConfig, false},
		{errors.New("parsing catalogs: invalid character"), MetadataMapping, false},
		{&gravitinoHTTPError{method: "GET", url: "http://gravitino/s401", statusCode: 500}, MetadataUnavailable, true},
	}
	for _, test := range tests {
		classified := classifyGravitinoMetadataError(test.err)
		if classified.Class != test.class || classified.Class.AllowsFallback() != test.allowsFallback {
			t.Fatalf("%q classified as %s", test.err, classified.Class)
		}
	}
}

func TestGravitinoStructuredTransportErrorClassification(t *testing.T) {
	tests := []struct {
		name           string
		err            error
		class          MetadataErrorClass
		allowsFallback bool
	}{
		{"eof", io.EOF, MetadataNetwork, true},
		{"unexpected-eof", io.ErrUnexpectedEOF, MetadataNetwork, true},
		{"broken-pipe", syscall.EPIPE, MetadataNetwork, true},
		{"connection-reset", syscall.ECONNRESET, MetadataNetwork, true},
		{"connection-refused", &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}, MetadataNetwork, true},
		{"dns", &net.DNSError{Err: "no such host", Name: "gravitino.invalid"}, MetadataNetwork, true},
		{"timeout", context.DeadlineExceeded, MetadataTimeout, true},
		{"canceled", &url.Error{Op: "Get", URL: "http://gravitino", Err: context.Canceled}, MetadataUnknown, false},
		{"canceled-with-timeout-text", fmt.Errorf("timeout while waiting: %w", context.Canceled), MetadataUnknown, false},
		{"certificate", x509.UnknownAuthorityError{}, MetadataInvalidConfig, false},
		{"certificate-verification", &url.Error{Op: "Get", URL: "https://gravitino", Err: &tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}}}, MetadataInvalidConfig, false},
		{"scheme-mismatch", &url.Error{Op: "Get", URL: "https://gravitino", Err: http.ErrSchemeMismatch}, MetadataInvalidConfig, false},
		{"generic-url-error", &url.Error{Op: "Get", URL: "http://gravitino", Err: errors.New("opaque transport failure")}, MetadataUnknown, false},
		{"timeout-in-url-query", &url.Error{Op: "Get", URL: "http://gravitino?job=timeout-check", Err: errors.New("opaque transport failure")}, MetadataUnknown, false},
		{"network-words-only", errors.New("connection refused by policy text"), MetadataUnknown, false},
		{"unknown", errors.New("opaque failure"), MetadataUnknown, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			classified := classifyGravitinoMetadataError(fmt.Errorf("request failed: %w", test.err))
			if classified.Class != test.class || classified.Class.AllowsFallback() != test.allowsFallback {
				t.Fatalf("expected %s (fallback=%t), got %s (fallback=%t)",
					test.class, test.allowsFallback, classified.Class, classified.Class.AllowsFallback())
			}
		})
	}
}

func TestGenericMetadataCancellationWrappedAsNetworkErrorFailsClosed(t *testing.T) {
	classified := classifyMetadataError(&net.OpError{
		Op: "read", Net: "tcp", Err: context.Canceled,
	})
	if classified.Class != MetadataUnknown || classified.Class.AllowsFallback() ||
		!errors.Is(classified, context.Canceled) {
		t.Fatalf("expected wrapped cancellation to fail closed, got %v", classified)
	}
}

func TestGravitinoMetadataProviderRejectsNilClient(t *testing.T) {
	var provider *GravitinoMetadataProvider
	_, err := provider.ListCatalogs(context.Background())
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataInvalidConfig {
		t.Fatalf("expected invalid config for nil client, got %v", err)
	}

	provider = &GravitinoMetadataProvider{}
	_, err = provider.ListTables(context.Background(), "catalog", "schema")
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataInvalidConfig {
		t.Fatalf("expected invalid config for missing client, got %v", err)
	}
}

func TestMetadataResolverRejectsNilGravitinoProviderWhenRequired(t *testing.T) {
	_, err := NewMetadataResolver(
		resolverConfig(GravitinoThenDirect),
		nil,
		&fakeMetadataProvider{source: MetadataSourceJDBC, engine: "mysql"},
	)
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataInvalidConfig {
		t.Fatalf("expected nil Gravitino provider to fail closed, got %v", err)
	}
}

func TestMetadataResolverRejectsTypedNilGravitinoProviderWhenRequired(t *testing.T) {
	var typedNil *fakeMetadataProvider
	_, err := NewMetadataResolver(
		resolverConfig(GravitinoThenDirect),
		typedNil,
		&fakeMetadataProvider{source: MetadataSourceJDBC, engine: "mysql"},
	)
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataInvalidConfig {
		t.Fatalf("expected typed nil Gravitino provider to fail closed, got %v", err)
	}
}

func TestGravitinoPartitionsNeverFallbackToHiveServer2Provider(t *testing.T) {
	direct := &fakeMetadataProvider{
		source:     MetadataSourceJDBC,
		engine:     "hive",
		partitions: []PartitionMetadata{{Name: "day=2026-08-08"}},
	}
	config := MetadataResolverConfig{
		Mode:   GravitinoThenDirect,
		Direct: &DirectMetadataConfig{Catalog: "cat", Engine: EngineHive, Host: "hive"},
		Gravitino: &GravitinoMetadataConfig{
			Connection: GravitinoConfig{URI: "http://gravitino"}, Metalake: "lake",
		},
	}
	resolver, err := NewMetadataResolver(
		config,
		&fakeMetadataProvider{source: MetadataSourceGravitino, engine: "gravitino",
			failure: &MetadataError{Class: MetadataUnavailable, Msg: "unsupported"}},
		direct,
	)
	if err != nil {
		t.Fatal(err)
	}
	_, err = resolver.ListPartitions(context.Background(), "cat", "default", "events", 10)
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataUnavailable {
		t.Fatalf("expected Gravitino UNAVAILABLE without fallback, got %v", err)
	}
	if direct.callCount() != 0 {
		t.Fatalf("direct partition provider was called %d times", direct.callCount())
	}
}

func TestListPartitionsValidatesMaximumBeforeCallingProviders(t *testing.T) {
	primary := &fakeMetadataProvider{source: MetadataSourceGravitino, engine: "gravitino"}
	direct := &fakeMetadataProvider{source: MetadataSourceJDBC, engine: "mysql"}
	resolver, err := NewMetadataResolver(resolverConfig(GravitinoThenDirect), primary, direct)
	if err != nil {
		t.Fatal(err)
	}

	_, err = resolver.ListPartitions(context.Background(), "cat", "default", "events", 0)
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataInvalidRequest {
		t.Fatalf("expected INVALID_REQUEST, got %v", err)
	}
	if primary.callCount() != 0 || direct.callCount() != 0 {
		t.Fatalf("invalid maximum reached providers: primary=%d direct=%d",
			primary.callCount(), direct.callCount())
	}
}

func TestMetadataResolverReportsBothFailures(t *testing.T) {
	primary := &fakeMetadataProvider{source: MetadataSourceGravitino, engine: "gravitino", failure: &MetadataError{Class: MetadataNetwork, Msg: "primary down"}}
	direct := &fakeMetadataProvider{source: MetadataSourceJDBC, engine: "mysql", failure: &MetadataError{Class: MetadataPermission, Msg: "direct denied"}}
	resolver, err := NewMetadataResolver(
		resolverConfig(GravitinoThenDirect),
		primary,
		direct,
	)
	if err != nil {
		t.Fatal(err)
	}
	_, err = resolver.ListSchemas(context.Background(), "cat")
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataPermission {
		t.Fatalf("expected direct permission class, got %v", err)
	}
	if !errors.Is(err, primary.failure) || !errors.Is(err, direct.failure) {
		t.Fatalf("combined error did not preserve both causes: %v", err)
	}
	if metadataErr.Msg != "Gravitino metadata failed (NETWORK): primary down; direct metadata failed (PERMISSION): direct denied" {
		t.Fatalf("combined error exposed an unsafe summary: %q", metadataErr.Msg)
	}
}

func TestCombinedMetadataErrorRedactsCredentialFormats(t *testing.T) {
	cases := []struct{ message, secret string }{
		{"postgres://alice:secret_uri@db.example/test", "secret_uri"},
		{"mysql://alice:secret_mysql@db.example/test", "secret_mysql"},
		{"alice:secret_dsn@tcp(db.example:3306)/test", "secret_dsn"},
		{"password='secret spaced value'", "secret spaced value"},
		{"Authorization: Bearer secret_bearer", "secret_bearer"},
	}
	for _, test := range cases {
		t.Run(test.secret, func(t *testing.T) {
			original := errors.New(test.message)
			primary := &MetadataError{Class: MetadataNetwork, Msg: "primary unavailable"}
			direct := &MetadataError{Class: MetadataUnknown, Msg: "database metadata request failed", Cause: original}
			combined := combinedMetadataError(primary, direct)
			if strings.Contains(combined.Error(), test.secret) || !strings.Contains(combined.Error(), "***") {
				t.Fatalf("credential was not redacted: %q", combined.Error())
			}
			if !errors.Is(combined, original) || combined.Class != MetadataUnknown {
				t.Fatalf("error classification or cause changed: %v", combined)
			}
		})
	}
}

func TestMetadataResolverRejectsUnsafeBindings(t *testing.T) {
	primary := &fakeMetadataProvider{source: MetadataSourceGravitino, engine: "gravitino"}
	direct := &fakeMetadataProvider{source: MetadataSourceJDBC, engine: "postgresql"}
	_, err := NewMetadataResolver(
		resolverConfig(GravitinoThenDirect),
		primary,
		direct,
	)
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataInvalidConfig {
		t.Fatalf("expected engine mismatch to fail closed, got %v", err)
	}
}

func TestMetadataResolverTreatsDorisInstanceAsCanonicalDoris(t *testing.T) {
	provider := &fakeMetadataProvider{source: MetadataSourceJDBC, engine: "doris"}
	resolver, err := NewMetadataResolver(MetadataResolverConfig{
		Mode: DirectOnly,
		Direct: &DirectMetadataConfig{
			Catalog: "cat", Engine: "doris-instance", Host: "database",
		},
	}, nil, provider)
	if err != nil {
		t.Fatal(err)
	}
	properties, err := resolver.GetCatalogProperties(context.Background(), "cat")
	if err != nil || properties.Data["engine"] != "doris" {
		t.Fatalf("unexpected canonical Doris properties: %#v, %v", properties, err)
	}
}

func TestMetadataResolverListCatalogsModesAndFallback(t *testing.T) {
	ctx := context.Background()
	direct := &fakeMetadataProvider{source: MetadataSourceJDBC, engine: "mysql"}
	directResolver, err := NewMetadataResolver(resolverConfig(DirectOnly), nil, direct)
	if err != nil {
		t.Fatal(err)
	}
	directResult, err := directResolver.ListCatalogs(ctx)
	if err != nil || len(directResult.Data) != 1 || directResult.Data[0].Name != "cat" {
		t.Fatalf("unexpected direct catalogs: %#v, %v", directResult, err)
	}

	primary := &fakeMetadataProvider{source: MetadataSourceGravitino, engine: "gravitino",
		catalogs: []CatalogMetadata{{Name: "z"}, {Name: "cat"}, {Name: "a"}}}
	gravitinoResolver, err := NewMetadataResolver(resolverConfig(GravitinoOnly), primary, nil)
	if err != nil {
		t.Fatal(err)
	}
	all, err := gravitinoResolver.ListCatalogs(ctx)
	if err != nil || len(all.Data) != 3 || all.Data[0].Name != "a" || all.Data[2].Name != "z" {
		t.Fatalf("unexpected Gravitino catalogs: %#v, %v", all, err)
	}

	fallbackPrimary := &fakeMetadataProvider{source: MetadataSourceGravitino, engine: "gravitino",
		failure: &MetadataError{Class: MetadataNetwork, Msg: "offline"}}
	fallbackResolver, err := NewMetadataResolver(
		resolverConfig(GravitinoThenDirect), fallbackPrimary, direct)
	if err != nil {
		t.Fatal(err)
	}
	fallback, err := fallbackResolver.ListCatalogs(ctx)
	if err != nil || !fallback.Fallback || fallback.Source != MetadataSourceJDBC ||
		len(fallback.Data) != 1 || fallback.Data[0].Name != "cat" {
		t.Fatalf("unexpected fallback catalogs: %#v, %v", fallback, err)
	}

	primary.failure = nil
	primary.catalogs = []CatalogMetadata{{Name: "other"}}
	notFoundResolver, err := NewMetadataResolver(resolverConfig(GravitinoThenDirect), primary, direct)
	if err != nil {
		t.Fatal(err)
	}
	_, err = notFoundResolver.ListCatalogs(ctx)
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataNotFound {
		t.Fatalf("missing bound catalog must not fallback: %v", err)
	}
}

func TestMetadataResolverMissingCatalogFailsClosed(t *testing.T) {
	resolver, err := NewMetadataResolver(resolverConfig(DirectOnly), nil,
		&fakeMetadataProvider{source: MetadataSourceJDBC, engine: "mysql"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = resolver.ListSchemas(context.Background(), "missing")
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataNotFound {
		t.Fatalf("unexpected missing-catalog error: %v", err)
	}
}

func errorsAs(err error, target any) bool {
	return errors.As(err, target)
}
