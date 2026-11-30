package unifiedquery

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"syscall"
)

// GravitinoMetadataProvider adapts the existing GravitinoClient without changing
// its public JSON/Go models or legacy traversal methods.
type GravitinoMetadataProvider struct {
	Client   *GravitinoClient
	Metalake string
}

func (p *GravitinoMetadataProvider) Source() MetadataSource { return MetadataSourceGravitino }
func (p *GravitinoMetadataProvider) Engine() string         { return "gravitino" }

func (p *GravitinoMetadataProvider) ListCatalogs(ctx context.Context) ([]CatalogMetadata, error) {
	client, err := p.requireClient()
	if err != nil {
		return nil, err
	}
	values, err := client.ListCatalogs(ctx, p.Metalake)
	if err != nil {
		return nil, classifyGravitinoMetadataError(err)
	}
	result := make([]CatalogMetadata, len(values))
	for i, value := range values {
		result[i], err = p.completeCatalogMetadata(ctx, client, value)
		if err != nil {
			return nil, err
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}

// listBoundCatalogs keeps fallback lookup scoped to the resolver's logical
// catalog. A metalake may contain catalogs whose detail endpoint is not
// readable by the current identity; unrelated failures must not block the
// catalog that this resolver is bound to.
func (p *GravitinoMetadataProvider) listBoundCatalogs(
	ctx context.Context,
	catalog string,
) ([]CatalogMetadata, error) {
	client, err := p.requireClient()
	if err != nil {
		return nil, err
	}
	values, err := client.ListCatalogs(ctx, p.Metalake)
	if err != nil {
		return nil, classifyGravitinoMetadataError(err)
	}
	for _, value := range values {
		if value.Name != catalog {
			continue
		}
		completed, completeErr := p.completeCatalogMetadata(ctx, client, value)
		if completeErr != nil {
			return nil, completeErr
		}
		return []CatalogMetadata{completed}, nil
	}
	return nil, &MetadataError{Class: MetadataNotFound,
		Msg: fmt.Sprintf("Gravitino catalog %q does not exist", catalog)}
}

func (p *GravitinoMetadataProvider) completeCatalogMetadata(
	ctx context.Context,
	client *GravitinoClient,
	value CatalogInfo,
) (CatalogMetadata, error) {
	if strings.TrimSpace(value.CatalogType) == "" || strings.TrimSpace(value.Provider) == "" {
		detail, loadErr := client.LoadCatalog(ctx, p.Metalake, value.Name)
		if loadErr != nil {
			return CatalogMetadata{}, classifyGravitinoMetadataError(loadErr)
		}
		if detail.Name != value.Name {
			return CatalogMetadata{}, gravitinoMappingError(
				fmt.Sprintf("Gravitino catalog detail name %q does not match listed catalog %q", detail.Name, value.Name), nil)
		}
		value.CatalogType = detail.CatalogType
		value.Provider = detail.Provider
	}
	return CatalogMetadata{Name: value.Name, Type: value.CatalogType, Provider: value.Provider}, nil
}

func (p *GravitinoMetadataProvider) ListSchemas(
	ctx context.Context,
	catalog string,
	includeSystemSchemas ...bool,
) ([]SchemaMetadata, error) {
	includeSystem, err := ResolveIncludeSystemSchemas(includeSystemSchemas...)
	if err != nil {
		return nil, err
	}
	client, err := p.requireClient()
	if err != nil {
		return nil, err
	}
	var engine MetadataEngine
	if !includeSystem {
		catalogInfo, loadErr := client.LoadCatalog(ctx, p.Metalake, catalog)
		if loadErr != nil {
			return nil, classifyGravitinoMetadataError(loadErr)
		}
		engine, err = gravitinoCatalogSchemaEngine(catalogInfo)
		if err != nil {
			return nil, err
		}
	}
	values, err := client.ListSchemas(ctx, p.Metalake, catalog)
	if err != nil {
		return nil, classifyGravitinoMetadataError(err)
	}
	result := make([]SchemaMetadata, 0, len(values))
	for _, value := range values {
		if !includeSystem && IsSystemSchema(string(engine), value.Name) {
			continue
		}
		result = append(result, SchemaMetadata{Catalog: catalog, Name: value.Name})
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}

func gravitinoCatalogSchemaEngine(catalog CatalogInfo) (MetadataEngine, error) {
	if !strings.EqualFold(strings.TrimSpace(catalog.CatalogType), "RELATIONAL") {
		return "", &MetadataError{Class: MetadataMapping,
			Msg: fmt.Sprintf("Gravitino catalog %q type %q is not relational",
				catalog.Name, catalog.CatalogType)}
	}
	provider := strings.ToLower(strings.TrimSpace(catalog.Provider))
	provider = strings.TrimPrefix(provider, "jdbc-")
	provider = strings.TrimPrefix(provider, "jdbc_")
	switch provider {
	case string(EngineClickHouse):
		return EngineClickHouse, nil
	case string(EngineDoris):
		return EngineDoris, nil
	case string(EngineMySQL):
		return EngineMySQL, nil
	case string(EnginePostgreSQL):
		return EnginePostgreSQL, nil
	case string(EngineHive):
		return EngineHive, nil
	case "lakehouse-generic", "lakehouse-iceberg":
		// Gravitino owns the visible namespace for these relational catalogs;
		// there is no direct database system-schema rule to apply.
		return "", nil
	case "postgres":
		return EnginePostgreSQL, nil
	default:
		return "", &MetadataError{Class: MetadataMapping,
			Msg: fmt.Sprintf("Gravitino catalog %q provider %q cannot be mapped to a supported metadata engine",
				catalog.Name, catalog.Provider)}
	}
}

func (p *GravitinoMetadataProvider) ListTables(ctx context.Context, catalog, schema string) ([]TableMetadata, error) {
	client, err := p.requireClient()
	if err != nil {
		return nil, err
	}
	values, err := client.ListTables(ctx, p.Metalake, catalog, schema)
	if err != nil {
		return nil, classifyGravitinoMetadataError(err)
	}
	result := make([]TableMetadata, len(values))
	for i, value := range values {
		result[i] = TableMetadata{Catalog: catalog, Schema: schema, Name: value.Name, Type: "TABLE"}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}

func (p *GravitinoMetadataProvider) LoadTable(ctx context.Context, catalog, schema, table string) (*TableMetadata, error) {
	client, err := p.requireClient()
	if err != nil {
		return nil, err
	}
	value, err := client.loadTableDetailWithPartitions(ctx, p.Metalake, catalog, schema, table, true)
	if err != nil {
		return nil, classifyGravitinoMetadataError(err)
	}
	if value.Name != table {
		return nil, gravitinoMappingError(
			fmt.Sprintf("Gravitino table detail name %q does not match requested table %q", value.Name, table), nil)
	}
	columns := make([]ColumnMetadata, len(value.Columns))
	properties := filterCatalogProperties(value.Properties)
	knownColumns := make(map[string]struct{}, len(value.Columns))
	for i, column := range value.Columns {
		columns[i] = ColumnMetadata{
			Name: column.Name, DataType: column.Type.String, Nullable: column.Nullable,
			Comment: column.Comment, OrdinalPosition: i + 1,
		}
		knownColumns[column.Name] = struct{}{}
	}
	partitionColumns := make(map[string]struct{}, len(value.PartitionFields))
	for _, field := range value.PartitionFields {
		partitionColumns[field[0]] = struct{}{}
	}
	for name := range partitionColumns {
		if _, exists := knownColumns[name]; !exists {
			return nil, gravitinoMappingError(
				fmt.Sprintf("Gravitino table %q partitioning references unknown top-level column %q", table, name), nil)
		}
	}
	partitionKeys := make([]ColumnMetadata, 0, len(partitionColumns))
	for i := range columns {
		if _, partitioned := partitionColumns[columns[i].Name]; partitioned {
			columns[i].PartitionKey = true
			partitionKeys = append(partitionKeys, columns[i])
		}
	}
	return &TableMetadata{
		Catalog: catalog, Schema: schema, Name: value.Name, Comment: value.Comment,
		Location: properties["location"], StorageFormat: properties["format"], Properties: properties,
		Type: "TABLE", Columns: columns, PartitionKeys: partitionKeys,
	}, nil
}

func (p *GravitinoMetadataProvider) ListColumns(ctx context.Context, catalog, schema, table string) ([]ColumnMetadata, error) {
	loaded, err := p.LoadTable(ctx, catalog, schema, table)
	if err != nil {
		return nil, err
	}
	return loaded.Columns, nil
}

func (p *GravitinoMetadataProvider) ListPartitions(
	ctx context.Context,
	catalog, schema, table string,
	maximum int,
) ([]PartitionMetadata, error) {
	if maximum <= 0 {
		return nil, &MetadataError{Class: MetadataInvalidRequest, Msg: "maximum must be greater than zero"}
	}
	client, err := p.requireClient()
	if err != nil {
		return nil, err
	}
	values, err := client.listPartitionDetails(ctx, p.Metalake, catalog, schema, table)
	if err != nil {
		return nil, classifyGravitinoMetadataError(err)
	}
	result := make([]PartitionMetadata, len(values))
	for index, value := range values {
		result[index] = PartitionMetadata{
			Name: value.Name, Values: value.Values, Location: value.Location, Properties: value.Properties,
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	if len(result) > maximum {
		result = result[:maximum]
	}
	return result, nil
}

func (p *GravitinoMetadataProvider) GetCatalogProperties(ctx context.Context, catalog string) (map[string]string, error) {
	client, err := p.requireClient()
	if err != nil {
		return nil, err
	}
	value, err := client.GetCatalogProperties(ctx, p.Metalake, catalog)
	if err != nil {
		return nil, classifyGravitinoMetadataError(err)
	}
	return value, nil
}

func (p *GravitinoMetadataProvider) ListDatabasePrivileges(
	ctx context.Context,
	catalog string,
) ([]DatabasePrivilegeMetadata, error) {
	schemas, err := p.ListSchemas(ctx, catalog, false)
	if err != nil {
		return nil, err
	}
	result := make([]DatabasePrivilegeMetadata, 0, len(schemas))
	for _, schema := range schemas {
		result = append(result, DatabasePrivilegeMetadata{Catalog: catalog, Name: schema.Name})
	}
	return result, nil
}

func (p *GravitinoMetadataProvider) Close() error { return nil }

func (p *GravitinoMetadataProvider) requireClient() (*GravitinoClient, error) {
	if p == nil || p.Client == nil {
		return nil, &MetadataError{
			Class: MetadataInvalidConfig,
			Msg:   "Gravitino metadata provider requires a non-nil client",
		}
	}
	return p.Client, nil
}

func classifyGravitinoMetadataError(err error) *MetadataError {
	var metadataErr *MetadataError
	if errors.As(err, &metadataErr) {
		return metadataErr
	}
	message := err.Error()
	lower := strings.ToLower(message)
	class := MetadataUnknown
	var configErr *gravitinoConfigError
	if errors.As(err, &configErr) {
		return &MetadataError{Class: MetadataInvalidConfig, Msg: fmt.Sprintf("Gravitino metadata: %s", message), Cause: err}
	}
	var httpErr *gravitinoHTTPError
	if errors.As(err, &httpErr) {
		switch httpErr.statusCode {
		case 401:
			class = MetadataAuthentication
		case 403:
			class = MetadataPermission
		case 404:
			class = MetadataNotFound
		case 429:
			class = MetadataOverloaded
		default:
			if httpErr.statusCode >= 400 && httpErr.statusCode < 500 {
				class = MetadataInvalidRequest
			} else if httpErr.statusCode >= 500 && httpErr.statusCode < 600 {
				class = MetadataUnavailable
			}
		}
		return &MetadataError{Class: class, Msg: fmt.Sprintf("Gravitino metadata: %s", message), Cause: err}
	}
	if errors.Is(err, context.Canceled) {
		// Cancellation is a caller decision, not an infrastructure failure. Return
		// immediately so words such as "timeout" in wrapper text cannot enable fallback.
		return &MetadataError{Class: MetadataUnknown, Msg: fmt.Sprintf("Gravitino metadata: %s", message), Cause: err}
	} else if errors.Is(err, context.DeadlineExceeded) {
		class = MetadataTimeout
	} else if errors.Is(err, http.ErrSchemeMismatch) {
		class = MetadataInvalidConfig
	} else if isCertificateError(err) {
		class = MetadataInvalidConfig
	} else if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ECONNREFUSED) {
		class = MetadataNetwork
	} else {
		var dnsErr *net.DNSError
		var operationErr *net.OpError
		var requestErr *url.Error
		var networkErr net.Error
		switch {
		case errors.As(err, &dnsErr):
			class = MetadataNetwork
		case errors.As(err, &operationErr) && operationErr.Timeout():
			class = MetadataTimeout
		case errors.As(err, &operationErr):
			class = MetadataNetwork
		case errors.As(err, &requestErr) && requestErr.Timeout():
			class = MetadataTimeout
		case errors.As(err, &requestErr):
			// url.Error is a generic HTTP wrapper and is not by itself proof of
			// a transient network outage. Known nested causes are handled above.
			class = MetadataUnknown
		case errors.As(err, &networkErr) && networkErr.Timeout():
			class = MetadataTimeout
		case errors.As(err, &networkErr):
			class = MetadataNetwork
		}
	}
	if class != MetadataUnknown {
		return &MetadataError{Class: class, Msg: fmt.Sprintf("Gravitino metadata: %s", message), Cause: err}
	}
	// These legacy text checks only narrow unknown errors to fail-closed classes;
	// fallback-capable transport errors are classified structurally above.
	switch {
	case strings.Contains(lower, "parsing"), strings.Contains(lower, "unrecognized"):
		class = MetadataMapping
	case errorChainContainsAny(
		err,
		"unsupported protocol scheme",
		"missing protocol scheme",
		"invalid url",
		"invalid uri for request",
		"first path segment in url cannot contain colon",
	):
		class = MetadataInvalidConfig
	}
	return &MetadataError{Class: class, Msg: fmt.Sprintf("Gravitino metadata: %s", message), Cause: err}
}

func errorChainContainsAny(err error, fragments ...string) bool {
	for current := err; current != nil; current = errors.Unwrap(current) {
		message := strings.ToLower(current.Error())
		for _, fragment := range fragments {
			if strings.Contains(message, fragment) {
				return true
			}
		}
	}
	return false
}

func isCertificateError(err error) bool {
	var unknownAuthority x509.UnknownAuthorityError
	var hostname x509.HostnameError
	var invalidCertificate x509.CertificateInvalidError
	var systemRoots x509.SystemRootsError
	return errors.As(err, &unknownAuthority) || errors.As(err, &hostname) ||
		errors.As(err, &invalidCertificate) || errors.As(err, &systemRoots)
}
