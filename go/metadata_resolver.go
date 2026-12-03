package unifiedquery

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jiangxt2/unified-query/go/v2/internal/dorisendpoints"
)

type FallbackStrategy string

const (
	GravitinoOnly       FallbackStrategy = "GRAVITINO_ONLY"
	DirectOnly          FallbackStrategy = "DIRECT_ONLY"
	GravitinoThenDirect FallbackStrategy = "GRAVITINO_THEN_DIRECT"
)

type MetadataResolverConfig struct {
	Mode      FallbackStrategy         `json:"mode"`
	Direct    *DirectMetadataConfig    `json:"direct,omitempty"`
	Gravitino *GravitinoMetadataConfig `json:"gravitino,omitempty"`
}

func (c MetadataResolverConfig) String() string {
	return fmt.Sprintf(
		"MetadataResolverConfig{Mode:%q Direct:%v Gravitino:%v}",
		c.Mode, c.Direct, c.Gravitino,
	)
}

// ParseMetadataResolverConfigJSON parses the resolver-level structured source
// configuration. It does not create clients or database pools.
func ParseMetadataResolverConfigJSON(data []byte) (MetadataResolverConfig, error) {
	var object map[string]json.RawMessage
	if err := json.Unmarshal(data, &object); err != nil {
		return MetadataResolverConfig{}, &MetadataError{
			Class: MetadataInvalidConfig, Msg: "invalid metadata resolver JSON", Cause: err,
		}
	}
	section := data
	if metadata, exists := object["metadata"]; exists {
		if len(object) != 1 || bytes.Equal(bytes.TrimSpace(metadata), []byte("null")) {
			return MetadataResolverConfig{}, invalidResolverConfig("metadata JSON envelope must contain exactly one non-null metadata section")
		}
		section = metadata
	}
	var config MetadataResolverConfig
	if err := decodeStrictJSON(section, &config); err != nil {
		return MetadataResolverConfig{}, &MetadataError{
			Class: MetadataInvalidConfig, Msg: "invalid metadata resolver section", Cause: err,
		}
	}
	config.Mode = FallbackStrategy(strings.ToUpper(strings.TrimSpace(string(config.Mode))))
	if err := ValidateMetadataResolverConfig(config); err != nil {
		return MetadataResolverConfig{}, err
	}
	return config, nil
}

func decodeStrictJSON(data []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return errors.New("multiple JSON values are not allowed")
		}
		return err
	}
	return nil
}

func LoadMetadataResolverConfigEnv(variable string) (MetadataResolverConfig, error) {
	if strings.TrimSpace(variable) == "" {
		variable = "UQ_METADATA_CONFIG"
	}
	value, exists := os.LookupEnv(variable)
	if !exists || strings.TrimSpace(value) == "" {
		return MetadataResolverConfig{}, &MetadataError{
			Class: MetadataInvalidConfig, Msg: fmt.Sprintf("environment variable %s is not set", variable),
		}
	}
	return ParseMetadataResolverConfigJSON([]byte(value))
}

type MetadataResolver struct {
	config         MetadataResolverConfig
	logicalCatalog string
	gravitino      MetadataProvider
	direct         MetadataProvider
	closeOnce      sync.Once
	closeErr       error
}

// ValidateMetadataResolverConfig performs structural validation without opening
// any external client or database resource.
func ValidateMetadataResolverConfig(config MetadataResolverConfig) error {
	mode := FallbackStrategy(strings.ToUpper(strings.TrimSpace(string(config.Mode))))
	switch mode {
	case DirectOnly:
		if config.Direct == nil {
			return invalidResolverConfig("DIRECT_ONLY requires direct metadata configuration")
		}
	case GravitinoOnly:
		if config.Gravitino == nil {
			return invalidResolverConfig("GRAVITINO_ONLY requires Gravitino metadata configuration")
		}
	case GravitinoThenDirect:
		if config.Direct == nil || config.Gravitino == nil {
			return invalidResolverConfig("GRAVITINO_THEN_DIRECT requires both direct and Gravitino metadata configuration")
		}
	default:
		return invalidResolverConfig(fmt.Sprintf("unsupported metadata mode %q", config.Mode))
	}
	if config.Direct != nil {
		engine := config.Direct.Engine.Canonical()
		switch engine {
		case EngineClickHouse, EngineDoris, EngineMySQL, EnginePostgreSQL, EngineHive:
		default:
			return invalidResolverConfig(fmt.Sprintf("unsupported direct metadata engine %q", config.Direct.Engine))
		}
		if strings.TrimSpace(config.Direct.Host) == "" {
			return invalidResolverConfig("direct metadata host must not be empty")
		}
		if config.Direct.Port < 0 || config.Direct.Port > 65535 {
			return invalidResolverConfig("direct metadata port must be between 1 and 65535 when provided")
		}
		if engine == EngineDoris {
			if _, err := dorisendpoints.Parse(config.Direct.Host, config.Direct.Port); err != nil {
				return invalidResolverConfig(err.Error())
			}
		}
		if config.Direct.Catalog != "" && strings.TrimSpace(config.Direct.Catalog) == "" {
			return invalidResolverConfig("direct metadata catalog must not be blank")
		}
		if catalog := strings.TrimSpace(config.Direct.Catalog); catalog != "" {
			if err := validateResolverCatalog(catalog); err != nil {
				return err
			}
		}
		if engine == EngineHive {
			if mechanism := strings.ToUpper(strings.TrimSpace(config.Direct.AuthMechanism)); mechanism != "" &&
				mechanism != "PLAIN" && mechanism != "NOSASL" {
				return invalidResolverConfig("HiveServer2 auth mechanism must be PLAIN or NOSASL")
			}
			if transport := strings.ToLower(strings.TrimSpace(config.Direct.TransportMode)); transport != "" &&
				transport != "binary" && transport != "http" {
				return invalidResolverConfig("HiveServer2 transport mode must be binary or http")
			}
			if config.Direct.ConnectTimeout < 0 || config.Direct.OperationTimeout < 0 {
				return invalidResolverConfig("HiveServer2 timeouts must not be negative")
			}
			if config.Direct.ConnectTimeoutSeconds < 0 || config.Direct.OperationTimeoutSeconds < 0 {
				return invalidResolverConfig("HiveServer2 timeout seconds must not be negative")
			}
			if config.Direct.QueryTimeoutSeconds < 0 {
				return invalidResolverConfig("HiveServer2 query timeout seconds must not be negative")
			}
			if config.Direct.ConnectTimeoutSeconds > 0 && config.Direct.ConnectTimeout > 0 &&
				config.Direct.ConnectTimeout != time.Duration(config.Direct.ConnectTimeoutSeconds)*time.Second {
				return invalidResolverConfig("HiveServer2 connect timeout aliases must match")
			}
			if config.Direct.OperationTimeoutSeconds > 0 && config.Direct.QueryTimeoutSeconds > 0 &&
				config.Direct.OperationTimeoutSeconds != config.Direct.QueryTimeoutSeconds {
				return invalidResolverConfig("HiveServer2 operation timeout aliases must match")
			}
			if config.Direct.OperationTimeoutSeconds > 0 && config.Direct.OperationTimeout > 0 &&
				config.Direct.OperationTimeout != time.Duration(config.Direct.OperationTimeoutSeconds)*time.Second {
				return invalidResolverConfig("HiveServer2 operation timeout aliases must match")
			}
		}
	}
	if config.Gravitino != nil {
		connection := config.Gravitino.Connection.normalize()
		uri := strings.TrimSpace(connection.URI)
		if uri == "" {
			return invalidResolverConfig("Gravitino endpoint must provide URI or host and port")
		}
		parsed, parseErr := url.Parse(uri)
		if !isValidGravitinoResolverURL(parsed, parseErr) {
			return invalidResolverConfig("Gravitino endpoint must be an absolute HTTP(S) URL with a host")
		}
		if config.Gravitino.Connection.HTTPTimeout < 0 {
			return invalidResolverConfig("Gravitino HTTP timeout must not be negative")
		}
		if config.Gravitino.Connection.HTTPTimeoutSeconds < 0 {
			return invalidResolverConfig("Gravitino HTTP timeout must not be negative")
		}
		if strings.TrimSpace(config.Gravitino.Metalake) == "" {
			return invalidResolverConfig("Gravitino metalake must not be empty")
		}
	}
	return nil
}

func invalidResolverConfig(message string) *MetadataError {
	return &MetadataError{Class: MetadataInvalidConfig, Msg: message}
}

func validateResolverCatalog(value string) error {
	for _, char := range value {
		if char == '_' || char == '-' || char == '$' || char == '.' ||
			char >= '0' && char <= '9' || char >= 'a' && char <= 'z' ||
			char >= 'A' && char <= 'Z' {
			continue
		}
		return invalidResolverConfig(fmt.Sprintf("invalid direct metadata catalog %q", value))
	}
	return nil
}

// NewMetadataResolver wires already-created providers into the unified routing
// contract. Application code should normally use metadatafactory.NewResolver.
func NewMetadataResolver(
	config MetadataResolverConfig,
	gravitino MetadataProvider,
	direct MetadataProvider,
) (*MetadataResolver, error) {
	config.Mode = FallbackStrategy(strings.ToUpper(strings.TrimSpace(string(config.Mode))))
	if err := ValidateMetadataResolverConfig(config); err != nil {
		return nil, err
	}
	if metadataProviderIsNil(gravitino) {
		gravitino = nil
	}
	if metadataProviderIsNil(direct) {
		direct = nil
	}
	if config.Mode != DirectOnly && gravitino == nil {
		return nil, invalidResolverConfig("configured mode requires a Gravitino metadata provider")
	}
	if config.Mode != GravitinoOnly && direct == nil {
		return nil, invalidResolverConfig("configured mode requires a direct metadata provider")
	}
	logicalCatalog := ""
	if config.Direct != nil {
		logicalCatalog = strings.TrimSpace(config.Direct.Catalog)
		if logicalCatalog == "" {
			logicalCatalog = string(config.Direct.Engine.Canonical())
		}
		if direct != nil && MetadataEngine(direct.Engine()).Canonical() != config.Direct.Engine.Canonical() {
			return nil, invalidResolverConfig(fmt.Sprintf(
				"direct provider engine %q does not match configured engine %q",
				direct.Engine(), config.Direct.Engine))
		}
	}
	return &MetadataResolver{
		config: config, logicalCatalog: logicalCatalog, gravitino: gravitino, direct: direct,
	}, nil
}

func (r *MetadataResolver) ListCatalogs(ctx context.Context) (MetadataResult[[]CatalogMetadata], error) {
	switch r.config.Mode {
	case DirectOnly:
		return r.executeDirectCatalogs(ctx, false, "")
	case GravitinoOnly:
		return executeMetadata(r.gravitino, "", false, "", func(p MetadataProvider, _ string) ([]CatalogMetadata, error) {
			values, err := p.ListCatalogs(ctx)
			sort.Slice(values, func(i, j int) bool { return values[i].Name < values[j].Name })
			return values, err
		})
	case GravitinoThenDirect:
		result, err := executeMetadata(r.gravitino, r.logicalCatalog, false, "", func(p MetadataProvider, catalog string) ([]CatalogMetadata, error) {
			if bound, ok := p.(*GravitinoMetadataProvider); ok {
				values, listErr := bound.listBoundCatalogs(ctx, catalog)
				if listErr != nil {
					return nil, listErr
				}
				values[0].Name = r.logicalCatalog
				return values, nil
			}
			values, listErr := p.ListCatalogs(ctx)
			if listErr != nil {
				return nil, listErr
			}
			for _, value := range values {
				if value.Name == catalog {
					value.Name = r.logicalCatalog
					return []CatalogMetadata{value}, nil
				}
			}
			return nil, &MetadataError{Class: MetadataNotFound,
				Msg: fmt.Sprintf("Gravitino catalog %q does not exist", catalog)}
		})
		if err == nil {
			return result, nil
		}
		primary := classifyMetadataError(err)
		if !primary.Class.AllowsFallback() {
			return MetadataResult[[]CatalogMetadata]{}, primary
		}
		return r.executeDirectCatalogs(ctx, true,
			fmt.Sprintf("%s: Gravitino metadata request failed", primary.Class), primary)
	default:
		return MetadataResult[[]CatalogMetadata]{}, invalidResolverConfig("unsupported metadata mode")
	}
}

func (r *MetadataResolver) executeDirectCatalogs(
	ctx context.Context,
	fallback bool,
	reason string,
	primary ...*MetadataError,
) (MetadataResult[[]CatalogMetadata], error) {
	result, err := executeMetadata(r.direct, r.logicalCatalog, fallback, reason,
		func(p MetadataProvider, catalog string) ([]CatalogMetadata, error) {
			values, listErr := p.ListCatalogs(ctx)
			if listErr != nil {
				return nil, listErr
			}
			if len(values) != 1 || values[0].Name != catalog {
				return nil, &MetadataError{Class: MetadataMapping,
					Msg: fmt.Sprintf("direct provider must return exactly logical catalog %q", catalog)}
			}
			values[0].Name = r.logicalCatalog
			return values, nil
		})
	if err == nil || len(primary) == 0 {
		return result, err
	}
	return MetadataResult[[]CatalogMetadata]{}, combinedMetadataError(primary[0], classifyMetadataError(err))
}

func (r *MetadataResolver) ListSchemas(
	ctx context.Context,
	catalog string,
	includeSystemSchemas ...bool,
) (MetadataResult[[]SchemaMetadata], error) {
	include, err := ResolveIncludeSystemSchemas(includeSystemSchemas...)
	if err != nil {
		return MetadataResult[[]SchemaMetadata]{}, err
	}
	return resolveMetadata(r, catalog, func(p MetadataProvider, effective string) ([]SchemaMetadata, error) {
		values, err := p.ListSchemas(ctx, effective, include)
		sort.Slice(values, func(i, j int) bool { return values[i].Name < values[j].Name })
		return values, err
	})
}

// ListDatabasePrivileges returns one database-wide privilege record per visible schema.
func (r *MetadataResolver) ListDatabasePrivileges(ctx context.Context, catalog string) (MetadataResult[[]DatabasePrivilegeMetadata], error) {
	return resolveMetadata(r, catalog, func(p MetadataProvider, effective string) ([]DatabasePrivilegeMetadata, error) {
		values, err := p.ListDatabasePrivileges(ctx, effective)
		if err != nil {
			return nil, err
		}
		for index := range values {
			values[index].Catalog = catalog
		}
		sort.Slice(values, func(i, j int) bool { return values[i].Name < values[j].Name })
		return values, nil
	})
}

func (r *MetadataResolver) ListTables(ctx context.Context, catalog, schema string) (MetadataResult[[]TableMetadata], error) {
	return resolveMetadata(r, catalog, func(p MetadataProvider, effective string) ([]TableMetadata, error) {
		values, err := p.ListTables(ctx, effective, schema)
		sort.Slice(values, func(i, j int) bool { return values[i].Name < values[j].Name })
		return values, err
	})
}

func (r *MetadataResolver) LoadTable(ctx context.Context, catalog, schema, table string) (MetadataResult[*TableMetadata], error) {
	return resolveMetadata(r, catalog, func(p MetadataProvider, effective string) (*TableMetadata, error) {
		return p.LoadTable(ctx, effective, schema, table)
	})
}

func (r *MetadataResolver) ListColumns(ctx context.Context, catalog, schema, table string) (MetadataResult[[]ColumnMetadata], error) {
	return resolveMetadata(r, catalog, func(p MetadataProvider, effective string) ([]ColumnMetadata, error) {
		values, err := p.ListColumns(ctx, effective, schema, table)
		sort.Slice(values, func(i, j int) bool {
			if values[i].OrdinalPosition == values[j].OrdinalPosition {
				return values[i].Name < values[j].Name
			}
			return values[i].OrdinalPosition < values[j].OrdinalPosition
		})
		return values, err
	})
}

func (r *MetadataResolver) GetCatalogProperties(ctx context.Context, catalog string) (MetadataResult[map[string]string], error) {
	return resolveMetadata(r, catalog, func(p MetadataProvider, effective string) (map[string]string, error) {
		return p.GetCatalogProperties(ctx, effective)
	})
}

func (r *MetadataResolver) ListPartitions(ctx context.Context, catalog, schema, table string, maximum int) (MetadataResult[[]PartitionMetadata], error) {
	var zero MetadataResult[[]PartitionMetadata]
	if maximum <= 0 {
		return zero, &MetadataError{Class: MetadataInvalidRequest, Msg: "maximum must be greater than zero"}
	}
	if r.config.Mode != GravitinoOnly && catalog != r.logicalCatalog {
		return zero, &MetadataError{Class: MetadataNotFound,
			Msg: fmt.Sprintf("catalog %q is not bound to resolver catalog %q", catalog, r.logicalCatalog)}
	}
	provider := r.gravitino
	effectiveCatalog := catalog
	if r.config.Mode == DirectOnly {
		provider = r.direct
		effectiveCatalog = r.logicalCatalog
	}
	return executeMetadata(provider, effectiveCatalog, false, "", func(p MetadataProvider, effective string) ([]PartitionMetadata, error) {
		values, err := p.ListPartitions(ctx, effective, schema, table, maximum)
		sort.Slice(values, func(i, j int) bool { return values[i].Name < values[j].Name })
		return values, err
	})
}

func resolveMetadata[T any](r *MetadataResolver, catalog string, call func(MetadataProvider, string) (T, error)) (MetadataResult[T], error) {
	var zero MetadataResult[T]
	if r.config.Mode != GravitinoOnly && catalog != r.logicalCatalog {
		return zero, &MetadataError{Class: MetadataNotFound,
			Msg: fmt.Sprintf("catalog %q is not bound to resolver catalog %q", catalog, r.logicalCatalog)}
	}
	if r.config.Mode == DirectOnly {
		return executeMetadata(r.direct, r.logicalCatalog, false, "", call)
	}
	result, err := executeMetadata(r.gravitino, catalog, false, "", call)
	if err == nil {
		return result, nil
	}
	primaryErr := classifyMetadataError(err)
	if r.config.Mode != GravitinoThenDirect || !primaryErr.Class.AllowsFallback() {
		return zero, primaryErr
	}
	result, directErr := executeMetadata(r.direct, r.logicalCatalog, true,
		fmt.Sprintf("%s: Gravitino metadata request failed", primaryErr.Class), call)
	if directErr == nil {
		return result, nil
	}
	classifiedDirect := classifyMetadataError(directErr)
	return zero, combinedMetadataError(primaryErr, classifiedDirect)
}

func combinedMetadataError(primary, direct *MetadataError) *MetadataError {
	return &MetadataError{
		Class: direct.Class,
		Msg: fmt.Sprintf("Gravitino metadata failed (%s): %s; direct metadata failed (%s): %s",
			primary.Class, safeMetadataErrorMessage(primary), direct.Class, safeMetadataErrorMessage(direct)),
		Cause: errors.Join(primary, direct),
	}
}

func executeMetadata[T any](provider MetadataProvider, catalog string, fallback bool, fallbackReason string, call func(MetadataProvider, string) (T, error)) (MetadataResult[T], error) {
	var zero MetadataResult[T]
	value, err := call(provider, catalog)
	if err != nil {
		return zero, classifyMetadataError(err)
	}
	return MetadataResult[T]{Data: value, Source: provider.Source(), Fallback: fallback, FallbackReason: fallbackReason}, nil
}

func (r *MetadataResolver) Close() error {
	r.closeOnce.Do(func() {
		seen := make(map[providerKey]struct{})
		providers := []MetadataProvider{r.gravitino, r.direct}
		var closeErrors []error
		for _, provider := range providers {
			if metadataProviderIsNil(provider) {
				continue
			}
			if key, ok := metadataProviderKey(provider); ok {
				if _, duplicate := seen[key]; duplicate {
					continue
				}
				seen[key] = struct{}{}
			}
			if err := provider.Close(); err != nil {
				closeErrors = append(closeErrors, err)
			}
		}
		r.closeErr = errors.Join(closeErrors...)
	})
	return r.closeErr
}

type providerKey struct {
	typeName string
	pointer  uintptr
}

func metadataProviderKey(provider MetadataProvider) (providerKey, bool) {
	value := reflect.ValueOf(provider)
	if !value.IsValid() || (value.Kind() != reflect.Pointer && value.Kind() != reflect.Map && value.Kind() != reflect.Slice && value.Kind() != reflect.Func && value.Kind() != reflect.Chan) {
		return providerKey{}, false
	}
	if value.IsNil() {
		return providerKey{}, false
	}
	return providerKey{typeName: value.Type().String(), pointer: value.Pointer()}, true
}

func metadataProviderIsNil(provider MetadataProvider) bool {
	if provider == nil {
		return true
	}
	value := reflect.ValueOf(provider)
	switch value.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan, reflect.Interface:
		return value.IsNil()
	default:
		return false
	}
}
