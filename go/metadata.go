package unifiedquery

import (
	"context"
	"errors"
	"net"
	"regexp"
	"strings"
)

// MetadataSource identifies the remote system that returned the metadata.
type MetadataSource string

const (
	MetadataSourceGravitino MetadataSource = "GRAVITINO"
	MetadataSourceJDBC      MetadataSource = "JDBC"
)

// MetadataErrorClass controls whether a Gravitino error may safely fallback.
type MetadataErrorClass string

const (
	MetadataNetwork        MetadataErrorClass = "NETWORK"
	MetadataTimeout        MetadataErrorClass = "TIMEOUT"
	MetadataUnavailable    MetadataErrorClass = "UNAVAILABLE"
	MetadataOverloaded     MetadataErrorClass = "OVERLOADED"
	MetadataAuthentication MetadataErrorClass = "AUTHENTICATION"
	MetadataPermission     MetadataErrorClass = "PERMISSION"
	MetadataNotFound       MetadataErrorClass = "NOT_FOUND"
	MetadataInvalidRequest MetadataErrorClass = "INVALID_REQUEST"
	MetadataInvalidConfig  MetadataErrorClass = "INVALID_CONFIG"
	MetadataMapping        MetadataErrorClass = "MAPPING"
	MetadataUnknown        MetadataErrorClass = "UNKNOWN"
)

// AllowsFallback returns true only for transient infrastructure failures.
// Authentication, authorization, request, configuration, mapping, cancellation,
// and unknown failures must fail closed instead of querying a direct source.
func (c MetadataErrorClass) AllowsFallback() bool {
	switch c {
	case MetadataNetwork, MetadataTimeout, MetadataUnavailable, MetadataOverloaded:
		return true
	default:
		return false
	}
}

// MetadataError is a stable, language-neutral error classification.
type MetadataError struct {
	Class MetadataErrorClass
	Msg   string
	Cause error
}

func (e *MetadataError) Error() string {
	if e.Msg == "" && e.Cause != nil {
		return safeMetadataErrorMessage(e.Cause)
	}
	return e.Msg
}
func (e *MetadataError) Unwrap() error { return e.Cause }

func classifyMetadataError(err error) *MetadataError {
	if err == nil {
		return nil
	}
	var classified *MetadataError
	if errors.As(err, &classified) {
		return classified
	}
	if errors.Is(err, context.Canceled) {
		return &MetadataError{Class: MetadataUnknown, Msg: safeMetadataErrorMessage(err), Cause: err}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return &MetadataError{Class: MetadataTimeout, Msg: safeMetadataErrorMessage(err), Cause: err}
	}
	var network net.Error
	if errors.As(err, &network) {
		class := MetadataNetwork
		if network.Timeout() {
			class = MetadataTimeout
		}
		return &MetadataError{Class: class, Msg: safeMetadataErrorMessage(err), Cause: err}
	}
	return &MetadataError{Class: MetadataUnknown, Msg: safeMetadataErrorMessage(err), Cause: err}
}

var (
	jdbcURLPattern                 = regexp.MustCompile(`(?i)jdbc:[^\r\n]*`)
	metadataURIUserInfoPattern     = regexp.MustCompile(`(?i)([a-z][a-z0-9+.-]*://)[^/@\s]+@`)
	metadataHTTPQueryPattern       = regexp.MustCompile(`(?i)([a-z][a-z0-9+.-]*://[^?\s]+\?)[^\s]*`)
	metadataDSNUserInfoPattern     = regexp.MustCompile(`(?i)([^\s:@/]+):([^\s]+)@((?:tcp|unix)\()`)
	metadataAuthorizationPattern   = regexp.MustCompile(`(?i)(authorization\s*[:=]\s*(?:bearer|basic)\s+)[^\s,;]+`)
	metadataSensitiveQuotedPattern = regexp.MustCompile(`(?i)((?:password|passwd|pwd|token|secret|credential|apikey|accesskey)[^:=\s]*\s*[:=]\s*)('(?:[^'\\]|\\.|'')*'|"(?:[^"\\]|\\.)*")`)
	metadataSensitivePattern       = regexp.MustCompile(`(?i)((?:password|passwd|pwd|token|secret|credential|apikey|accesskey)[^:=\s]*\s*[:=]\s*)[^\s,;&]+`)
)

func safeMetadataErrorMessage(err error) string {
	messages := make([]string, 0, 2)
	for current := err; current != nil; current = errors.Unwrap(current) {
		message := jdbcURLPattern.ReplaceAllString(current.Error(), "jdbc:***")
		message = metadataURIUserInfoPattern.ReplaceAllString(message, `${1}***@`)
		message = metadataHTTPQueryPattern.ReplaceAllString(message, `${1}***`)
		message = metadataDSNUserInfoPattern.ReplaceAllString(message, `${1}:***@${3}`)
		message = metadataAuthorizationPattern.ReplaceAllString(message, `${1}***`)
		message = metadataSensitiveQuotedPattern.ReplaceAllString(message, `${1}***`)
		message = metadataSensitivePattern.ReplaceAllString(message, `${1}***`)
		if errors.Unwrap(current) != nil && strings.HasPrefix(message, "database metadata request failed") {
			continue
		}
		messages = append(messages, message)
	}
	best := ""
	for _, message := range messages {
		if len(message) > len(best) {
			best = message
		}
	}
	return best
}

type CatalogMetadata struct {
	Name       string            `json:"name"`
	Type       string            `json:"type,omitempty"`
	Provider   string            `json:"provider,omitempty"`
	Properties map[string]string `json:"properties,omitempty"`
}

type ColumnMetadata struct {
	Name            string            `json:"name"`
	DataType        string            `json:"dataType"`
	Nullable        bool              `json:"nullable"`
	Comment         string            `json:"comment,omitempty"`
	OrdinalPosition int               `json:"ordinalPosition,omitempty"`
	DefaultValue    *string           `json:"defaultValue,omitempty"`
	PrimaryKey      bool              `json:"primaryKey,omitempty"`
	PartitionKey    bool              `json:"partitionKey,omitempty"`
	Properties      map[string]string `json:"properties,omitempty"`
}

type PartitionMetadata struct {
	Name       string            `json:"name"`
	Values     map[string]string `json:"values,omitempty"`
	Location   string            `json:"location,omitempty"`
	Properties map[string]string `json:"properties,omitempty"`
}

type TableMetadata struct {
	Catalog       string              `json:"catalog"`
	Schema        string              `json:"schema"`
	Name          string              `json:"name"`
	Type          string              `json:"type,omitempty"`
	Comment       string              `json:"comment,omitempty"`
	Owner         string              `json:"owner,omitempty"`
	Location      string              `json:"location,omitempty"`
	StorageFormat string              `json:"storageFormat,omitempty"`
	Serde         string              `json:"serde,omitempty"`
	Columns       []ColumnMetadata    `json:"columns,omitempty"`
	PartitionKeys []ColumnMetadata    `json:"partitionKeys,omitempty"`
	Partitions    []PartitionMetadata `json:"partitions,omitempty"`
	Properties    map[string]string   `json:"properties,omitempty"`
}

type SchemaMetadata struct {
	Catalog    string            `json:"catalog"`
	Name       string            `json:"name"`
	Comment    string            `json:"comment,omitempty"`
	Properties map[string]string `json:"properties,omitempty"`
	Tables     []TableMetadata   `json:"tables,omitempty"`
}

// DatabasePrivilegeMetadata describes database-wide privileges when an engine can determine them.
// Nil permission pointers mean that the selected metadata source cannot determine the value.
type DatabasePrivilegeMetadata struct {
	Catalog                   string `json:"catalog"`
	Name                      string `json:"name"`
	CanSelect                 *bool  `json:"canSelect"`
	CanInsert                 *bool  `json:"canInsert"`
	CanUpdate                 *bool  `json:"canUpdate"`
	CanDelete                 *bool  `json:"canDelete"`
	CanCreateTable            *bool  `json:"canCreateTable"`
	CanCreateDistributedTable *bool  `json:"canCreateDistributedTable"`
}

type MetadataResult[T any] struct {
	Data           T              `json:"data"`
	Source         MetadataSource `json:"source"`
	Fallback       bool           `json:"fallback"`
	FallbackReason string         `json:"fallbackReason,omitempty"`
}

// MetadataProvider exposes only predefined metadata operations, never arbitrary SQL.
type MetadataProvider interface {
	Source() MetadataSource
	Engine() string
	ListCatalogs(context.Context) ([]CatalogMetadata, error)
	ListSchemas(context.Context, string, ...bool) ([]SchemaMetadata, error)
	ListTables(context.Context, string, string) ([]TableMetadata, error)
	LoadTable(context.Context, string, string, string) (*TableMetadata, error)
	ListColumns(context.Context, string, string, string) ([]ColumnMetadata, error)
	ListPartitions(context.Context, string, string, string, int) ([]PartitionMetadata, error)
	GetCatalogProperties(context.Context, string) (map[string]string, error)
	ListDatabasePrivileges(context.Context, string) ([]DatabasePrivilegeMetadata, error)
	Close() error
}

// ResolveIncludeSystemSchemas implements Go's optional include-system flag.
// Omitted means true; passing more than one value is invalid.
func ResolveIncludeSystemSchemas(values ...bool) (bool, error) {
	switch len(values) {
	case 0:
		return true, nil
	case 1:
		return values[0], nil
	default:
		return false, &MetadataError{
			Class: MetadataInvalidRequest,
			Msg:   "includeSystemSchemas accepts at most one value",
		}
	}
}

// IsSystemSchema applies the engine-specific system database/schema rules used
// by both direct and Gravitino-backed providers.
func IsSystemSchema(engine, name string) bool {
	canonicalEngine := MetadataEngine(engine).Canonical()
	normalized := strings.ToLower(name)
	switch canonicalEngine {
	case EngineClickHouse:
		return normalized == "system" || normalized == "information_schema" ||
			normalized == "_temporary_and_external_tables"
	case EngineDoris:
		return normalized == "information_schema" || normalized == "mysql" ||
			normalized == "__internal_schema"
	case EngineMySQL:
		return normalized == "information_schema" || normalized == "mysql" ||
			normalized == "performance_schema" || normalized == "sys"
	case EnginePostgreSQL:
		return normalized == "information_schema" || strings.HasPrefix(normalized, "pg_")
	case EngineHive:
		return normalized == "sys" || normalized == "information_schema"
	default:
		return false
	}
}
