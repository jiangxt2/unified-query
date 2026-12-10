package unifiedquery

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

var (
	sensitiveCatalogPropertyFragments = []string{
		"password",
		"passwd",
		"pwd",
		"secret",
		"token",
		"credential",
		"accesskey",
		"privatekey",
		"apikey",
		"accountkey",
		"clientkey",
	}
	uriUserInfoPattern        = regexp.MustCompile("://[^/?#\\s]*@")
	propertyAssignmentPattern = regexp.MustCompile("[?&;#]([^?&;#=]+)=")
)

// CatalogInfo represents a Gravitino catalog.
type CatalogInfo struct {
	Name        string `json:"name"`
	CatalogType string `json:"type"`
	Provider    string `json:"provider"`
}

// SchemaInfo represents a Gravitino schema (database).
type SchemaInfo struct {
	Name    string
	Catalog string
}

// TableInfo represents a Gravitino table.
type TableInfo struct {
	Name    string
	Schema  string
	Catalog string
}

// ColumnType handles Gravitino's string and structured type representations.
type ColumnType struct {
	String string
}

// MarshalJSON implements json.Marshaler.
func (ct ColumnType) MarshalJSON() ([]byte, error) {
	return json.Marshal(ct.String)
}

// UnmarshalJSON implements json.Unmarshaler.
func (ct *ColumnType) UnmarshalJSON(data []byte) error {
	value, err := parseGravitinoColumnType(data, "Gravitino column type")
	if err != nil {
		return err
	}
	ct.String = value
	return nil
}

// ColumnInfo represents a column's metadata (name, type, comment).
type ColumnInfo struct {
	Name    string     `json:"name"`
	Type    ColumnType `json:"type"`
	Comment string     `json:"comment"`
}

// TableDetail contains a table's full metadata including all columns.
type TableDetail struct {
	Name    string       `json:"name"`
	Comment string       `json:"comment"`
	Columns []ColumnInfo `json:"columns"`
}

// DatabaseMeta aggregates all tables under a single schema/database.
type DatabaseMeta struct {
	Name   string        `json:"name"`
	Tables []TableDetail `json:"tables"`
}

// GravitinoClient is an HTTP client for the Gravitino REST API.
type GravitinoClient struct {
	uri        string
	httpClient *http.Client
	logger     *slog.Logger // nil means use slog.Default() lazily
	authHeader string       // pre-computed "Basic ..." header, empty if no auth
	configErr  error        // invalid URI; requests fail before any network access
}

type gravitinoConfigError struct{ message string }

func (e *gravitinoConfigError) Error() string { return e.message }

// log returns the effective logger, falling back to slog.Default() if none is set.
func (c *GravitinoClient) log() *slog.Logger {
	if c.logger != nil {
		return c.logger
	}
	return slog.Default()
}

// NewGravitinoClient creates a new client from the given config.
func NewGravitinoClient(cfg GravitinoConfig) *GravitinoClient {
	cfg = cfg.normalize()
	cfg.URI = strings.TrimSpace(cfg.URI)
	parsed, parseErr := url.Parse(cfg.URI)
	validURI := isValidGravitinoBaseURL(parsed, parseErr)
	baseURI := ""
	var configErr error
	if cfg.HTTPTimeoutSeconds < 0 {
		configErr = &gravitinoConfigError{message: "invalid Gravitino HTTP timeout: must not be negative"}
	}
	if validURI {
		// Keep the legacy standalone client behavior: URI userinfo remains a
		// supported compatibility input. Resolver configuration applies the
		// stricter endpoint policy in isValidGravitinoResolverURL.
		if parsed.User != nil && cfg.Username == "" {
			cfg.Username = parsed.User.Username()
			cfg.Password, _ = parsed.User.Password()
		}
		parsed.User = nil
		parsed.Fragment = ""
		baseURI = parsed.String()
	} else {
		// Never reconstruct an executable target from malformed input: trimming a
		// credential-like prefix could otherwise turn its tail into another URL.
		if configErr == nil {
			configErr = &gravitinoConfigError{
				message: "invalid Gravitino URI: expected an absolute HTTP(S) URL with a host",
			}
		}
	}
	var authHeader string
	if cfg.Username != "" {
		authHeader = "Basic " + base64.StdEncoding.EncodeToString(
			[]byte(cfg.Username+":"+cfg.Password),
		)
	}
	return &GravitinoClient{
		uri: baseURI,
		httpClient: &http.Client{
			Timeout: cfg.HTTPTimeout,
		},
		authHeader: authHeader,
		configErr:  configErr,
	}
}

func isValidGravitinoBaseURL(parsed *url.URL, parseErr error) bool {
	if parseErr != nil || parsed == nil ||
		(!strings.EqualFold(parsed.Scheme, "http") && !strings.EqualFold(parsed.Scheme, "https")) ||
		parsed.Host == "" || parsed.Hostname() == "" || parsed.Opaque != "" {
		return false
	}
	// URL.Port cannot distinguish an omitted port from an explicitly empty one.
	if strings.HasSuffix(parsed.Host, ":") {
		return false
	}
	port := parsed.Port()
	if port == "" {
		return true
	}
	numericPort, err := strconv.Atoi(port)
	return err == nil && numericPort >= 1 && numericPort <= 65535
}

func isValidGravitinoResolverURL(parsed *url.URL, parseErr error) bool {
	return isValidGravitinoBaseURL(parsed, parseErr) &&
		parsed.User == nil && parsed.RawQuery == "" && parsed.Fragment == ""
}

// ListCatalogs queries all catalogs for the given metalake.
func (c *GravitinoClient) ListCatalogs(ctx context.Context, metalake string) ([]CatalogInfo, error) {
	return c.listCatalogs(ctx, metalake, c.uri)
}

func (c *GravitinoClient) listCatalogs(ctx context.Context, metalake, baseURI string) ([]CatalogInfo, error) {
	path := fmt.Sprintf("/api/metalakes/%s/catalogs", url.PathEscape(metalake))
	body, err := c.getURL(ctx, appendPathBeforeQuery(baseURI, path))
	if err != nil {
		return nil, err
	}
	return parseCatalogs(body)
}

// ListCatalogNames returns the caller's visible catalog names in sorted order
// with one request. Request and response errors are classified as MetadataError.
func (c *GravitinoClient) ListCatalogNames(ctx context.Context, metalake string) ([]string, error) {
	catalogs, err := c.listCatalogs(ctx, metalake, catalogNamesBaseURI(c.uri))
	if err != nil {
		return nil, classifyGravitinoMetadataError(err)
	}
	names := make([]string, len(catalogs))
	for i, catalog := range catalogs {
		names[i] = catalog.Name
	}
	sort.Strings(names)
	return names, nil
}

// LoadCatalog returns the provider/type identity for one catalog.
func (c *GravitinoClient) LoadCatalog(
	ctx context.Context,
	metalake, catalog string,
) (CatalogInfo, error) {
	body, err := c.get(ctx, fmt.Sprintf("/api/metalakes/%s/catalogs/%s",
		url.PathEscape(metalake), url.PathEscape(catalog)))
	if err != nil {
		return CatalogInfo{}, err
	}
	info, _, err := parseCatalog(body)
	return info, err
}

// ListSchemas queries all schemas (databases) under a catalog.
func (c *GravitinoClient) ListSchemas(ctx context.Context, metalake, catalog string) ([]SchemaInfo, error) {
	body, err := c.get(ctx, fmt.Sprintf("/api/metalakes/%s/catalogs/%s/schemas",
		url.PathEscape(metalake), url.PathEscape(catalog)))
	if err != nil {
		return nil, err
	}
	return parseSchemas(body, catalog)
}

// ListTables queries all tables under a schema.
func (c *GravitinoClient) ListTables(ctx context.Context, metalake, catalog, schema string) ([]TableInfo, error) {
	body, err := c.get(ctx, fmt.Sprintf("/api/metalakes/%s/catalogs/%s/schemas/%s/tables",
		url.PathEscape(metalake), url.PathEscape(catalog), url.PathEscape(schema)))
	if err != nil {
		return nil, err
	}
	return parseTables(body, schema, catalog)
}

// FetchAllMetadata recursively fetches all metadata: catalog → schema → tables.
// Returns map[catalog]map[schema][]tableName.
func (c *GravitinoClient) FetchAllMetadata(ctx context.Context, metalake string) (map[string]map[string][]string, error) {
	result, _, err := c.fetchAllMetadataCore(ctx, metalake, false)
	return result, err
}

// FetchAllMetadataStrict is the explicit strict spelling of FetchAllMetadata.
func (c *GravitinoClient) FetchAllMetadataStrict(ctx context.Context, metalake string) (map[string]map[string][]string, error) {
	return c.FetchAllMetadata(ctx, metalake)
}

// FetchAllMetadataLenient is like FetchAllMetadata but skips catalogs or schemas
// that fail (e.g. backend unreachable) and continues with the rest.
// Skipped catalog or schema errors are logged and returned alongside partial results.
func (c *GravitinoClient) FetchAllMetadataLenient(ctx context.Context, metalake string) (map[string]map[string][]string, []error, error) {
	return c.fetchAllMetadataCore(ctx, metalake, true)
}

// fetchAllMetadataCore is the shared implementation for FetchAllMetadata and FetchAllMetadataLenient.
// When lenient is true, errors from individual catalogs/schemas are skipped; otherwise the first error is fatal.
func (c *GravitinoClient) fetchAllMetadataCore(ctx context.Context, metalake string, lenient bool) (map[string]map[string][]string, []error, error) {
	catalogs, err := c.ListCatalogs(ctx, metalake)
	if err != nil {
		return nil, nil, err
	}

	result := make(map[string]map[string][]string, len(catalogs))
	var skipped []error
	for _, cat := range catalogs {
		if err := ctx.Err(); err != nil {
			return result, skipped, err
		}
		schemas, err := c.ListSchemas(ctx, metalake, cat.Name)
		if err != nil {
			if lenient {
				c.log().Warn("skipping catalog", "catalog", cat.Name, "error", err)
				skipped = append(skipped, fmt.Errorf("catalog %s: %w", cat.Name, err))
				continue
			}
			return nil, nil, fmt.Errorf("catalog %s: %w", cat.Name, err)
		}
		schemaMap := make(map[string][]string, len(schemas))
		for _, sch := range schemas {
			if err := ctx.Err(); err != nil {
				return result, skipped, err
			}
			tables, err := c.ListTables(ctx, metalake, cat.Name, sch.Name)
			if err != nil {
				if lenient {
					c.log().Warn("skipping schema", "catalog", cat.Name, "schema", sch.Name, "error", err)
					skipped = append(skipped, fmt.Errorf("catalog %s, schema %s: %w", cat.Name, sch.Name, err))
					continue
				}
				return nil, nil, fmt.Errorf("catalog %s, schema %s: %w", cat.Name, sch.Name, err)
			}
			names := make([]string, len(tables))
			for i, t := range tables {
				names[i] = t.Name
			}
			schemaMap[sch.Name] = names
		}
		result[cat.Name] = schemaMap
	}
	return result, skipped, nil
}

// GetCatalogProperties returns only non-sensitive catalog properties.
func (c *GravitinoClient) GetCatalogProperties(ctx context.Context, metalake, catalog string) (map[string]string, error) {
	body, err := c.get(ctx, fmt.Sprintf("/api/metalakes/%s/catalogs/%s",
		url.PathEscape(metalake), url.PathEscape(catalog)))
	if err != nil {
		return nil, err
	}
	_, properties, err := parseCatalog(body)
	return properties, err
}

// LoadTable fetches a single table's full metadata including all columns (name/type/comment).
func (c *GravitinoClient) LoadTable(
	ctx context.Context,
	metalake, catalog, schema, table string,
) (*TableDetail, error) {
	detail, err := c.loadTableDetail(ctx, metalake, catalog, schema, table)
	if err != nil {
		return nil, err
	}
	return detail.toPublic(), nil
}

func (c *GravitinoClient) loadTableDetail(
	ctx context.Context,
	metalake, catalog, schema, table string,
) (*gravitinoTableDetail, error) {
	return c.loadTableDetailWithPartitions(ctx, metalake, catalog, schema, table, false)
}

func (c *GravitinoClient) loadTableDetailWithPartitions(
	ctx context.Context,
	metalake, catalog, schema, table string,
	includePartitioning bool,
) (*gravitinoTableDetail, error) {
	body, err := c.get(ctx, fmt.Sprintf("/api/metalakes/%s/catalogs/%s/schemas/%s/tables/%s",
		url.PathEscape(metalake), url.PathEscape(catalog), url.PathEscape(schema), url.PathEscape(table)))
	if err != nil {
		return nil, err
	}
	if includePartitioning {
		return parseGravitinoTableDetailWithPartitions(body)
	}
	return parseGravitinoTableDetail(body)
}

func (c *GravitinoClient) listPartitionDetails(
	ctx context.Context,
	metalake, catalog, schema, table string,
) ([]gravitinoPartitionDetail, error) {
	body, err := c.get(ctx, fmt.Sprintf("/api/metalakes/%s/catalogs/%s/schemas/%s/tables/%s/partitions?details=true",
		url.PathEscape(metalake), url.PathEscape(catalog), url.PathEscape(schema), url.PathEscape(table)))
	if err != nil {
		var httpErr *gravitinoHTTPError
		if errors.As(err, &httpErr) && httpErr.statusCode == http.StatusMethodNotAllowed {
			return nil, &MetadataError{
				Class: MetadataUnavailable, Msg: "Gravitino table does not support partition operations", Cause: err,
			}
		}
		return nil, err
	}
	return parseGravitinoPartitions(body)
}

// FetchMetadata recursively fetches full metadata (schema → table → columns) for a catalog.
// It returns []DatabaseMeta where each entry represents a schema and its tables with columns.
//
// This method is always lenient: individual schemas or tables that fail to load are
// skipped with a warning log, so the caller gets partial results on a best-effort basis.
// This is intentional — Gravitino has known compatibility gaps (e.g. Decimal(p>38))
// that would make a strict mode unusable for heterogeneous catalogs. Compare with
// FetchAllMetadata / FetchAllMetadataLenient which offer both modes.
func (c *GravitinoClient) FetchMetadata(
	ctx context.Context,
	metalake, catalog string,
) ([]DatabaseMeta, error) {
	schemas, err := c.ListSchemas(ctx, metalake, catalog)
	if err != nil {
		return nil, err
	}

	result := make([]DatabaseMeta, 0, len(schemas))
	for _, sch := range schemas {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		tables, err := c.ListTables(ctx, metalake, catalog, sch.Name)
		if err != nil {
			c.log().Warn("skipping schema, list tables failed",
				"metalake", metalake, "catalog", catalog, "schema", sch.Name, "error", err)
			continue
		}

		dbMeta := DatabaseMeta{Name: sch.Name}
		for _, tb := range tables {
			if err := ctx.Err(); err != nil {
				return result, err
			}
			detail, err := c.LoadTable(ctx, metalake, catalog, sch.Name, tb.Name)
			if err != nil {
				c.log().Warn("skipping table, load failed",
					"metalake", metalake, "catalog", catalog, "schema", sch.Name, "table", tb.Name, "error", err)
				continue
			}
			dbMeta.Tables = append(dbMeta.Tables, *detail)
		}
		result = append(result, dbMeta)
	}
	return result, nil
}

// --- HTTP helpers ---

const (
	// maxResponseBodySize limits the response body to 10 MiB to prevent OOM.
	maxResponseBodySize = 10 << 20
	// maxGravitinoTypeNesting bounds recursive structured type parsing.
	maxGravitinoTypeNesting = 64
)

type gravitinoHTTPError struct {
	method     string
	url        string
	statusCode int
}

type gravitinoRequestError struct {
	message string
	cause   error
}

func (e *gravitinoRequestError) Error() string { return e.message }
func (e *gravitinoRequestError) Unwrap() error { return e.cause }

func (e *gravitinoHTTPError) Error() string {
	return fmt.Sprintf("%s %s: HTTP %d", e.method, e.url, e.statusCode)
}

func (c *GravitinoClient) get(ctx context.Context, path string) ([]byte, error) {
	return c.getURL(ctx, appendPathBeforeQuery(c.uri, path))
}

func (c *GravitinoClient) getURL(ctx context.Context, reqURL string) ([]byte, error) {
	if c.configErr != nil {
		return nil, c.configErr
	}
	safeURL := sanitizedURL(reqURL)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, &gravitinoRequestError{
			message: "creating request for " + safeURL + " failed",
			cause:   sanitizeRequestCause(err),
		}
	}
	req.Header.Set("Accept", "application/vnd.gravitino.v1+json")
	if c.authHeader != "" {
		req.Header.Set("Authorization", c.authHeader)
	}

	c.log().Debug("gravitino request", "method", "GET", "url", safeURL)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, &gravitinoRequestError{
			message: "GET " + safeURL + " failed",
			cause:   sanitizeRequestCause(err),
		}
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseBodySize+1))
		return nil, &gravitinoHTTPError{
			method: http.MethodGet, url: safeURL, statusCode: resp.StatusCode,
		}
	}

	limited := io.LimitReader(resp.Body, maxResponseBodySize+1)
	data, err := io.ReadAll(limited)
	if err != nil {
		return nil, fmt.Errorf("reading response from %s: %w", safeURL, err)
	}
	if int64(len(data)) > maxResponseBodySize {
		return nil, gravitinoMappingError(
			fmt.Sprintf("Gravitino response from %s exceeds %d MiB limit",
				safeURL, maxResponseBodySize/(1<<20)), nil)
	}

	return data, nil
}

func sanitizeRequestCause(err error) error {
	requestError, ok := err.(*url.Error)
	if !ok {
		return err
	}
	clone := *requestError
	clone.URL = sanitizedURL(requestError.URL)
	clone.Err = sanitizeRequestCause(requestError.Err)
	return &clone
}

func sanitizedURL(raw string) string {
	parsed, err := url.Parse(raw)
	if err != nil ||
		(!strings.EqualFold(parsed.Scheme, "http") && !strings.EqualFold(parsed.Scheme, "https")) ||
		parsed.Host == "" || parsed.Opaque != "" {
		return "<invalid URL>"
	}
	parsed.User = nil
	parsed.Fragment = ""
	query := parsed.Query()
	for key, values := range query {
		redacted := make([]string, len(values))
		for i := range redacted {
			redacted[i] = "***"
		}
		query[key] = redacted
	}
	parsed.RawQuery = query.Encode()
	return parsed.String()
}

func appendPathBeforeQuery(baseURI, path string) string {
	if query := strings.IndexByte(baseURI, '?'); query >= 0 {
		return strings.TrimRight(baseURI[:query], "/") + path + baseURI[query:]
	}
	return strings.TrimRight(baseURI, "/") + path
}

// catalogNamesBaseURI overrides the details flag while preserving the raw spelling
// and order of query parameters used by the deployment's HTTP endpoint.
func catalogNamesBaseURI(baseURI string) string {
	base, rawQuery, hasQuery := strings.Cut(baseURI, "?")
	if !hasQuery {
		return baseURI
	}
	fields := strings.Split(rawQuery, "&")
	kept := fields[:0]
	for _, field := range fields {
		key, _, _ := strings.Cut(field, "=")
		if name, err := url.QueryUnescape(key); err == nil && name == "details" {
			continue
		}
		kept = append(kept, field)
	}
	if len(kept) == len(fields) {
		return baseURI
	}
	return base + "?" + strings.Join(append(kept, "details=false"), "&")
}

// --- JSON parsing ---

// parseIdentifiers extracts names from a Gravitino list response.
func parseIdentifiers(body []byte, fallbackField string) ([]string, error) {
	var root map[string]json.RawMessage
	if err := json.Unmarshal(body, &root); err != nil {
		return nil, gravitinoMappingError("invalid Gravitino identifiers response", err)
	}
	if err := checkGravitinoAPICode(root, "Gravitino identifiers"); err != nil {
		return nil, err
	}
	if raw, exists := root["identifiers"]; exists {
		if string(bytes.TrimSpace(raw)) == "null" {
			return nil, gravitinoMappingError("Gravitino identifiers response must be an array", nil)
		}
		var identifiers []struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(raw, &identifiers); err != nil {
			return nil, gravitinoMappingError("invalid Gravitino identifiers response", err)
		}
		names := make([]string, len(identifiers))
		for i, id := range identifiers {
			if strings.TrimSpace(id.Name) == "" {
				return nil, gravitinoMappingError("Gravitino identifiers response contains an empty name", nil)
			}
			names[i] = id.Name
		}
		return names, nil
	}
	var fallback struct {
		Values []struct {
			Name string `json:"name"`
		} `json:"-"`
	}
	raw, ok := root[fallbackField]
	if !ok {
		return nil, gravitinoMappingError("unrecognized Gravitino identifiers response format", nil)
	}
	if string(bytes.TrimSpace(raw)) == "null" {
		return nil, gravitinoMappingError("Gravitino "+fallbackField+" response must be an array", nil)
	}
	if err := json.Unmarshal(raw, &fallback.Values); err != nil {
		return nil, gravitinoMappingError("invalid Gravitino "+fallbackField+" response", err)
	}
	names := make([]string, len(fallback.Values))
	for i, value := range fallback.Values {
		if strings.TrimSpace(value.Name) == "" {
			return nil, gravitinoMappingError("Gravitino "+fallbackField+" response contains an empty name", nil)
		}
		names[i] = value.Name
	}
	return names, nil
}

func parseCatalogs(body []byte) ([]CatalogInfo, error) {
	// Try "identifiers" format first (Gravitino v1 list API).
	var root map[string]json.RawMessage
	if err := json.Unmarshal(body, &root); err != nil {
		return nil, gravitinoMappingError("invalid Gravitino catalogs response", err)
	}
	if err := checkGravitinoAPICode(root, "Gravitino catalogs"); err != nil {
		return nil, err
	}
	if raw, exists := root["identifiers"]; exists {
		if string(bytes.TrimSpace(raw)) == "null" {
			return nil, gravitinoMappingError("Gravitino identifiers response must be an array", nil)
		}
		var identifiers []struct {
			Name     string `json:"name"`
			Type     string `json:"type"`
			Provider string `json:"provider"`
		}
		if err := json.Unmarshal(raw, &identifiers); err != nil {
			return nil, gravitinoMappingError("invalid Gravitino identifiers response", err)
		}
		catalogs := make([]CatalogInfo, len(identifiers))
		for i, id := range identifiers {
			if strings.TrimSpace(id.Name) == "" {
				return nil, gravitinoMappingError("Gravitino catalog list contains an empty catalog name", nil)
			}
			catalogs[i] = CatalogInfo{Name: id.Name, CatalogType: id.Type, Provider: id.Provider}
		}
		return catalogs, nil
	}

	// Fallback: "catalogs" format (may include type/provider)
	type catalogEntry struct {
		Name     string `json:"name"`
		Type     string `json:"type"`
		Provider string `json:"provider"`
	}
	var resp2 struct {
		Catalogs []catalogEntry `json:"catalogs"`
	}
	if raw, exists := root["catalogs"]; exists {
		if string(bytes.TrimSpace(raw)) == "null" {
			return nil, gravitinoMappingError("Gravitino catalogs response must be an array", nil)
		}
		if err := json.Unmarshal(raw, &resp2.Catalogs); err != nil {
			return nil, gravitinoMappingError("invalid Gravitino catalogs response", err)
		}
	}
	if resp2.Catalogs == nil {
		return nil, gravitinoMappingError("unrecognized Gravitino catalogs response format", nil)
	}
	catalogs := make([]CatalogInfo, len(resp2.Catalogs))
	for i, c := range resp2.Catalogs {
		if strings.TrimSpace(c.Name) == "" {
			return nil, gravitinoMappingError("Gravitino catalog list contains an empty catalog name", nil)
		}
		catalogs[i] = CatalogInfo{Name: c.Name, CatalogType: c.Type, Provider: c.Provider}
	}
	return catalogs, nil
}

func parseSchemas(body []byte, catalog string) ([]SchemaInfo, error) {
	names, err := parseIdentifiers(body, "schemas")
	if err != nil {
		return nil, fmt.Errorf("parsing schemas: %w", err)
	}
	schemas := make([]SchemaInfo, 0, len(names))
	for _, name := range names {
		schemas = append(schemas, SchemaInfo{Name: name, Catalog: catalog})
	}
	return schemas, nil
}

func parseTables(body []byte, schema, catalog string) ([]TableInfo, error) {
	names, err := parseIdentifiers(body, "tables")
	if err != nil {
		return nil, fmt.Errorf("parsing tables: %w", err)
	}
	tables := make([]TableInfo, len(names))
	for i, name := range names {
		tables[i] = TableInfo{Name: name, Schema: schema, Catalog: catalog}
	}
	return tables, nil
}

func parseCatalog(body []byte) (CatalogInfo, map[string]string, error) {
	type catalogPayload struct {
		Name       string            `json:"name"`
		Type       string            `json:"type"`
		Provider   string            `json:"provider"`
		Properties map[string]string `json:"properties"`
	}
	var response struct {
		Name       string            `json:"name"`
		Type       string            `json:"type"`
		Provider   string            `json:"provider"`
		Properties map[string]string `json:"properties"`
		Catalog    *catalogPayload   `json:"catalog"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		return CatalogInfo{}, nil, gravitinoMappingError("invalid Gravitino catalog metadata response", err)
	}
	payload := catalogPayload{
		Name: response.Name, Type: response.Type,
		Provider: response.Provider, Properties: response.Properties,
	}
	if response.Catalog != nil {
		payload = *response.Catalog
	}
	if strings.TrimSpace(payload.Name) == "" || strings.TrimSpace(payload.Type) == "" ||
		strings.TrimSpace(payload.Provider) == "" {
		return CatalogInfo{}, nil, gravitinoMappingError("unrecognized Gravitino catalog metadata response", nil)
	}
	return CatalogInfo{
		Name: payload.Name, CatalogType: payload.Type, Provider: payload.Provider,
	}, filterCatalogProperties(payload.Properties), nil
}

func filterCatalogProperties(properties map[string]string) map[string]string {
	filtered := make(map[string]string, len(properties))
	for key, value := range properties {
		if !isSensitiveCatalogProperty(key) && !containsEmbeddedCredential(value) {
			filtered[key] = value
		}
	}
	return filtered
}

func isSensitiveCatalogProperty(key string) bool {
	var normalized strings.Builder
	normalized.Grow(len(key))
	for _, current := range strings.ToLower(key) {
		if current >= 'a' && current <= 'z' || current >= '0' && current <= '9' {
			normalized.WriteRune(current)
		}
	}
	value := normalized.String()
	if strings.HasSuffix(value, "user") || strings.HasSuffix(value, "username") {
		return true
	}
	for _, fragment := range sensitiveCatalogPropertyFragments {
		if strings.Contains(value, fragment) {
			return true
		}
	}
	return false
}

func containsEmbeddedCredential(value string) bool {
	if uriUserInfoPattern.MatchString(value) {
		return true
	}
	for _, match := range propertyAssignmentPattern.FindAllStringSubmatch(value, -1) {
		if isSensitiveCatalogProperty(match[1]) {
			return true
		}
	}
	return false
}

type gravitinoColumnDetail struct {
	Name     string     `json:"name"`
	Type     ColumnType `json:"type"`
	Comment  string     `json:"comment"`
	Nullable bool       `json:"nullable"`
}

type gravitinoTableDetail struct {
	Name            string                  `json:"name"`
	Comment         string                  `json:"comment"`
	Columns         []gravitinoColumnDetail `json:"columns"`
	Properties      map[string]string       `json:"properties"`
	Partitioning    json.RawMessage         `json:"partitioning"`
	PartitionFields [][]string              `json:"-"`
}

type gravitinoPartitionDetail struct {
	Name       string
	Values     map[string]string
	Location   string
	Properties map[string]string
}

func parseGravitinoColumnType(raw json.RawMessage, context string) (string, error) {
	return parseGravitinoColumnTypeAtDepth(raw, context, 0)
}

func parseGravitinoColumnTypeAtDepth(raw json.RawMessage, context string, depth int) (string, error) {
	if depth > maxGravitinoTypeNesting {
		return "", fmt.Errorf("%s exceeds maximum nesting depth %d", context, maxGravitinoTypeNesting)
	}
	if isNullJSON(raw) {
		return "", fmt.Errorf("%s must be a non-empty string or object", context)
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		if strings.TrimSpace(text) == "" {
			return "", fmt.Errorf("%s must not be empty", context)
		}
		return text, nil
	}
	value, err := parseJSONObject(raw, context)
	if err != nil {
		return "", fmt.Errorf("%s must be a string or object", context)
	}
	typeName, err := parseJSONString(value, "type", context, false)
	if err != nil {
		return "", err
	}
	switch strings.ToLower(typeName) {
	case "external":
		return parseJSONString(value, "catalogString", context, false)
	case "unparsed":
		unparsed, err := parseJSONString(value, "unparsedType", context, false)
		if err != nil {
			return "", err
		}
		return "unparsed(" + unparsed + ")", nil
	case "list":
		element, err := parseGravitinoColumnTypeAtDepth(
			value["elementType"], context+" elementType", depth+1)
		if err != nil {
			return "", err
		}
		containsNull, err := parseOptionalJSONBoolean(value, "containsNull", true, context)
		if err != nil {
			return "", err
		}
		if containsNull {
			return "list<" + element + ">", nil
		}
		return "list<" + element + ", NOT NULL>", nil
	case "map":
		keyType, err := parseGravitinoColumnTypeAtDepth(
			value["keyType"], context+" keyType", depth+1)
		if err != nil {
			return "", err
		}
		valueType, err := parseGravitinoColumnTypeAtDepth(
			value["valueType"], context+" valueType", depth+1)
		if err != nil {
			return "", err
		}
		valueContainsNull, err := parseOptionalJSONBoolean(value, "valueContainsNull", true, context)
		if err != nil {
			return "", err
		}
		if valueContainsNull {
			return "map<" + keyType + "," + valueType + ">", nil
		}
		return "map<" + keyType + "," + valueType + ", NOT NULL>", nil
	case "struct":
		fields, err := parseJSONArray(value["fields"], context+" fields", true)
		if err != nil {
			return "", err
		}
		result := make([]string, len(fields))
		for index, fieldRaw := range fields {
			field, err := parseJSONObject(fieldRaw, fmt.Sprintf("%s field %d", context, index))
			if err != nil {
				return "", err
			}
			name, err := parseJSONString(field, "name", fmt.Sprintf("%s field %d", context, index), false)
			if err != nil {
				return "", err
			}
			fieldType, err := parseGravitinoColumnTypeAtDepth(
				field["type"], fmt.Sprintf("%s field %d type", context, index), depth+1)
			if err != nil {
				return "", err
			}
			nullable, err := parseOptionalJSONBoolean(field, "nullable", true,
				fmt.Sprintf("%s field %d", context, index))
			if err != nil {
				return "", err
			}
			nullability := " NOT NULL"
			if nullable {
				nullability = " NULL"
			}
			result[index] = name + ":" + fieldType + nullability
		}
		return "struct<" + strings.Join(result, ",") + ">", nil
	case "union":
		types, err := parseJSONArray(value["types"], context+" types", true)
		if err != nil {
			return "", err
		}
		result := make([]string, len(types))
		for index, typeRaw := range types {
			result[index], err = parseGravitinoColumnTypeAtDepth(
				typeRaw, fmt.Sprintf("%s type %d", context, index), depth+1)
			if err != nil {
				return "", err
			}
		}
		return "union<" + strings.Join(result, ",") + ">", nil
	default:
		return "", fmt.Errorf("%s has unsupported type %q", context, typeName)
	}
}

func parseOptionalJSONBoolean(
	value map[string]json.RawMessage,
	field string,
	defaultValue bool,
	context string,
) (bool, error) {
	raw, exists := value[field]
	if !exists || isNullJSON(raw) {
		return defaultValue, nil
	}
	var result bool
	if err := json.Unmarshal(raw, &result); err == nil {
		return result, nil
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		switch strings.ToLower(strings.TrimSpace(text)) {
		case "true":
			return true, nil
		case "false":
			return false, nil
		}
	}
	return false, fmt.Errorf("%s field %q must be a boolean", context, field)
}

func parseOptionalJSONString(
	value map[string]json.RawMessage,
	field string,
	context string,
) (string, error) {
	raw, exists := value[field]
	if !exists || isNullJSON(raw) {
		return "", nil
	}
	var result string
	if err := json.Unmarshal(raw, &result); err != nil {
		return "", fmt.Errorf("%s field %q must be a string", context, field)
	}
	return result, nil
}

func parseGravitinoColumnDetail(raw json.RawMessage, index int) (gravitinoColumnDetail, error) {
	context := fmt.Sprintf("Gravitino table column %d", index)
	value, err := parseJSONObject(raw, context)
	if err != nil {
		return gravitinoColumnDetail{}, err
	}
	name, err := parseJSONString(value, "name", context, false)
	if err != nil {
		return gravitinoColumnDetail{}, err
	}
	var rawType json.RawMessage
	for _, field := range []string{"type", "dataType", "data_type"} {
		if candidate, exists := value[field]; exists && !isNullJSON(candidate) {
			rawType = candidate
			break
		}
	}
	typeName, err := parseGravitinoColumnType(rawType, context+" type")
	if err != nil {
		return gravitinoColumnDetail{}, err
	}
	nullable, err := parseOptionalJSONBoolean(value, "nullable", false, context)
	if err != nil {
		return gravitinoColumnDetail{}, err
	}
	comment, err := parseOptionalJSONString(value, "comment", context)
	if err != nil {
		return gravitinoColumnDetail{}, err
	}
	return gravitinoColumnDetail{
		Name: name, Type: ColumnType{String: typeName}, Comment: comment, Nullable: nullable,
	}, nil
}

func parseGravitinoTablePayload(raw json.RawMessage) (*gravitinoTableDetail, error) {
	value, err := parseJSONObject(raw, "Gravitino table detail")
	if err != nil {
		return nil, err
	}
	name, err := parseJSONString(value, "name", "Gravitino table detail", false)
	if err != nil {
		return nil, err
	}
	comment, err := parseOptionalJSONString(value, "comment", "Gravitino table detail")
	if err != nil {
		return nil, err
	}
	properties, err := parseJSONStringMap(value["properties"], "Gravitino table detail properties")
	if err != nil {
		return nil, err
	}
	entries, err := parseJSONArray(value["columns"], "Gravitino table detail columns", false)
	if err != nil {
		return nil, err
	}
	columns := make([]gravitinoColumnDetail, len(entries))
	for index, entry := range entries {
		columns[index], err = parseGravitinoColumnDetail(entry, index)
		if err != nil {
			return nil, err
		}
	}
	return &gravitinoTableDetail{
		Name: name, Comment: comment, Columns: columns, Properties: properties,
		Partitioning: value["partitioning"],
	}, nil
}

func gravitinoAPIError(
	root map[string]json.RawMessage,
	context string,
	code int,
) *MetadataError {
	typeName, _ := parseOptionalJSONString(root, "type", context)
	message, _ := parseOptionalJSONString(root, "message", context)
	detail := strings.TrimSpace(strings.Join([]string{typeName, message}, ": "))
	if typeName == "" || message == "" {
		detail = strings.TrimSpace(typeName + message)
	}
	if detail == "" {
		detail = fmt.Sprintf("%s API returned code %d", context, code)
	} else {
		detail = fmt.Sprintf("%s (Gravitino code %d)", detail, code)
	}
	detail = safeMetadataErrorMessage(errors.New(detail))
	cause := errors.New(detail)
	return gravitinoMappingError(detail, cause)
}

func checkGravitinoAPICode(root map[string]json.RawMessage, context string) error {
	rawCode, exists := root["code"]
	if !exists {
		return nil
	}
	if isNullJSON(rawCode) {
		return gravitinoMappingError(context+" response code must be an integer", nil)
	}
	var code int
	if err := json.Unmarshal(rawCode, &code); err != nil {
		cause := fmt.Errorf("%s response code must be an integer: %w", context, err)
		return gravitinoMappingError(cause.Error(), cause)
	}
	if code != 0 {
		return gravitinoAPIError(root, context, code)
	}
	return nil
}

func (d *gravitinoTableDetail) toPublic() *TableDetail {
	columns := make([]ColumnInfo, len(d.Columns))
	for i, column := range d.Columns {
		columns[i] = ColumnInfo{Name: column.Name, Type: column.Type, Comment: column.Comment}
	}
	return &TableDetail{Name: d.Name, Comment: d.Comment, Columns: columns}
}

func parseGravitinoTableDetail(body []byte) (*gravitinoTableDetail, error) {
	return parseGravitinoTableDetailWithMode(body, false)
}

func parseGravitinoTableDetailWithPartitions(body []byte) (*gravitinoTableDetail, error) {
	return parseGravitinoTableDetailWithMode(body, true)
}

func parseGravitinoTableDetailWithMode(body []byte, includePartitioning bool) (*gravitinoTableDetail, error) {
	var rawRoot map[string]json.RawMessage
	if err := json.Unmarshal(body, &rawRoot); err != nil {
		return nil, gravitinoMappingError(err.Error(), err)
	}
	if err := checkGravitinoAPICode(rawRoot, "Gravitino table detail"); err != nil {
		return nil, err
	}
	if rawTable, exists := rawRoot["table"]; exists {
		if string(bytes.TrimSpace(rawTable)) == "null" {
			return nil, gravitinoMappingError("Gravitino table field must be an object", nil)
		}
		table, err := parseGravitinoTablePayload(rawTable)
		if err != nil {
			return nil, gravitinoMappingError(err.Error(), err)
		}
		if includePartitioning {
			partitionFields, err := parseGravitinoPartitionFields(table.Partitioning)
			if err != nil {
				return nil, gravitinoMappingError(err.Error(), err)
			}
			table.PartitionFields = partitionFields
		}
		return table, nil
	}
	detail, err := parseGravitinoTablePayload(body)
	if err != nil {
		return nil, gravitinoMappingError(err.Error(), err)
	}
	if includePartitioning {
		partitionFields, err := parseGravitinoPartitionFields(detail.Partitioning)
		if err != nil {
			return nil, gravitinoMappingError(err.Error(), err)
		}
		detail.PartitionFields = partitionFields
	}
	return detail, nil
}

func parseGravitinoPartitionFields(raw json.RawMessage) ([][]string, error) {
	if isNullJSON(raw) {
		return nil, nil
	}
	var entries []json.RawMessage
	if err := json.Unmarshal(raw, &entries); err != nil {
		return nil, fmt.Errorf("partitioning must be an array: %w", err)
	}
	var fields [][]string
	for index, entry := range entries {
		current, err := parseGravitinoPartitionTransform(entry, fmt.Sprintf("partitioning entry %d", index))
		if err != nil {
			return nil, err
		}
		fields = append(fields, current...)
	}
	return fields, nil
}

func parseGravitinoPartitionTransform(raw json.RawMessage, context string) ([][]string, error) {
	value, err := parseJSONObject(raw, context)
	if err != nil {
		return nil, err
	}
	strategy, err := parseJSONString(value, "strategy", context, false)
	if err != nil {
		return nil, err
	}
	switch strategy {
	case "identity", "year", "month", "day", "hour", "truncate", "range":
		field, err := parseFieldPath(value["fieldName"], context+" fieldName")
		if err != nil {
			return nil, err
		}
		return [][]string{field}, nil
	case "bucket", "list":
		return parseFieldPaths(value["fieldNames"], context+" fieldNames")
	case "function":
		arguments, err := parseJSONArray(value["funcArgs"], context+" funcArgs", false)
		if err != nil {
			return nil, err
		}
		var fields [][]string
		for index, argument := range arguments {
			current, err := parseGravitinoFunctionArgument(argument,
				fmt.Sprintf("%s function argument %d", context, index))
			if err != nil {
				return nil, err
			}
			fields = append(fields, current...)
		}
		return fields, nil
	default:
		return nil, nil
	}
}

func parseGravitinoFunctionArgument(raw json.RawMessage, context string) ([][]string, error) {
	value, err := parseJSONObject(raw, context)
	if err != nil {
		return nil, err
	}
	argumentType, err := parseJSONString(value, "type", context, false)
	if err != nil {
		return nil, err
	}
	switch argumentType {
	case "field":
		field, err := parseFieldPath(value["fieldName"], context+" fieldName")
		if err != nil {
			return nil, err
		}
		return [][]string{field}, nil
	case "function":
		arguments, err := parseJSONArray(value["funcArgs"], context+" funcArgs", false)
		if err != nil {
			return nil, err
		}
		var fields [][]string
		for index, argument := range arguments {
			current, err := parseGravitinoFunctionArgument(argument,
				fmt.Sprintf("%s nested argument %d", context, index))
			if err != nil {
				return nil, err
			}
			fields = append(fields, current...)
		}
		return fields, nil
	default:
		return nil, nil
	}
}

func parseGravitinoPartitions(body []byte) ([]gravitinoPartitionDetail, error) {
	var response struct {
		Code       int             `json:"code"`
		Partitions json.RawMessage `json:"partitions"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		return nil, gravitinoMappingError("invalid Gravitino partitions response", err)
	}
	if response.Code != 0 {
		return nil, gravitinoMappingError(
			fmt.Sprintf("Gravitino partitions API returned code %d", response.Code), nil)
	}
	entries, err := parseJSONArray(response.Partitions, "partitions", false)
	if err != nil {
		return nil, gravitinoMappingError("invalid Gravitino partitions response", err)
	}
	result := make([]gravitinoPartitionDetail, len(entries))
	for index, entry := range entries {
		result[index], err = parseGravitinoPartition(entry, fmt.Sprintf("partition entry %d", index))
		if err != nil {
			return nil, gravitinoMappingError("invalid Gravitino partition detail", err)
		}
	}
	return result, nil
}

func parseGravitinoPartition(raw json.RawMessage, context string) (gravitinoPartitionDetail, error) {
	value, err := parseJSONObject(raw, context)
	if err != nil {
		return gravitinoPartitionDetail{}, err
	}
	partitionType, err := parseJSONString(value, "type", context, false)
	if err != nil {
		return gravitinoPartitionDetail{}, err
	}
	name, err := parseJSONString(value, "name", context, false)
	if err != nil {
		return gravitinoPartitionDetail{}, err
	}
	properties, err := parseJSONStringMap(value["properties"], context+" properties")
	if err != nil {
		return gravitinoPartitionDetail{}, err
	}
	location := ""
	if rawLocation, exists := value["location"]; exists && !isNullJSON(rawLocation) {
		location, err = parseJSONString(value, "location", context, true)
		if err != nil {
			return gravitinoPartitionDetail{}, err
		}
	}
	values := map[string]string{}
	switch partitionType {
	case "identity":
		fieldNames, err := parseFieldPaths(value["fieldNames"], context+" fieldNames")
		if err != nil {
			return gravitinoPartitionDetail{}, err
		}
		literalValues, err := parseJSONArray(value["values"], context+" values", false)
		if err != nil {
			return gravitinoPartitionDetail{}, err
		}
		if len(fieldNames) != len(literalValues) {
			return gravitinoPartitionDetail{}, fmt.Errorf("%s fieldNames and values must have the same length", context)
		}
		for index, literalRaw := range literalValues {
			literal, err := parseJSONObject(literalRaw, fmt.Sprintf("%s value %d", context, index))
			if err != nil {
				return gravitinoPartitionDetail{}, err
			}
			literalType, err := parseJSONString(literal, "type", fmt.Sprintf("%s value %d", context, index), false)
			if err != nil {
				return gravitinoPartitionDetail{}, err
			}
			if literalType != "literal" {
				return gravitinoPartitionDetail{}, fmt.Errorf("%s value %d must be a literal", context, index)
			}
			literalValue, err := parseJSONString(literal, "value", fmt.Sprintf("%s value %d", context, index), true)
			if err != nil {
				return gravitinoPartitionDetail{}, err
			}
			key := strings.Join(fieldNames[index], ".")
			if _, exists := values[key]; exists {
				return gravitinoPartitionDetail{}, fmt.Errorf("%s contains duplicate field names", context)
			}
			values[key] = literalValue
		}
	case "range", "list":
	default:
		return gravitinoPartitionDetail{}, fmt.Errorf("%s has unsupported partition type %q", context, partitionType)
	}
	return gravitinoPartitionDetail{
		Name: name, Values: values, Location: location, Properties: properties,
	}, nil
}

func parseJSONObject(raw json.RawMessage, context string) (map[string]json.RawMessage, error) {
	if isNullJSON(raw) {
		return nil, fmt.Errorf("%s must be an object", context)
	}
	var value map[string]json.RawMessage
	if err := json.Unmarshal(raw, &value); err != nil || value == nil {
		return nil, fmt.Errorf("%s must be an object", context)
	}
	return value, nil
}

func parseJSONArray(raw json.RawMessage, context string, requireNonEmpty bool) ([]json.RawMessage, error) {
	if isNullJSON(raw) {
		return nil, fmt.Errorf("%s must be an array", context)
	}
	var value []json.RawMessage
	if err := json.Unmarshal(raw, &value); err != nil {
		return nil, fmt.Errorf("%s must be an array: %w", context, err)
	}
	if requireNonEmpty && len(value) == 0 {
		return nil, fmt.Errorf("%s must not be empty", context)
	}
	return value, nil
}

func parseJSONString(
	value map[string]json.RawMessage,
	field, context string,
	allowEmpty bool,
) (string, error) {
	raw, exists := value[field]
	if !exists || isNullJSON(raw) {
		return "", fmt.Errorf("%s is missing %q", context, field)
	}
	var result string
	if err := json.Unmarshal(raw, &result); err != nil {
		return "", fmt.Errorf("%s field %q must be a string", context, field)
	}
	if !allowEmpty && strings.TrimSpace(result) == "" {
		return "", fmt.Errorf("%s field %q must not be empty", context, field)
	}
	return result, nil
}

func parseFieldPaths(raw json.RawMessage, context string) ([][]string, error) {
	values, err := parseJSONArray(raw, context, true)
	if err != nil {
		return nil, err
	}
	result := make([][]string, len(values))
	for index, value := range values {
		result[index], err = parseFieldPath(value, fmt.Sprintf("%s entry %d", context, index))
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

func parseFieldPath(raw json.RawMessage, context string) ([]string, error) {
	if isNullJSON(raw) {
		return nil, fmt.Errorf("%s must be a non-empty string array", context)
	}
	var value []string
	if err := json.Unmarshal(raw, &value); err != nil || len(value) == 0 {
		return nil, fmt.Errorf("%s must be a non-empty string array", context)
	}
	for _, part := range value {
		if strings.TrimSpace(part) == "" {
			return nil, fmt.Errorf("%s entries must be non-empty strings", context)
		}
	}
	return value, nil
}

func parseJSONStringMap(raw json.RawMessage, context string) (map[string]string, error) {
	if isNullJSON(raw) {
		return map[string]string{}, nil
	}
	var value map[string]string
	if err := json.Unmarshal(raw, &value); err != nil {
		return nil, fmt.Errorf("%s must be a string map: %w", context, err)
	}
	if value == nil {
		return map[string]string{}, nil
	}
	return value, nil
}

func isNullJSON(raw json.RawMessage) bool {
	value := strings.TrimSpace(string(raw))
	return value == "" || value == "null"
}

func gravitinoMappingError(message string, cause error) *MetadataError {
	return &MetadataError{Class: MetadataMapping, Msg: message, Cause: cause}
}

// truncate returns the first n bytes of s, ensuring the cut does not split
// a multi-byte UTF-8 character. It appends "..." if truncated.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	// Back up to the last complete rune boundary.
	// In UTF-8, continuation bytes have the form 10xxxxxx (0x80-0xBF).
	// 0xC0 masks the top 2 bits; 0x80 checks for the 10 prefix.
	for n > 0 && s[n]&0xC0 == 0x80 {
		n--
	}
	return s[:n] + "..."
}
