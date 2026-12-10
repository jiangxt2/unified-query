package unifiedquery

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// mustWrite writes data to w and fails the test on error.
func mustWrite(t *testing.T, w http.ResponseWriter, data string) {
	t.Helper()
	if _, err := w.Write([]byte(data)); err != nil {
		t.Fatalf("writing response: %v", err)
	}
}

type gravitinoFixtureManifest struct {
	Limits struct {
		MaxResponseBytes int `json:"maxResponseBytes"`
		MaxTypeNesting   int `json:"maxTypeNesting"`
	} `json:"limits"`
	Cases map[string]struct {
		Response      string   `json:"response"`
		Expected      string   `json:"expected"`
		ErrorContains string   `json:"errorContains"`
		Covers        []string `json:"covers"`
	} `json:"cases"`
	RequiredCoverage []string          `json:"requiredCoverage"`
	Coverage         map[string]string `json:"coverage"`
}

func loadGravitinoFixtureManifest(t *testing.T) gravitinoFixtureManifest {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "testdata", "gravitino", "hive-table", "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var manifest gravitinoFixtureManifest
	if err := json.Unmarshal(body, &manifest); err != nil {
		t.Fatal(err)
	}
	if manifest.Limits.MaxResponseBytes != maxResponseBodySize ||
		manifest.Limits.MaxTypeNesting != maxGravitinoTypeNesting {
		t.Fatalf("fixture limits differ from production: %#v", manifest.Limits)
	}
	if len(manifest.RequiredCoverage) != 35 || len(manifest.Coverage) != 35 {
		t.Fatalf("fixture manifest does not enumerate the complete LT/TD matrix")
	}
	seen := make(map[string]bool, len(manifest.RequiredCoverage))
	for _, id := range manifest.RequiredCoverage {
		if seen[id] || strings.TrimSpace(manifest.Coverage[id]) == "" {
			t.Fatalf("fixture manifest has missing or duplicate coverage for %q", id)
		}
		seen[id] = true
	}
	return manifest
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

// --- GravitinoClient tests ---

func TestListCatalogs(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/metalakes/test_metalake/catalogs" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		mustWrite(t, w, `{
			"code": 0,
			"identifiers": [
				{"namespace": ["test_metalake"], "name": "doris_catalog"},
				{"namespace": ["test_metalake"], "name": "ch_catalog"}
			]
		}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	catalogs, err := client.ListCatalogs(context.Background(), "test_metalake")
	if err != nil {
		t.Fatalf("ListCatalogs: %v", err)
	}
	if len(catalogs) != 2 {
		t.Fatalf("expected 2 catalogs, got %d", len(catalogs))
	}
	if catalogs[0].Name != "doris_catalog" {
		t.Errorf("catalog[0].Name = %q, want %q", catalogs[0].Name, "doris_catalog")
	}
	if catalogs[1].Name != "ch_catalog" {
		t.Errorf("catalog[1].Name = %q, want %q", catalogs[1].Name, "ch_catalog")
	}
}

func TestListCatalogNamesLoadsDetailsOnDemand(t *testing.T) {
	var mu sync.Mutex
	var requests []string
	listPath := "/api/metalakes/lake/catalogs"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests = append(requests, r.Method+" "+r.URL.RequestURI())
		mu.Unlock()
		switch r.URL.Path {
		case listPath:
			mustWrite(t, w, `{"code":0,"identifiers":[{"name":"target"},{"name":"broken"}]}`)
		case listPath + "/target":
			mustWrite(t, w, `{"catalog":{"name":"target","type":"RELATIONAL","provider":"jdbc-mysql"}}`)
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer server.Close()
	assertRequests := func(want ...string) {
		t.Helper()
		mu.Lock()
		defer mu.Unlock()
		if !slices.Equal(requests, want) {
			t.Fatalf("requests = %v, want %v", requests, want)
		}
	}

	client := NewGravitinoClient(GravitinoConfig{URI: server.URL})
	ctx := context.Background()
	names, err := client.ListCatalogNames(ctx, "lake")
	if err != nil || !slices.Equal(names, []string{"broken", "target"}) {
		t.Fatalf("ListCatalogNames = %v, %v", names, err)
	}
	assertRequests("GET " + listPath)

	detail, err := client.LoadCatalog(ctx, "lake", "target")
	if err != nil || detail != (CatalogInfo{Name: "target", CatalogType: "RELATIONAL", Provider: "jdbc-mysql"}) {
		t.Fatalf("LoadCatalog = %#v, %v", detail, err)
	}
	assertRequests("GET "+listPath, "GET "+listPath+"/target")

	_, err = client.LoadCatalog(ctx, "lake", "broken")
	var httpError *gravitinoHTTPError
	if !errors.As(err, &httpError) || httpError.statusCode != http.StatusServiceUnavailable {
		t.Fatalf("LoadCatalog(broken) = %v, want HTTP 503", err)
	}
}

func TestListCatalogNamesOverridesDetailsQuery(t *testing.T) {
	const originalQuery = "details=true&cb=a/b/&det%61ils=true&cb=second%20value"
	const namesQuery = "cb=a/b/&cb=second%20value&details=false"
	requestQueries := make(chan string, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/prefix/api/metalakes/lake/catalogs" {
			http.NotFound(w, r)
			return
		}
		select {
		case requestQueries <- r.URL.RawQuery:
			mustWrite(t, w, `{"identifiers":[{"name":"catalog"}]}`)
		default:
			http.Error(w, "unexpected extra request", http.StatusBadRequest)
		}
	}))
	defer server.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: server.URL + "/prefix/?" + originalQuery})
	names, err := client.ListCatalogNames(context.Background(), "lake")
	if err != nil || !slices.Equal(names, []string{"catalog"}) {
		t.Fatalf("ListCatalogNames = %v, %v", names, err)
	}
	if _, err := client.ListCatalogs(context.Background(), "lake"); err != nil {
		t.Fatal(err)
	}
	close(requestQueries)
	var queries []string
	for query := range requestQueries {
		queries = append(queries, query)
	}
	if want := []string{namesQuery, originalQuery}; !slices.Equal(queries, want) {
		t.Fatalf("request queries = %q, want %q", queries, want)
	}
}

func TestListCatalogNamesClassifiesErrors(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   MetadataErrorClass
	}{
		{"authentication", http.StatusUnauthorized, "", MetadataAuthentication},
		{"permission", http.StatusForbidden, "", MetadataPermission},
		{"malformed entry", http.StatusOK, `{"identifiers":[{"name":""}]}`, MetadataMapping},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				mustWrite(t, w, tc.body)
			}))
			defer server.Close()
			client := NewGravitinoClient(GravitinoConfig{URI: server.URL})
			names, err := client.ListCatalogNames(context.Background(), "lake")
			var metadataError *MetadataError
			if names != nil || !errors.As(err, &metadataError) || metadataError.Class != tc.want {
				t.Fatalf("ListCatalogNames = %v, %v, want %s", names, err, tc.want)
			}
		})
	}
}

func TestListCatalogsEmpty(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mustWrite(t, w, `{"code":0,"identifiers":[]}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	catalogs, err := client.ListCatalogs(context.Background(), "test_metalake")
	if err != nil {
		t.Fatalf("ListCatalogs: %v", err)
	}
	if len(catalogs) != 0 {
		t.Fatalf("expected 0 catalogs, got %d", len(catalogs))
	}
}

func TestGravitinoHTTPTimeoutSeconds(t *testing.T) {
	client := NewGravitinoClient(GravitinoConfig{
		URI:                "http://gravitino",
		HTTPTimeoutSeconds: 23,
	})
	if client.httpClient.Timeout != 23*time.Second {
		t.Fatalf("HTTP timeout = %s, want 23s", client.httpClient.Timeout)
	}
}

func TestGravitinoURIUserinfoBecomesAuthorizationWithoutLeakingIntoErrors(t *testing.T) {
	var authorization string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authorization = r.Header.Get("Authorization")
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	withUserinfo := strings.Replace(srv.URL, "://", "://admin:s3cr3t@", 1)
	client := NewGravitinoClient(GravitinoConfig{URI: withUserinfo})
	_, err := client.ListCatalogs(context.Background(), "lake")
	if err == nil {
		t.Fatal("expected HTTP error")
	}
	if authorization != "Basic "+base64.StdEncoding.EncodeToString([]byte("admin:s3cr3t")) {
		t.Fatalf("unexpected authorization header: %q", authorization)
	}
	message := err.Error()
	if strings.Contains(message, "admin") || strings.Contains(message, "s3cr3t") {
		t.Fatalf("credentials leaked in error: %s", message)
	}
}

func TestSanitizedURLRedactsAllQueryValues(t *testing.T) {
	value := sanitizedURL(
		"http://admin:s3cr3t@gravitino/api?pwd=pwd-value&passcode=passcode-value" +
			"&X-Amz-Signature=signature-value&catalog=sales#fragment-secret",
	)
	for _, secret := range []string{
		"admin", "s3cr3t", "pwd-value", "passcode-value", "signature-value", "sales",
		"fragment-secret",
	} {
		if strings.Contains(value, secret) {
			t.Fatalf("sensitive URL data %q was not redacted: %s", secret, value)
		}
	}
	parsed, err := url.Parse(value)
	if err != nil {
		t.Fatalf("sanitized URL is invalid: %v", err)
	}
	for key, values := range parsed.Query() {
		for _, queryValue := range values {
			if queryValue != "***" {
				t.Fatalf("query value %q for %q was not redacted: %s", queryValue, key, value)
			}
		}
	}
}

func TestMalformedGravitinoURIDoesNotLeakUserinfoThroughWrappedCause(t *testing.T) {
	client := NewGravitinoClient(GravitinoConfig{
		URI: "http://admin:s3cr3t@%gh/path?token=query-secret#fragment-secret",
	})
	_, err := client.ListCatalogs(context.Background(), "lake")
	if err == nil {
		t.Fatal("expected malformed URI error")
	}
	for current := err; current != nil; current = errors.Unwrap(current) {
		message := current.Error()
		for _, secret := range []string{"admin", "s3cr3t", "query-secret", "fragment-secret"} {
			if strings.Contains(message, secret) {
				t.Fatalf("credential %q leaked through wrapped error: %s", secret, message)
			}
		}
	}
}

func TestSchemeLessGravitinoURIDoesNotLeakOpaqueUserinfo(t *testing.T) {
	client := NewGravitinoClient(GravitinoConfig{URI: "admin:s3cr3t@host:8090"})
	_, err := client.ListCatalogs(context.Background(), "lake")
	if err == nil {
		t.Fatal("expected scheme-less URI error")
	}
	if strings.Contains(client.uri, "admin") || strings.Contains(client.uri, "s3cr3t") {
		t.Fatalf("credentials retained in client URI: %s", client.uri)
	}
	for current := err; current != nil; current = errors.Unwrap(current) {
		if strings.Contains(current.Error(), "admin") || strings.Contains(current.Error(), "s3cr3t") {
			t.Fatalf("credentials leaked through wrapped error: %s", current)
		}
	}
	provider := &GravitinoMetadataProvider{Client: client, Metalake: "lake"}
	_, err = provider.ListCatalogs(context.Background())
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataInvalidConfig {
		t.Fatalf("expected scheme-less URI to be INVALID_CONFIG, got %v", err)
	}
}

func TestMalformedGravitinoURIRejectsUserinfoBeforeApparentScheme(t *testing.T) {
	client := NewGravitinoClient(GravitinoConfig{URI: "admin:s3cr3t@mysql://host"})
	_, err := client.ListCatalogs(context.Background(), "lake")
	if err == nil {
		t.Fatal("expected malformed URI error")
	}
	for current := error(err); current != nil; current = errors.Unwrap(current) {
		message := current.Error()
		if strings.Contains(message, "admin") || strings.Contains(message, "s3cr3t") {
			t.Fatalf("credentials leaked through malformed URI error: %s", message)
		}
	}
	if strings.Contains(client.uri, "admin") || strings.Contains(client.uri, "s3cr3t") {
		t.Fatalf("credentials retained in client URI: %s", client.uri)
	}
}

func TestMalformedGravitinoURIRejectsDelimiterInsideUserinfo(t *testing.T) {
	tests := []struct {
		name    string
		uri     string
		secrets []string
	}{
		{
			name:    "fragment before userinfo separator and parse failure",
			uri:     "http://admin:s3cr3t#fragment@host",
			secrets: []string{"admin", "s3cr3t"},
		},
		{
			name:    "query before userinfo separator and parse failure",
			uri:     "http://reader:p4ssword?option@host",
			secrets: []string{"reader", "p4ssword"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client := NewGravitinoClient(GravitinoConfig{URI: test.uri})
			_, err := client.ListCatalogs(context.Background(), "lake")
			if err == nil {
				t.Fatal("expected malformed URI error")
			}
			for current := error(err); current != nil; current = errors.Unwrap(current) {
				for _, secret := range test.secrets {
					if strings.Contains(current.Error(), secret) {
						t.Fatalf("credential %q leaked through malformed URI error: %s", secret, current)
					}
				}
			}
			for _, secret := range test.secrets {
				if strings.Contains(client.uri, secret) {
					t.Fatalf("credential %q retained in client URI: %s", secret, client.uri)
				}
			}
			provider := &GravitinoMetadataProvider{Client: client, Metalake: "lake"}
			_, providerErr := provider.ListCatalogs(context.Background())
			var metadataErr *MetadataError
			if !errors.As(providerErr, &metadataErr) || metadataErr.Class != MetadataInvalidConfig {
				t.Fatalf("expected malformed URI to be INVALID_CONFIG, got %v", providerErr)
			}
		})
	}
}

func TestValidGravitinoURIAllowsAtSignInQueryAndFragment(t *testing.T) {
	var authorization string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authorization = r.Header.Get("Authorization")
		if r.URL.Path != "/prefix@tenant/api/metalakes/lake/catalogs" {
			http.Error(w, "unexpected path", http.StatusNotFound)
			return
		}
		if r.URL.Query().Get("cb") != "a@b" {
			http.Error(w, "unexpected query", http.StatusBadRequest)
			return
		}
		mustWrite(t, w, `{"code":0,"identifiers":[]}`)
	}))
	defer srv.Close()

	uri := strings.Replace(srv.URL, "://", "://user:p@ssword@", 1) +
		"/prefix@tenant?cb=a%40b#fragment@local"
	client := NewGravitinoClient(GravitinoConfig{URI: uri})
	if _, err := client.ListCatalogs(context.Background(), "lake"); err != nil {
		t.Fatalf("valid URI with @ in query/fragment failed: %v", err)
	}
	if authorization != "Basic "+base64.StdEncoding.EncodeToString([]byte("user:p@ssword")) {
		t.Fatalf("unexpected authorization header: %q", authorization)
	}
}

func TestGravitinoURIKeepsTrailingSlashInQueryValue(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/prefix/api/metalakes/lake/catalogs" {
			http.Error(w, "unexpected path", http.StatusNotFound)
			return
		}
		if r.URL.Query().Get("cb") != "a/b/" {
			http.Error(w, "unexpected query", http.StatusBadRequest)
			return
		}
		mustWrite(t, w, `{"code":0,"identifiers":[]}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL + "/prefix/?cb=a/b/"})
	if _, err := client.ListCatalogs(context.Background(), "lake"); err != nil {
		t.Fatalf("query value ending in slash was changed: %v", err)
	}
}

func TestInvalidGravitinoEndpointFailsBeforeSendingRequest(t *testing.T) {
	for _, invalidURI := range []string{
		"http://:8090",
		"http://host:",
		"http://host:abc",
		"http://host:0",
		"http://host:65536",
	} {
		t.Run(invalidURI, func(t *testing.T) {
			client := NewGravitinoClient(GravitinoConfig{URI: invalidURI})
			requestCount := 0
			client.httpClient = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				requestCount++
				return nil, errors.New("request must not be sent")
			})}
			provider := &GravitinoMetadataProvider{Client: client, Metalake: "lake"}
			_, err := provider.ListCatalogs(context.Background())
			var metadataErr *MetadataError
			if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataInvalidConfig {
				t.Fatalf("expected INVALID_CONFIG, got %v", err)
			}
			if requestCount != 0 {
				t.Fatalf("invalid endpoint sent %d request(s)", requestCount)
			}
		})
	}
}

func TestGravitinoEndpointIPv6Validation(t *testing.T) {
	tests := []struct {
		uri   string
		valid bool
	}{
		{uri: "http://[::1]", valid: true},
		{uri: "https://[2001:db8::1]:8443", valid: true},
		{uri: "http://[::1]:", valid: false},
		{uri: "http://[::1]:65536", valid: false},
	}
	for _, test := range tests {
		t.Run(test.uri, func(t *testing.T) {
			parsed, err := url.Parse(test.uri)
			if actual := isValidGravitinoBaseURL(parsed, err); actual != test.valid {
				t.Fatalf("isValidGravitinoBaseURL(%q) = %t, want %t", test.uri, actual, test.valid)
			}
		})
	}
}

func TestMalformedGravitinoURICannotTurnTailIntoRequestTarget(t *testing.T) {
	client := NewGravitinoClient(GravitinoConfig{
		URI: "http://user:pass?x@http://evil.internal:8090",
	})
	requestCount := 0
	client.httpClient = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		requestCount++
		return nil, errors.New("request must not be sent")
	})}
	provider := &GravitinoMetadataProvider{Client: client, Metalake: "lake"}
	_, err := provider.ListCatalogs(context.Background())
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataInvalidConfig {
		t.Fatalf("expected INVALID_CONFIG, got %v", err)
	}
	if requestCount != 0 {
		t.Fatalf("malformed URI sent %d request(s)", requestCount)
	}
	if strings.Contains(client.uri, "evil.internal") || strings.Contains(client.uri, "user") ||
		strings.Contains(client.uri, "pass") {
		t.Fatalf("malformed URI retained executable or sensitive data: %q", client.uri)
	}
}

func TestGravitinoRequestCauseRedactsSensitiveQueryValues(t *testing.T) {
	client := NewGravitinoClient(GravitinoConfig{
		URI: "http://127.0.0.1:1?token=query-secret&catalog=sales",
	})
	_, err := client.ListCatalogs(context.Background(), "lake")
	if err == nil {
		t.Fatal("expected request error")
	}
	for current := error(err); current != nil; current = errors.Unwrap(current) {
		if strings.Contains(current.Error(), "query-secret") {
			t.Fatalf("sensitive query value leaked through wrapped error: %s", current)
		}
	}
}

func TestSanitizeRequestCausePreservesErrorIdentityAndOriginal(t *testing.T) {
	original := &url.Error{
		Op:  "Get",
		URL: "http://gravitino/api?token=query-secret",
		Err: syscall.ECONNREFUSED,
	}
	sanitized := sanitizeRequestCause(original)
	if sanitized == original {
		t.Fatal("sanitizeRequestCause mutated the original error")
	}
	if original.URL != "http://gravitino/api?token=query-secret" {
		t.Fatalf("original URL was modified: %s", original.URL)
	}
	if strings.Contains(sanitized.Error(), "query-secret") {
		t.Fatalf("sanitized error leaked query value: %s", sanitized)
	}
	if !errors.Is(sanitized, syscall.ECONNREFUSED) {
		t.Fatalf("sanitized error lost its cause identity: %v", sanitized)
	}
	var sanitizedURLError *url.Error
	if !errors.As(sanitized, &sanitizedURLError) {
		t.Fatalf("sanitized error lost url.Error type: %v", sanitized)
	}
}

func TestListCatalogsFallback(t *testing.T) {
	// Test fallback: "catalogs" format with type/provider
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mustWrite(t, w, `{
			"catalogs": [
				{"name": "cat1", "type": "RELATIONAL", "provider": "doris"}
			]
		}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	catalogs, err := client.ListCatalogs(context.Background(), "m1")
	if err != nil {
		t.Fatalf("ListCatalogs: %v", err)
	}
	if len(catalogs) != 1 {
		t.Fatalf("expected 1 catalog, got %d", len(catalogs))
	}
	if catalogs[0].Name != "cat1" {
		t.Errorf("catalog[0].Name = %q", catalogs[0].Name)
	}
	if catalogs[0].Provider != "doris" {
		t.Errorf("catalog[0].Provider = %q, want %q", catalogs[0].Provider, "doris")
	}
}

func TestGravitinoMetadataProviderCompletesCatalogIdentity(t *testing.T) {
	var detailRequests int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/metalakes/m1/catalogs":
			mustWrite(t, w, `{"identifiers":[{"name":"doris_catalog"},{"name":"mysql_catalog"}]}`)
		case "/api/metalakes/m1/catalogs/doris_catalog":
			detailRequests++
			mustWrite(t, w, `{"name":"doris_catalog","type":"RELATIONAL","provider":"jdbc-doris"}`)
		case "/api/metalakes/m1/catalogs/mysql_catalog":
			detailRequests++
			mustWrite(t, w, `{"name":"mysql_catalog","type":"RELATIONAL","provider":"jdbc-mysql"}`)
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	defer srv.Close()

	provider := &GravitinoMetadataProvider{
		Client: NewGravitinoClient(GravitinoConfig{URI: srv.URL}), Metalake: "m1",
	}
	catalogs, err := provider.ListCatalogs(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if detailRequests != 2 || len(catalogs) != 2 {
		t.Fatalf("catalog identity completion requests=%d catalogs=%#v", detailRequests, catalogs)
	}
	if catalogs[0].Type != "RELATIONAL" || catalogs[0].Provider != "jdbc-doris" ||
		catalogs[1].Type != "RELATIONAL" || catalogs[1].Provider != "jdbc-mysql" {
		t.Fatalf("catalog provider/type was not preserved: %#v", catalogs)
	}
}

func TestGravitinoBoundCatalogLookupDoesNotLoadUnrelatedDetails(t *testing.T) {
	var unrelatedDetailRequests int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/metalakes/m1/catalogs":
			mustWrite(t, w, `{"identifiers":[{"name":"target"},{"name":"unrelated"}]}`)
		case "/api/metalakes/m1/catalogs/target":
			mustWrite(t, w, `{"name":"target","type":"RELATIONAL","provider":"jdbc-mysql"}`)
		case "/api/metalakes/m1/catalogs/unrelated":
			unrelatedDetailRequests++
			http.Error(w, "unrelated detail must not be loaded", http.StatusInternalServerError)
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	defer srv.Close()

	provider := &GravitinoMetadataProvider{
		Client: NewGravitinoClient(GravitinoConfig{URI: srv.URL}), Metalake: "m1",
	}
	catalogs, err := provider.listBoundCatalogs(context.Background(), "target")
	if err != nil || len(catalogs) != 1 || catalogs[0].Name != "target" ||
		catalogs[0].Provider != "jdbc-mysql" || unrelatedDetailRequests != 0 {
		t.Fatalf("bound catalog lookup loaded unrelated details: %#v, %v, requests=%d",
			catalogs, err, unrelatedDetailRequests)
	}
}

func TestListSchemas(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/metalakes/m1/catalogs/cat1/schemas" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		mustWrite(t, w, `{
			"code": 0,
			"identifiers": [
				{"namespace": ["m1", "cat1"], "name": "default"},
				{"namespace": ["m1", "cat1"], "name": "analytics"},
				{"namespace": ["m1", "cat1"], "name": "system"}
			]
		}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	schemas, err := client.ListSchemas(context.Background(), "m1", "cat1")
	if err != nil {
		t.Fatalf("ListSchemas: %v", err)
	}
	if len(schemas) != 3 {
		t.Fatalf("expected all 3 schemas, got %d", len(schemas))
	}
	if schemas[0].Name != "default" || schemas[0].Catalog != "cat1" {
		t.Errorf("schema[0] = %+v", schemas[0])
	}
	if schemas[1].Name != "analytics" || schemas[2].Name != "system" {
		t.Errorf("schema[1].Name = %q, want %q", schemas[1].Name, "analytics")
	}
}

func TestGravitinoMetadataProviderFiltersSystemSchemasOnlyWhenRequested(t *testing.T) {
	catalogRequests := 0
	schemaRequests := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/metalakes/m1/catalogs/cat1":
			catalogRequests++
			mustWrite(t, w, `{"name":"cat1","type":"RELATIONAL","provider":"jdbc-clickhouse"}`)
		case "/api/metalakes/m1/catalogs/cat1/schemas":
			schemaRequests++
			mustWrite(t, w, `{"identifiers":[{"name":"default"},{"name":"system"},{"name":"information_schema"}]}`)
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	defer srv.Close()

	provider := &GravitinoMetadataProvider{
		Client: NewGravitinoClient(GravitinoConfig{URI: srv.URL}), Metalake: "m1",
	}
	all, err := provider.ListSchemas(context.Background(), "cat1")
	if err != nil || len(all) != 3 || catalogRequests != 0 || schemaRequests != 1 {
		t.Fatalf("default path must list without catalog lookup: %#v, %v", all, err)
	}
	filtered, err := provider.ListSchemas(context.Background(), "cat1", false)
	if err != nil || len(filtered) != 1 || filtered[0].Name != "default" ||
		catalogRequests != 1 || schemaRequests != 2 {
		t.Fatalf("filtered path must load catalog once per call: %#v, %v", filtered, err)
	}
}

func TestGravitinoMetadataProviderSupportsLakehouseProviders(t *testing.T) {
	for _, testCase := range []struct {
		name     string
		provider string
	}{
		{name: "generic", provider: "lakehouse-generic"},
		{name: "iceberg", provider: "lakehouse-iceberg"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/metalakes/m1/catalogs/cat1":
					mustWrite(t, w, fmt.Sprintf(
						`{"name":"cat1","type":"RELATIONAL","provider":%q}`,
						testCase.provider))
				case "/api/metalakes/m1/catalogs/cat1/schemas":
					mustWrite(t, w, `{"identifiers":[{"name":"sales"},{"name":"analytics"}]}`)
				default:
					http.Error(w, "unexpected request", http.StatusNotFound)
				}
			}))
			defer srv.Close()

			provider := &GravitinoMetadataProvider{
				Client: NewGravitinoClient(GravitinoConfig{URI: srv.URL}), Metalake: "m1",
			}
			all, err := provider.ListSchemas(context.Background(), "cat1")
			if err != nil || len(all) != 2 {
				t.Fatalf("default lakehouse schema listing failed: %#v, %v", all, err)
			}
			filtered, err := provider.ListSchemas(context.Background(), "cat1", false)
			if err != nil || len(filtered) != 2 || filtered[0].Name != "analytics" || filtered[1].Name != "sales" {
				t.Fatalf("lakehouse schemas should pass through server-visible namespaces: %#v, %v", filtered, err)
			}
			privileges, err := provider.ListDatabasePrivileges(context.Background(), "cat1")
			if err != nil || len(privileges) != 2 {
				t.Fatalf("lakehouse privilege scope failed: %#v, %v", privileges, err)
			}
			for _, privilege := range privileges {
				if privilege.CanSelect != nil || privilege.CanInsert != nil || privilege.CanUpdate != nil ||
					privilege.CanDelete != nil || privilege.CanCreateTable != nil ||
					privilege.CanCreateDistributedTable != nil {
					t.Fatalf("lakehouse privileges must remain unknown: %#v", privilege)
				}
			}
		})
	}
}

func TestGravitinoMetadataProviderRejectsUnknownProviderForFiltering(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/metalakes/m1/catalogs/cat1" {
			http.Error(w, "schema request must not be reached", http.StatusInternalServerError)
			return
		}
		mustWrite(t, w, `{"name":"cat1","type":"RELATIONAL","provider":"lakehouse-unknown"}`)
	}))
	defer srv.Close()

	provider := &GravitinoMetadataProvider{
		Client: NewGravitinoClient(GravitinoConfig{URI: srv.URL}), Metalake: "m1",
	}
	_, err := provider.ListSchemas(context.Background(), "cat1", false)
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataMapping {
		t.Fatalf("unknown provider must fail closed as mapping error: %v", err)
	}
}

func TestGravitinoMetadataProviderUnknownPrivilegesUseDefaultSchemaScope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/metalakes/m1/catalogs/cat1":
			mustWrite(t, w, `{"name":"cat1","type":"RELATIONAL","provider":"jdbc-mysql"}`)
		case "/api/metalakes/m1/catalogs/cat1/schemas":
			mustWrite(t, w, `{"identifiers":[{"name":"default"},{"name":"system"},{"name":"information_schema"}]}`)
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	defer srv.Close()

	provider := &GravitinoMetadataProvider{
		Client: NewGravitinoClient(GravitinoConfig{URI: srv.URL}), Metalake: "m1",
	}
	privileges, err := provider.ListDatabasePrivileges(context.Background(), "cat1")
	if err != nil || len(privileges) != 2 || privileges[0].Name != "default" || privileges[1].Name != "system" {
		t.Fatalf("unknown privilege records must use default schema scope: %#v, %v", privileges, err)
	}
	for _, privilege := range privileges {
		if privilege.CanSelect != nil || privilege.CanInsert != nil || privilege.CanUpdate != nil ||
			privilege.CanDelete != nil || privilege.CanCreateTable != nil ||
			privilege.CanCreateDistributedTable != nil {
			t.Fatalf("unknown privilege was inferred: %#v", privilege)
		}
	}
}

func TestGravitinoMetadataProviderRejectsNonRelationalCatalogForFiltering(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/metalakes/m1/catalogs/cat1" {
			http.Error(w, "unexpected schema request", http.StatusInternalServerError)
			return
		}
		mustWrite(t, w, `{"name":"cat1","type":"FILESET","provider":"hive"}`)
	}))
	defer srv.Close()

	provider := &GravitinoMetadataProvider{
		Client: NewGravitinoClient(GravitinoConfig{URI: srv.URL}), Metalake: "m1",
	}
	_, err := provider.ListSchemas(context.Background(), "cat1", false)
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataMapping {
		t.Fatalf("non-relational catalog must fail closed as mapping error: %v", err)
	}
}

func TestListTables(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/metalakes/m1/catalogs/cat1/schemas/sch1/tables" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		mustWrite(t, w, `{
			"code": 0,
			"identifiers": [
				{"namespace": ["m1", "cat1", "sch1"], "name": "users"},
				{"namespace": ["m1", "cat1", "sch1"], "name": "orders"}
			]
		}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	tables, err := client.ListTables(context.Background(), "m1", "cat1", "sch1")
	if err != nil {
		t.Fatalf("ListTables: %v", err)
	}
	if len(tables) != 2 {
		t.Fatalf("expected 2 tables, got %d", len(tables))
	}
	if tables[0].Name != "users" || tables[0].Schema != "sch1" || tables[0].Catalog != "cat1" {
		t.Errorf("table[0] = %+v", tables[0])
	}
}

func TestListTablesEmpty(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mustWrite(t, w, `{"code":0,"identifiers":[]}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	tables, err := client.ListTables(context.Background(), "m1", "cat1", "sch1")
	if err != nil {
		t.Fatalf("ListTables: %v", err)
	}
	if len(tables) != 0 {
		t.Fatalf("expected 0 tables, got %d", len(tables))
	}
}

func TestListTablesHTTPError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"code":1002,"message":"backend unreachable"}`, http.StatusInternalServerError)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	_, err := client.ListTables(context.Background(), "m1", "c1", "s1")
	if err == nil {
		t.Fatal("expected error for HTTP 500, got nil")
	}
}

func TestListTablesContextCancel(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	_, err := client.ListTables(ctx, "m1", "c1", "s1")
	if err == nil {
		t.Fatal("expected error for cancelled context, got nil")
	}
}

func TestListTablesInvalidJSON(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mustWrite(t, w, `{"code":0,"identifiers":[`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	_, err := client.ListTables(context.Background(), "m1", "c1", "s1")
	if err == nil {
		t.Fatal("expected error for invalid JSON, got nil")
	}
}

func TestListTablesPreservesSanitizedGravitinoAPIError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mustWrite(t, w,
			`{"code":1002,"type":"RuntimeException","message":"backend down password=secret","identifiers":[]}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	_, err := client.ListTables(context.Background(), "m1", "c1", "s1")
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataMapping ||
		!strings.Contains(err.Error(), "RuntimeException: backend down") ||
		!strings.Contains(err.Error(), "Gravitino code 1002") || strings.Contains(err.Error(), "secret") {
		t.Fatalf("ListTables server error detail was hidden or not sanitized: %v", err)
	}
}

func TestFetchAllMetadata(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/metalakes/m1/catalogs":
			mustWrite(t, w, `{"code":0,"identifiers":[{"namespace":["m1"],"name":"cat1"}]}`)
		case "/api/metalakes/m1/catalogs/cat1/schemas":
			mustWrite(t, w, `{"code":0,"identifiers":[{"namespace":["m1","cat1"],"name":"db1"}]}`)
		case "/api/metalakes/m1/catalogs/cat1/schemas/db1/tables":
			mustWrite(t, w, `{"code":0,"identifiers":[{"namespace":["m1","cat1","db1"],"name":"t1"},{"namespace":["m1","cat1","db1"],"name":"t2"}]}`)
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	meta, err := client.FetchAllMetadata(context.Background(), "m1")
	if err != nil {
		t.Fatalf("FetchAllMetadata: %v", err)
	}
	tables := meta["cat1"]["db1"]
	if len(tables) != 2 {
		t.Fatalf("expected 2 tables, got %d", len(tables))
	}
	if tables[0] != "t1" || tables[1] != "t2" {
		t.Errorf("tables = %v, want [t1 t2]", tables)
	}
	strictMeta, err := client.FetchAllMetadataStrict(context.Background(), "m1")
	if err != nil || len(strictMeta["cat1"]["db1"]) != 2 {
		t.Fatalf("FetchAllMetadataStrict: %#v, %v", strictMeta, err)
	}
}

func TestFetchAllMetadataLenient(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/metalakes/m1/catalogs":
			mustWrite(t, w, `{"code":0,"identifiers":[{"namespace":["m1"],"name":"good_cat"},{"namespace":["m1"],"name":"bad_cat"}]}`)
		case "/api/metalakes/m1/catalogs/good_cat/schemas":
			mustWrite(t, w, `{"code":0,"identifiers":[{"namespace":["m1","good_cat"],"name":"db1"}]}`)
		case "/api/metalakes/m1/catalogs/good_cat/schemas/db1/tables":
			mustWrite(t, w, `{"code":0,"identifiers":[{"namespace":["m1","good_cat","db1"],"name":"t1"}]}`)
		case "/api/metalakes/m1/catalogs/bad_cat/schemas":
			http.Error(w, `{"code":1002,"message":"backend down"}`, http.StatusInternalServerError)
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	meta, skipped, err := client.FetchAllMetadataLenient(context.Background(), "m1")
	if err != nil {
		t.Fatalf("FetchAllMetadataLenient: %v", err)
	}
	if len(skipped) != 1 {
		t.Fatalf("expected 1 skipped, got %d", len(skipped))
	}
	if len(meta) != 1 {
		t.Fatalf("expected 1 catalog in result, got %d", len(meta))
	}
	if _, ok := meta["good_cat"]; !ok {
		t.Error("good_cat not found in result")
	}
	if _, ok := meta["bad_cat"]; ok {
		t.Error("bad_cat should not be in result")
	}
	tables := meta["good_cat"]["db1"]
	if len(tables) != 1 || tables[0] != "t1" {
		t.Errorf("tables = %v, want [t1]", tables)
	}
}

func TestGetCatalogProperties(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/metalakes/m1/catalogs/cat1" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		mustWrite(t, w, `{
			"name": "cat1",
			"type": "RELATIONAL",
			"provider": "doris",
			"properties": {
				"jdbc-url": "jdbc:mysql://127.0.0.1:9030",
				"jdbc-user": "root",
				"jdbc-password": "plain-text-password",
				"jdbc-pwd": "short-password",
				"s3-access-key-id": "access-key",
				"s3-secret-access-key": "secret-key",
				"oauthToken": "bearer-token",
				"client_credential": "credential",
				"userinfo-url": "https://user:password@service.example/path",
				"query-url": "jdbc:mysql://database:3306/app?ssl=true&password=secret",
				"fragment-url": "https://service.example/callback#access_token=fragment-token",
				"warehouse": "s3://bucket/warehouse",
				"public-key-format": "PEM"
			}
		}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	props, err := client.GetCatalogProperties(context.Background(), "m1", "cat1")
	if err != nil {
		t.Fatalf("GetCatalogProperties: %v", err)
	}
	if props["jdbc-url"] != "jdbc:mysql://127.0.0.1:9030" {
		t.Errorf("jdbc-url = %q", props["jdbc-url"])
	}
	for _, key := range []string{
		"jdbc-user",
		"jdbc-password",
		"jdbc-pwd",
		"s3-access-key-id",
		"s3-secret-access-key",
		"oauthToken",
		"client_credential",
		"userinfo-url",
		"query-url",
		"fragment-url",
	} {
		if _, ok := props[key]; ok {
			t.Errorf("sensitive catalog property %q was returned", key)
		}
	}
	if props["warehouse"] != "s3://bucket/warehouse" {
		t.Errorf("warehouse = %q", props["warehouse"])
	}
	if props["public-key-format"] != "PEM" {
		t.Errorf("public-key-format = %q", props["public-key-format"])
	}
}

func TestGetCatalogPropertiesWrappedResponse(t *testing.T) {
	// Real API wraps catalog in a "catalog" object
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mustWrite(t, w, `{
			"code": 0,
			"catalog": {
				"name": "cat1",
				"type": "relational",
				"provider": "jdbc-doris",
				"properties": {
					"jdbc-url": "jdbc:mysql://127.0.0.40:9031",
					"jdbc-user": "root",
					"api-key": "api-key-value"
				}
			}
		}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	props, err := client.GetCatalogProperties(context.Background(), "m1", "cat1")
	if err != nil {
		t.Fatalf("GetCatalogProperties: %v", err)
	}
	if props["jdbc-url"] != "jdbc:mysql://127.0.0.40:9031" {
		t.Errorf("jdbc-url = %q", props["jdbc-url"])
	}
	for _, key := range []string{"jdbc-user", "api-key"} {
		if _, ok := props[key]; ok {
			t.Errorf("sensitive wrapped catalog property %q was returned", key)
		}
	}
}

func TestGetCatalogPropertiesNoProperties(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mustWrite(t, w, `{"name":"cat1","type":"RELATIONAL","provider":"doris"}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	props, err := client.GetCatalogProperties(context.Background(), "m1", "cat1")
	if err != nil {
		t.Fatalf("GetCatalogProperties: %v", err)
	}
	if len(props) != 0 {
		t.Errorf("expected empty props, got %v", props)
	}
}

func TestHTTPError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	_, err := client.ListCatalogs(context.Background(), "m1")
	if err == nil {
		t.Fatal("expected error for HTTP 404, got nil")
	}
}

func TestHTTPErrorDoesNotExposeResponseBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"password":"secret","token":"query-secret"}`, http.StatusInternalServerError)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	_, err := client.ListCatalogs(context.Background(), "m1")
	if err == nil || strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "query-secret") {
		t.Fatalf("HTTP error exposed response body: %v", err)
	}
	classified := classifyGravitinoMetadataError(err)
	if strings.Contains(classified.Error(), "secret") || strings.Contains(classified.Error(), "query-secret") {
		t.Fatalf("classified HTTP error exposed response body: %v", classified)
	}
}

func TestConnectionRefused(t *testing.T) {
	client := NewGravitinoClient(GravitinoConfig{URI: "http://127.0.0.1:1"})
	_, err := client.ListCatalogs(context.Background(), "m1")
	if err == nil {
		t.Fatal("expected error for connection refused, got nil")
	}
}

func TestContextTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	_, err := client.ListCatalogs(ctx, "m1")
	if err == nil {
		t.Fatal("expected error for cancelled context, got nil")
	}
}

// --- Auth tests ---

func TestListCatalogsWithAuth(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Verify Basic Auth header is sent
		expectedAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("admin:secret123"))
		if r.Header.Get("Authorization") != expectedAuth {
			http.Error(w, fmt.Sprintf("expected auth %q, got %q",
				expectedAuth, r.Header.Get("Authorization")), http.StatusUnauthorized)
			return
		}
		mustWrite(t, w, `{"code":0,"identifiers":[{"namespace":["m1"],"name":"cat1"}]}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{
		URI:      srv.URL,
		Username: "admin",
		Password: "secret123",
	})
	catalogs, err := client.ListCatalogs(context.Background(), "m1")
	if err != nil {
		t.Fatalf("ListCatalogs with auth: %v", err)
	}
	if len(catalogs) != 1 || catalogs[0].Name != "cat1" {
		t.Errorf("catalogs = %+v", catalogs)
	}
}

func TestListTablesWithAuth(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		expectedAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("user:pass"))
		if r.Header.Get("Authorization") != expectedAuth {
			http.Error(w, fmt.Sprintf("unauthorized: got %q", r.Header.Get("Authorization")), http.StatusUnauthorized)
			return
		}
		mustWrite(t, w, `{"code":0,"identifiers":[{"namespace":["m1","c1","s1"],"name":"t1"}]}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{
		URI:      srv.URL,
		Username: "user",
		Password: "pass",
	})
	tables, err := client.ListTables(context.Background(), "m1", "c1", "s1")
	if err != nil {
		t.Fatalf("ListTables with auth: %v", err)
	}
	if len(tables) != 1 || tables[0].Name != "t1" {
		t.Errorf("tables = %+v", tables)
	}
}

func TestNoAuthHeaderWhenEmpty(t *testing.T) {
	// Verify that empty username/password does NOT send Authorization header.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Errorf("unexpected Authorization header: %q", r.Header.Get("Authorization"))
		}
		mustWrite(t, w, `{"code":0,"identifiers":[]}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{
		URI:      srv.URL,
		Username: "", // explicit empty
		Password: "",
	})
	_, err := client.ListTables(context.Background(), "m1", "c1", "s1")
	if err != nil {
		t.Fatalf("ListTables without auth: %v", err)
	}
}

func TestAuthWithUsernameOnly(t *testing.T) {
	// Verify that username-only (empty password) sends Basic Auth header
	// in the form "user:" — matching Scala GravitinoClient behaviour.
	expectedAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("admin:"))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := r.Header.Get("Authorization")
		if got != expectedAuth {
			t.Errorf("expected auth %q, got %q", expectedAuth, got)
		}
		mustWrite(t, w, `{"code":0,"identifiers":[{"namespace":["m1"],"name":"cat1"}]}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{
		URI:      srv.URL,
		Username: "admin",
		Password: "", // empty password — still sends "admin:"
	})
	catalogs, err := client.ListCatalogs(context.Background(), "m1")
	if err != nil {
		t.Fatalf("ListCatalogs with username-only auth: %v", err)
	}
	if len(catalogs) != 1 || catalogs[0].Name != "cat1" {
		t.Errorf("catalogs = %+v", catalogs)
	}
}

func TestAuthWithSpecialChars(t *testing.T) {
	// Verify that passwords with special characters (like :) are correctly encoded.
	// Base64("user:pass:with:colons") should work.
	username := "user"
	password := "pass:with:colons"
	expectedAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte(username+":"+password))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != expectedAuth {
			http.Error(w, fmt.Sprintf("expected auth %q, got %q",
				expectedAuth, r.Header.Get("Authorization")), http.StatusUnauthorized)
			return
		}
		mustWrite(t, w, `{"code":0,"identifiers":[{"namespace":["m1"],"name":"cat1"}]}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{
		URI:      srv.URL,
		Username: username,
		Password: password,
	})
	catalogs, err := client.ListCatalogs(context.Background(), "m1")
	if err != nil {
		t.Fatalf("ListCatalogs with special chars: %v", err)
	}
	if len(catalogs) != 1 {
		t.Errorf("expected 1 catalog, got %d", len(catalogs))
	}
}

func TestAuthHeaderValue(t *testing.T) {
	// Verify the exact Base64 encoding matches Scala's behavior:
	// Scala: Base64.getEncoder.encodeToString("admin:test123".getBytes(StandardCharsets.UTF_8))
	expected := "Basic " + base64.StdEncoding.EncodeToString([]byte("admin:test123"))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != expected {
			http.Error(w, fmt.Sprintf("expected auth %q, got %q",
				expected, r.Header.Get("Authorization")), http.StatusUnauthorized)
			return
		}
		mustWrite(t, w, `{"code":0,"identifiers":[]}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{
		URI:      srv.URL,
		Username: "admin",
		Password: "test123",
	})
	_, err := client.ListCatalogs(context.Background(), "m1")
	if err != nil {
		t.Fatalf("ListCatalogs: %v", err)
	}
}

// --- LoadTable tests ---

func TestLoadTable(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/metalakes/m1/catalogs/cat1/schemas/db1/tables/t1" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		mustWrite(t, w, `{
			"code": 0,
			"table": {
				"name": "t1",
				"comment": "\u7528\u6237\u8868",
				"columns": [
					{"name": "id", "type": "integer", "comment": "\u4e3b\u952eID"},
					{"name": "name", "type": "string", "comment": "\u7528\u6237\u540d"},
					{"name": "created_at", "type": "timestamp(0)", "comment": ""}
				],
				"partitioning": [{"strategy":"day","fieldName":"created_at"}]
			}
		}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	detail, err := client.LoadTable(context.Background(), "m1", "cat1", "db1", "t1")
	if err != nil {
		t.Fatalf("LoadTable: %v", err)
	}
	if detail.Name != "t1" {
		t.Errorf("Name = %q, want %q", detail.Name, "t1")
	}
	if detail.Comment != "\u7528\u6237\u8868" {
		t.Errorf("Comment = %q, want %q", detail.Comment, "\u7528\u6237\u8868")
	}
	if len(detail.Columns) != 3 {
		t.Fatalf("expected 3 columns, got %d", len(detail.Columns))
	}
	if detail.Columns[0].Name != "id" {
		t.Errorf("Columns[0].Name = %q, want %q", detail.Columns[0].Name, "id")
	}
	if detail.Columns[0].Type.String != "integer" {
		t.Errorf("Columns[0].Type = %q, want %q", detail.Columns[0].Type.String, "integer")
	}
	if detail.Columns[0].Comment != "\u4e3b\u952eID" {
		t.Errorf("Columns[0].Comment = %q, want %q", detail.Columns[0].Comment, "\u4e3b\u952eID")
	}
	if detail.Columns[2].Comment != "" {
		t.Errorf("Columns[2].Comment = %q, want empty", detail.Columns[2].Comment)
	}
}

func TestGravitinoMetadataProviderLoadTablePreservesNullable(t *testing.T) {
	requestCount := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount++
		if r.URL.Path != "/api/metalakes/m1/catalogs/cat1/schemas/db1/tables/t1" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		mustWrite(t, w, `{
			"code": 0,
			"table": {
				"name": "t1",
				"comment": "people",
				"properties": {
					"format": "lance",
					"format-version": "1",
					"location": "s3://bucket/t1",
					"safe": "value",
					"s3-secret-access-key": "do-not-return"
				},
				"columns": [
					{"name": "id", "type": "long unsigned", "nullable": false, "comment": "identifier"},
					{"name": "name", "type": "string", "nullable": true, "comment": "display name"}
				]
			}
		}`)
	}))
	defer srv.Close()

	provider := &GravitinoMetadataProvider{
		Client: NewGravitinoClient(GravitinoConfig{URI: srv.URL}), Metalake: "m1",
	}
	loaded, err := provider.LoadTable(context.Background(), "cat1", "db1", "t1")
	if err != nil {
		t.Fatal(err)
	}
	if requestCount != 1 {
		t.Fatalf("provider issued %d table requests, want 1", requestCount)
	}
	if len(loaded.Columns) != 2 || loaded.Columns[0].Nullable || !loaded.Columns[1].Nullable {
		t.Fatalf("provider did not preserve Gravitino nullability: %#v", loaded.Columns)
	}
	if loaded.Columns[1].DataType != "string" || loaded.Columns[1].Comment != "display name" ||
		loaded.Columns[1].OrdinalPosition != 2 {
		t.Fatalf("provider changed existing column metadata: %#v", loaded.Columns[1])
	}
	if loaded.StorageFormat != "lance" || loaded.Location != "s3://bucket/t1" ||
		loaded.Properties["format-version"] != "1" || loaded.Properties["safe"] != "value" {
		t.Fatalf("provider lost safe table properties: %#v", loaded)
	}
	if _, exists := loaded.Properties["s3-secret-access-key"]; exists {
		t.Fatalf("provider exposed sensitive table property: %#v", loaded.Properties)
	}
	if len(loaded.PartitionKeys) != 0 || loaded.Columns[0].PartitionKey || loaded.Columns[1].PartitionKey {
		t.Fatalf("unpartitioned table gained partition metadata: %#v", loaded)
	}
}

func TestGravitinoMetadataProviderProjectsPartitionSourceColumns(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mustWrite(t, w, `{
			"code": 0,
			"table": {
				"name": "events",
				"columns": [
					{"name": "event_time", "type": "timestamp(6)", "nullable": false, "comment": "event time"},
					{"name": "user_id", "type": "long", "nullable": false},
					{"name": "payload", "type": "string", "nullable": true},
					{"name": "ordinary", "type": "integer", "nullable": true}
				],
				"partitioning": [
					{"strategy": "bucket", "numBuckets": 16, "fieldNames": [["user_id"]]},
					{"strategy": "day", "fieldName": ["event_time"]},
					{"strategy": "function", "funcName": "custom", "funcArgs": [
						{"type": "function", "funcName": "nested", "funcArgs": [
							{"type": "field", "fieldName": ["payload", "region"]},
							{"type": "literal", "dataType": "integer", "value": "1"}
						]}
					]},
					{"strategy": "future_transform", "fieldName": ["ordinary"]},
					{"strategy": "identity", "fieldName": ["event_time"]}
				]
			}
		}`)
	}))
	defer srv.Close()

	provider := &GravitinoMetadataProvider{
		Client: NewGravitinoClient(GravitinoConfig{URI: srv.URL}), Metalake: "m1",
	}
	loaded, err := provider.LoadTable(context.Background(), "cat1", "db1", "events")
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded.PartitionKeys) != 3 {
		t.Fatalf("unexpected partition keys: %#v", loaded.PartitionKeys)
	}
	wantNames := []string{"event_time", "user_id", "payload"}
	wantTypes := []string{"timestamp(6)", "long", "string"}
	for index := range wantNames {
		if loaded.PartitionKeys[index].Name != wantNames[index] ||
			loaded.PartitionKeys[index].DataType != wantTypes[index] ||
			!loaded.PartitionKeys[index].PartitionKey {
			t.Fatalf("unexpected partition key %d: %#v", index, loaded.PartitionKeys[index])
		}
		if !loaded.Columns[index].PartitionKey {
			t.Fatalf("source column %q was not marked as partitioned", wantNames[index])
		}
	}
	if loaded.Columns[3].PartitionKey {
		t.Fatalf("unknown transform incorrectly marked ordinary column: %#v", loaded.Columns[3])
	}
}

func TestGravitinoMetadataProviderRejectsMissingPartitionSourceColumn(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mustWrite(t, w, `{"code":0,"table":{"name":"events","columns":[
			{"name":"id","type":"integer","nullable":false}],
			"partitioning":[{"strategy":"day","fieldName":["missing"]}]}}`)
	}))
	defer srv.Close()

	provider := &GravitinoMetadataProvider{
		Client: NewGravitinoClient(GravitinoConfig{URI: srv.URL}), Metalake: "m1",
	}
	_, err := provider.LoadTable(context.Background(), "cat1", "db1", "events")
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataMapping {
		t.Fatalf("expected MAPPING for missing partition source column, got %v", err)
	}
}

func TestGravitinoMetadataProviderListsRepresentablePartitionDetails(t *testing.T) {
	requestCount := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount++
		if r.URL.Path != "/api/metalakes/m1/catalogs/cat1/schemas/db1/tables/events/partitions" ||
			r.URL.Query().Get("details") != "true" {
			http.Error(w, "unexpected request", http.StatusNotFound)
			return
		}
		mustWrite(t, w, `{"code":0,"partitions":[
			{"type":"identity","name":"p2","fieldNames":[["region"],["day"]],
			 "values":[{"type":"literal","dataType":"string","value":"us"},
			           {"type":"literal","dataType":"string","value":""}],
			 "location":"/warehouse/p2","properties":{"key":"value"}},
			{"type":"list","name":"p3","lists":[],"properties":{"kind":"list"}},
			{"type":"range","name":"p1","properties":{"kind":"range"}}
		]}`)
	}))
	defer srv.Close()

	provider := &GravitinoMetadataProvider{
		Client: NewGravitinoClient(GravitinoConfig{URI: srv.URL}), Metalake: "m1",
	}
	partitions, err := provider.ListPartitions(context.Background(), "cat1", "db1", "events", 2)
	if err != nil {
		t.Fatal(err)
	}
	if requestCount != 1 || len(partitions) != 2 || partitions[0].Name != "p1" || partitions[1].Name != "p2" {
		t.Fatalf("unexpected sorted partitions: %#v", partitions)
	}
	if len(partitions[0].Values) != 0 || partitions[0].Properties["kind"] != "range" {
		t.Fatalf("range partition exposed unexpected data: %#v", partitions[0])
	}
	if partitions[1].Values["region"] != "us" || partitions[1].Values["day"] != "" ||
		partitions[1].Location != "/warehouse/p2" || partitions[1].Properties["key"] != "value" {
		t.Fatalf("identity partition lost representable data: %#v", partitions[1])
	}

	_, err = provider.ListPartitions(context.Background(), "cat1", "db1", "events", 0)
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataInvalidRequest {
		t.Fatalf("expected INVALID_REQUEST for non-positive maximum, got %v", err)
	}
	if requestCount != 1 {
		t.Fatalf("invalid maximum triggered an HTTP request")
	}
}

func TestGravitinoMetadataProviderMapsUnsupportedPartitionOperationsToUnavailable(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusMethodNotAllowed)
	}))
	defer srv.Close()

	provider := &GravitinoMetadataProvider{
		Client: NewGravitinoClient(GravitinoConfig{URI: srv.URL}), Metalake: "m1",
	}
	_, err := provider.ListPartitions(context.Background(), "cat1", "db1", "events", 10)
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataUnavailable {
		t.Fatalf("expected UNAVAILABLE for unsupported partition operations, got %v", err)
	}
}

func TestGravitinoMetadataProviderRejectsMismatchedTableName(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mustWrite(t, w, `{"code":0,"table":{"name":"other","comment":"people","columns":[]}}`)
	}))
	defer srv.Close()

	provider := &GravitinoMetadataProvider{
		Client: NewGravitinoClient(GravitinoConfig{URI: srv.URL}), Metalake: "m1",
	}
	_, err := provider.LoadTable(context.Background(), "cat1", "db1", "t1")
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataMapping {
		t.Fatalf("expected MAPPING for mismatched table name, got %v", err)
	}
}

func TestLoadTableEmptyColumns(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mustWrite(t, w, `{"code":0,"table":{"name":"t1","comment":"","columns":[]}}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	detail, err := client.LoadTable(context.Background(), "m1", "c1", "s1", "t1")
	if err != nil {
		t.Fatalf("LoadTable: %v", err)
	}
	if len(detail.Columns) != 0 {
		t.Errorf("expected 0 columns, got %d", len(detail.Columns))
	}
}

func TestLoadTableErrorResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mustWrite(t, w, `{"code":1002,"type":"RuntimeException","message":"backend down password=secret"}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	_, err := client.LoadTable(context.Background(), "m1", "c1", "s1", "t1")
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataMapping {
		t.Fatalf("expected MAPPING for code!=0 response, got %v", err)
	}
	if !strings.Contains(err.Error(), "RuntimeException: backend down") ||
		!strings.Contains(err.Error(), "Gravitino code 1002") || strings.Contains(err.Error(), "secret") {
		t.Fatalf("server error detail was hidden or not sanitized: %v", err)
	}
}

func TestLoadTableNotFound(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"code":1001,"message":"not found"}`, http.StatusNotFound)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	_, err := client.LoadTable(context.Background(), "m1", "c1", "s1", "t_nonexistent")
	if err == nil {
		t.Fatal("expected error for nonexistent table, got nil")
	}
}

func TestMalformedGravitinoTableResponsesAreMappingErrors(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{name: "api code", body: `{"code":1002,"message":"backend down","password":"secret"}`},
		{name: "root api code", body: `{"code":1002,"name":"t","columns":[]}`},
		{name: "null api code", body: `{"code":null,"name":"t","columns":[]}`},
		{name: "null table", body: `{"table":null,"name":"t","columns":[]}`},
		{name: "missing name", body: `{"code":0,"table":{"name":"","comment":"secret","columns":[]}}`},
		{name: "unexpected column type", body: `{"code":0,"table":{"name":"t","columns":[{"name":"c","type":{"type":"internal","catalogString":"secret"}}]}}`},
		{name: "missing columns", body: `{"code":0,"table":{"name":"t"}}`},
		{name: "missing column type", body: `{"code":0,"table":{"name":"t","columns":[{"name":"c"}]}}`},
		{name: "empty external type", body: `{"code":0,"table":{"name":"t","columns":[{"name":"c","type":{"type":"external"}}]}}`},
		{name: "invalid nullable", body: `{"code":0,"table":{"name":"t","columns":[{"name":"c","type":"integer","nullable":1}]}}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := parseGravitinoTableDetail([]byte(test.body))
			classified := classifyGravitinoMetadataError(err)
			if classified.Class != MetadataMapping {
				t.Fatalf("expected MAPPING, got %s: %v", classified.Class, classified)
			}
			if strings.Contains(classified.Error(), "secret") {
				t.Fatalf("response body leaked through mapping error: %v", classified)
			}
		})
	}
}

func TestGravitinoParsersAcceptSupportedLegacyListAndRootTableShapes(t *testing.T) {
	schemas, err := parseSchemas([]byte(`{"schemas":[{"name":"analytics"}]}`), "catalog")
	if err != nil || len(schemas) != 1 || schemas[0].Name != "analytics" {
		t.Fatalf("unexpected legacy schemas: %#v, %v", schemas, err)
	}
	tables, err := parseTables([]byte(`{"tables":[{"name":"events"}]}`), "analytics", "catalog")
	if err != nil || len(tables) != 1 || tables[0].Name != "events" {
		t.Fatalf("unexpected legacy tables: %#v, %v", tables, err)
	}
	detail, err := parseGravitinoTableDetail([]byte(`{"name":"events","comment":"raw","columns":[]}`))
	if err != nil || detail.Name != "events" || detail.Comment != "raw" {
		t.Fatalf("unexpected root table detail: %#v, %v", detail, err)
	}
	if _, err := parseSchemas([]byte(`{"schemas":null}`), "catalog"); err == nil {
		t.Fatal("expected null schemas to be a mapping error")
	}
	if _, err := parseSchemas([]byte(`{"identifiers":null,"schemas":[{"name":"analytics"}]}`), "catalog"); err == nil {
		t.Fatal("expected null identifiers to be a mapping error")
	}
	if _, err := parseCatalogs([]byte(`{"identifiers":null,"catalogs":[{"name":"catalog"}]}`)); err == nil {
		t.Fatal("expected null catalog identifiers to be a mapping error")
	}
}

func TestGravitinoMetadataProviderUsesStrictPartitionParser(t *testing.T) {
	body := []byte(`{"code":0,"table":{"name":"t","columns":[{"name":"c","type":"integer"}],"partitioning":[{"strategy":"day","fieldName":"c"}]}}`)
	_, err := parseGravitinoTableDetailWithPartitions(body)
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataMapping {
		t.Fatalf("expected partition-aware parser to reject malformed partition field, got %v", err)
	}
}

func TestLoadTableInvalidJSON(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mustWrite(t, w, `{"code":0,"table":`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	_, err := client.LoadTable(context.Background(), "m1", "c1", "s1", "t1")
	if err == nil {
		t.Fatal("expected error for invalid JSON, got nil")
	}
}

// --- FetchMetadata tests ---

func TestFetchMetadata(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/metalakes/m1/catalogs/cat1/schemas":
			mustWrite(t, w, `{"code":0,"identifiers":[
				{"namespace":["m1","cat1"],"name":"db1"},
				{"namespace":["m1","cat1"],"name":"db2"}
			]}`)
		case "/api/metalakes/m1/catalogs/cat1/schemas/db1/tables":
			mustWrite(t, w, `{"code":0,"identifiers":[
				{"namespace":["m1","cat1","db1"],"name":"users"},
				{"namespace":["m1","cat1","db1"],"name":"orders"}
			]}`)
		case "/api/metalakes/m1/catalogs/cat1/schemas/db2/tables":
			mustWrite(t, w, `{"code":0,"identifiers":[
				{"namespace":["m1","cat1","db2"],"name":"logs"}
			]}`)
		case "/api/metalakes/m1/catalogs/cat1/schemas/db1/tables/users":
			mustWrite(t, w, `{"code":0,"table":{"name":"users","comment":"\u7528\u6237\u8868","columns":[
				{"name":"id","type":"integer","comment":""},
				{"name":"name","type":"string","comment":"\u7528\u6237\u540d"}
			]}}`)
		case "/api/metalakes/m1/catalogs/cat1/schemas/db1/tables/orders":
			mustWrite(t, w, `{"code":0,"table":{"name":"orders","comment":"\u8ba2\u5355\u8868","columns":[
				{"name":"id","type":"integer","comment":""}
			]}}`)
		case "/api/metalakes/m1/catalogs/cat1/schemas/db2/tables/logs":
			mustWrite(t, w, `{"code":0,"table":{"name":"logs","comment":"","columns":[
				{"name":"msg","type":"string","comment":""}
			]}}`)
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	dbs, err := client.FetchMetadata(context.Background(), "m1", "cat1")
	if err != nil {
		t.Fatalf("FetchMetadata: %v", err)
	}
	if len(dbs) != 2 {
		t.Fatalf("expected 2 schemas, got %d", len(dbs))
	}
	// db1
	if dbs[0].Name != "db1" {
		t.Errorf("dbs[0].Name = %q, want %q", dbs[0].Name, "db1")
	}
	if len(dbs[0].Tables) != 2 {
		t.Fatalf("expected 2 tables in db1, got %d", len(dbs[0].Tables))
	}
	if dbs[0].Tables[0].Name != "users" {
		t.Errorf("dbs[0].Tables[0].Name = %q, want %q", dbs[0].Tables[0].Name, "users")
	}
	if len(dbs[0].Tables[0].Columns) != 2 {
		t.Errorf("expected 2 columns in users, got %d", len(dbs[0].Tables[0].Columns))
	}
	// db2
	if dbs[1].Name != "db2" {
		t.Errorf("dbs[1].Name = %q, want %q", dbs[1].Name, "db2")
	}
	if len(dbs[1].Tables) != 1 {
		t.Fatalf("expected 1 table in db2, got %d", len(dbs[1].Tables))
	}
	if dbs[1].Tables[0].Name != "logs" {
		t.Errorf("dbs[1].Tables[0].Name = %q, want %q", dbs[1].Tables[0].Name, "logs")
	}
}

func TestFetchMetadataSkipBrokenTable(t *testing.T) {
	// Verify that a failing table (e.g. Decimal > 38) is skipped while others succeed.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/metalakes/m1/catalogs/cat1/schemas":
			mustWrite(t, w, `{"code":0,"identifiers":[{"namespace":["m1","cat1"],"name":"db1"}]}`)
		case "/api/metalakes/m1/catalogs/cat1/schemas/db1/tables":
			mustWrite(t, w, `{"code":0,"identifiers":[
				{"namespace":["m1","cat1","db1"],"name":"good_table"},
				{"namespace":["m1","cat1","db1"],"name":"bad_decimal_table"},
				{"namespace":["m1","cat1","db1"],"name":"also_good"}
			]}`)
		case "/api/metalakes/m1/catalogs/cat1/schemas/db1/tables/good_table":
			mustWrite(t, w, `{"code":0,"table":{"name":"good_table","comment":"","columns":[{"name":"id","type":"integer","comment":""}]}}`)
		case "/api/metalakes/m1/catalogs/cat1/schemas/db1/tables/bad_decimal_table":
			http.Error(w, `{"code":1001,"message":"Decimal precision must be in range[1,38]: precision: 50"}`, http.StatusInternalServerError)
		case "/api/metalakes/m1/catalogs/cat1/schemas/db1/tables/also_good":
			mustWrite(t, w, `{"code":0,"table":{"name":"also_good","comment":"","columns":[{"name":"val","type":"long","comment":""}]}}`)
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	dbs, err := client.FetchMetadata(context.Background(), "m1", "cat1")
	if err != nil {
		t.Fatalf("FetchMetadata: %v", err)
	}
	if len(dbs) != 1 {
		t.Fatalf("expected 1 schema, got %d", len(dbs))
	}
	if len(dbs[0].Tables) != 2 {
		t.Fatalf("expected 2 tables (bad one skipped), got %d", len(dbs[0].Tables))
	}
	names := make([]string, len(dbs[0].Tables))
	for i, tb := range dbs[0].Tables {
		names[i] = tb.Name
	}
	if names[0] != "good_table" || names[1] != "also_good" {
		t.Errorf("tables = %v, want [good_table also_good]", names)
	}
}

func TestFetchMetadataNoSchemas(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mustWrite(t, w, `{"code":0,"identifiers":[]}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	dbs, err := client.FetchMetadata(context.Background(), "m1", "cat1")
	if err != nil {
		t.Fatalf("FetchMetadata: %v", err)
	}
	if len(dbs) != 0 {
		t.Errorf("expected 0 schemas, got %d", len(dbs))
	}
}

func TestFetchMetadataSchemaError(t *testing.T) {
	// Verify that ListSchemas failure propagates as an error.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"code":1002,"message":"backend unreachable"}`, http.StatusInternalServerError)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	_, err := client.FetchMetadata(context.Background(), "m1", "cat1")
	if err == nil {
		t.Fatal("expected error for ListSchemas failure, got nil")
	}
}

// --- ColumnType unmarshaling tests ---

func TestLoadTableWithExternalTypes(t *testing.T) {
	// Verify that external type objects (e.g. LowCardinality, Enum8) are parsed correctly.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mustWrite(t, w, `{
			"code": 0,
			"table": {
				"name": "t1",
				"comment": "",
				"columns": [
					{"name": "a", "type": "integer", "comment": ""},
					{"name": "b", "type": {"type": "external", "catalogString": "LowCardinality(String)"}, "comment": "lowcard"},
					{"name": "c", "type": {"type": "external", "catalogString": "Enum8('a' = 1, 'b' = 2)"}, "comment": "enum"}
				]
			}
		}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	detail, err := client.LoadTable(context.Background(), "m1", "c1", "s1", "t1")
	if err != nil {
		t.Fatalf("LoadTable: %v", err)
	}
	if len(detail.Columns) != 3 {
		t.Fatalf("expected 3 columns, got %d", len(detail.Columns))
	}
	if detail.Columns[0].Type.String != "integer" {
		t.Errorf("column a type = %q, want %q", detail.Columns[0].Type.String, "integer")
	}
	if detail.Columns[1].Type.String != "LowCardinality(String)" {
		t.Errorf("column b type = %q, want %q", detail.Columns[1].Type.String, "LowCardinality(String)")
	}
	if detail.Columns[2].Type.String != "Enum8('a' = 1, 'b' = 2)" {
		t.Errorf("column c type = %q, want %q", detail.Columns[2].Type.String, "Enum8('a' = 1, 'b' = 2)")
	}
}

func TestGravitinoMetadataProviderParsesSharedComplexTypes(t *testing.T) {
	manifest := loadGravitinoFixtureManifest(t)
	fixture := manifest.Cases["complex"]
	body, err := os.ReadFile(filepath.Join("..", "testdata", "gravitino", "hive-table", fixture.Response))
	if err != nil {
		t.Fatal(err)
	}
	expectedBody, err := os.ReadFile(
		filepath.Join("..", "testdata", "gravitino", "hive-table", fixture.Expected))
	if err != nil {
		t.Fatal(err)
	}
	var expected struct {
		Table   string `json:"table"`
		Columns []struct {
			Name     string `json:"name"`
			DataType string `json:"dataType"`
			Nullable bool   `json:"nullable"`
		} `json:"columns"`
		PartitionKeys []string `json:"partitionKeys"`
	}
	if err := json.Unmarshal(expectedBody, &expected); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mustWrite(t, w, string(body))
	}))
	defer srv.Close()
	provider := &GravitinoMetadataProvider{
		Client: NewGravitinoClient(GravitinoConfig{URI: srv.URL}), Metalake: "m1",
	}

	clientTable, err := provider.Client.LoadTable(context.Background(), "m1", "cat1", "db1", expected.Table)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := provider.LoadTable(context.Background(), "cat1", "db1", expected.Table)
	if err != nil {
		t.Fatal(err)
	}
	columns, err := provider.ListColumns(context.Background(), "cat1", "db1", expected.Table)
	if err != nil {
		t.Fatal(err)
	}
	if len(clientTable.Columns) != len(expected.Columns) || len(loaded.Columns) != len(expected.Columns) ||
		len(columns) != len(expected.Columns) {
		t.Fatalf("unexpected columns: client=%#v loaded=%#v listed=%#v",
			clientTable.Columns, loaded.Columns, columns)
	}
	for index, value := range expected.Columns {
		if clientTable.Columns[index].Name != value.Name || clientTable.Columns[index].Type.String != value.DataType ||
			loaded.Columns[index].Name != value.Name || loaded.Columns[index].DataType != value.DataType ||
			loaded.Columns[index].Nullable != value.Nullable || columns[index].Name != loaded.Columns[index].Name ||
			columns[index].DataType != loaded.Columns[index].DataType ||
			columns[index].Nullable != loaded.Columns[index].Nullable ||
			columns[index].PartitionKey != loaded.Columns[index].PartitionKey {
			t.Fatalf("unexpected column %d: loaded=%#v listed=%#v expected=%#v",
				index, loaded.Columns[index], columns[index], value)
		}
	}
	if len(loaded.PartitionKeys) != len(expected.PartitionKeys) ||
		loaded.PartitionKeys[0].Name != expected.PartitionKeys[0] ||
		!loaded.PartitionKeys[0].PartitionKey {
		t.Fatalf("unexpected partition keys: %#v", loaded.PartitionKeys)
	}
}

func TestGravitinoTableDetailReturnsSpecificComplexTypeError(t *testing.T) {
	manifest := loadGravitinoFixtureManifest(t)
	fixture := manifest.Cases["invalidType"]
	body, err := os.ReadFile(
		filepath.Join("..", "testdata", "gravitino", "hive-table", fixture.Response))
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mustWrite(t, w, string(body))
	}))
	defer srv.Close()
	provider := &GravitinoMetadataProvider{
		Client: NewGravitinoClient(GravitinoConfig{URI: srv.URL}), Metalake: "m1",
	}

	_, err = provider.LoadTable(context.Background(), "cat1", "db1", "events")
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataMapping {
		t.Fatalf("expected MAPPING, got %v", err)
	}
	if !strings.Contains(err.Error(), fixture.ErrorContains) ||
		!strings.Contains(err.Error(), `Gravitino table column 0 type has unsupported type "future_type"`) {
		t.Fatalf("specific parser error was hidden: %v", err)
	}
	if strings.Contains(err.Error(), "invalid Gravitino table detail response") ||
		strings.Contains(err.Error(), "must-not-appear") {
		t.Fatalf("error was generic or leaked the response: %v", err)
	}
}

func TestGravitinoColumnTypeNestingLimit(t *testing.T) {
	raw := json.RawMessage(`"integer"`)
	for index := 0; index < maxGravitinoTypeNesting+1; index++ {
		raw = json.RawMessage(fmt.Sprintf(
			`{"type":"list","containsNull":true,"elementType":%s}`, raw))
	}
	_, err := parseGravitinoColumnType(raw, "Gravitino column type")
	if err == nil || !strings.Contains(err.Error(), "exceeds maximum nesting depth 64") {
		t.Fatalf("expected nesting limit error, got %v", err)
	}
}

func TestGravitinoResponseSizeLimitIsMapping(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(bytes.Repeat([]byte{'x'}, maxResponseBodySize+1))
	}))
	defer srv.Close()
	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})

	_, err := client.ListCatalogs(context.Background(), "m1")
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataMapping ||
		!strings.Contains(err.Error(), "exceeds 10 MiB limit") {
		t.Fatalf("expected response limit MAPPING, got %v", err)
	}
}

func TestGravitinoOversizedHTTPErrorPreservesStatusClassification(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write(bytes.Repeat([]byte{'x'}, maxResponseBodySize+1))
	}))
	defer srv.Close()
	provider := &GravitinoMetadataProvider{
		Client: NewGravitinoClient(GravitinoConfig{URI: srv.URL}), Metalake: "m1",
	}

	_, err := provider.ListTables(context.Background(), "cat1", "db1")
	var metadataErr *MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != MetadataUnavailable ||
		strings.Contains(err.Error(), strings.Repeat("x", 32)) {
		t.Fatalf("expected safe HTTP 503 classification, got %v", err)
	}
}

func TestColumnTypeUnmarshalPlainString(t *testing.T) {
	var ct ColumnType
	if err := json.Unmarshal([]byte(`"varchar(255)"`), &ct); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if ct.String != "varchar(255)" {
		t.Errorf("String = %q, want %q", ct.String, "varchar(255)")
	}
}

func TestColumnTypeUnmarshalExternalObject(t *testing.T) {
	var ct ColumnType
	data := `{"type":"external","catalogString":"LowCardinality(Nullable(String))"}`
	if err := json.Unmarshal([]byte(data), &ct); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if ct.String != "LowCardinality(Nullable(String))" {
		t.Errorf("String = %q, want %q", ct.String, "LowCardinality(Nullable(String))")
	}
}

func TestColumnTypeMarshal(t *testing.T) {
	ct := ColumnType{String: "integer"}
	data, err := json.Marshal(ct)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if string(data) != `"integer"` {
		t.Errorf("marshaled = %s, want %q", string(data), `"integer"`)
	}
}

// --- truncate tests ---

func TestTruncateNoTruncation(t *testing.T) {
	s := "hello"
	if got := truncate(s, 10); got != "hello" {
		t.Errorf("truncate(%q, 10) = %q, want %q", s, got, "hello")
	}
}

func TestTruncateASCII(t *testing.T) {
	s := "hello world"
	if got := truncate(s, 5); got != "hello..." {
		t.Errorf("truncate(%q, 5) = %q, want %q", s, got, "hello...")
	}
}

func TestTruncateMultiByteUTF8(t *testing.T) {
	// Four three-byte UTF-8 characters total 12 bytes.
	s := "\u4f60\u597d\u4e16\u754c"
	got := truncate(s, 4) // 4 bytes falls in the middle of the 2nd character
	// Truncate to the end of the first character, at byte 3.
	if got != "\u4f60..." {
		t.Errorf("truncate(%q, 4) = %q, want %q", s, got, "\u4f60...")
	}
}

func TestTruncateExactBoundary(t *testing.T) {
	// Two three-byte characters total 6 bytes; n=3 is an exact boundary.
	s := "\u4f60\u597d"
	if got := truncate(s, 3); got != "\u4f60..." {
		t.Errorf("truncate(%q, 3) = %q, want %q", s, got, "\u4f60...")
	}
}

// --- FetchMetadata gap tests ---

func TestFetchMetadataListTablesError(t *testing.T) {
	// Verify that a failing ListTables call skips the schema but continues.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/metalakes/m1/catalogs/cat1/schemas":
			mustWrite(t, w, `{"code":0,"identifiers":[
				{"namespace":["m1","cat1"],"name":"db_good"},
				{"namespace":["m1","cat1"],"name":"db_broken"}
			]}`)
		case "/api/metalakes/m1/catalogs/cat1/schemas/db_good/tables":
			mustWrite(t, w, `{"code":0,"identifiers":[
				{"namespace":["m1","cat1","db_good"],"name":"t1"}
			]}`)
		case "/api/metalakes/m1/catalogs/cat1/schemas/db_broken/tables":
			http.Error(w, `{"code":1002,"message":"backend unreachable"}`, http.StatusInternalServerError)
		case "/api/metalakes/m1/catalogs/cat1/schemas/db_good/tables/t1":
			mustWrite(t, w, `{"code":0,"table":{"name":"t1","comment":"","columns":[{"name":"id","type":"integer","comment":""}]}}`)
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	dbs, err := client.FetchMetadata(context.Background(), "m1", "cat1")
	if err != nil {
		t.Fatalf("FetchMetadata: %v", err)
	}
	// db_broken should be skipped, only db_good should be present
	if len(dbs) != 1 {
		t.Fatalf("expected 1 schema (broken one skipped), got %d", len(dbs))
	}
	if dbs[0].Name != "db_good" {
		t.Errorf("schema = %q, want %q", dbs[0].Name, "db_good")
	}
}

func TestFetchMetadataContextCancel(t *testing.T) {
	// Verify that a cancelled context aborts mid-iteration.
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		switch r.URL.Path {
		case "/api/metalakes/m1/catalogs/cat1/schemas":
			mustWrite(t, w, `{"code":0,"identifiers":[
				{"namespace":["m1","cat1"],"name":"db1"},
				{"namespace":["m1","cat1"],"name":"db2"}
			]}`)
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	_, err := client.FetchMetadata(ctx, "m1", "cat1")
	if err == nil {
		t.Fatal("expected error for cancelled context, got nil")
	}
	// Should abort at the first ctx.Err() check, before making ListTables calls
	if calls > 1 {
		t.Errorf("expected at most 1 call (ListSchemas), got %d", calls)
	}
}

// --- parseTableDetail gap test ---

func TestParseTableDetailMissingName(t *testing.T) {
	// Verify that a response with code=0 but no table name produces an error.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mustWrite(t, w, `{"code":0,"table":{"name":"","comment":"","columns":[]}}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})
	_, err := client.LoadTable(context.Background(), "m1", "c1", "s1", "t1")
	if err == nil {
		t.Fatal("expected error for missing table name, got nil")
	}
}

// --- ColumnType gap test ---

func TestColumnTypeUnmarshalUnexpectedObject(t *testing.T) {
	// Verify that a JSON object without type=external produces an error.
	var ct ColumnType
	data := `{"type":"internal","catalogString":"varchar"}`
	err := json.Unmarshal([]byte(data), &ct)
	if err == nil {
		t.Fatal("expected error for unexpected type object, got nil")
	}
	t.Logf("correctly got error: %v", err)
}
