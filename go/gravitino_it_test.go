//go:build integration

package unifiedquery

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jiangxt2/unified-query/go/v2/internal/itversions"
)

// ── Container management ──

const (
	gravitinoPort = 8090
	metalake      = "it_test_metalake"
	catalogName   = "mysql"
)

var containerName = fmt.Sprintf("uq-go-gravitino-it-%d", os.Getpid())
var mysqlContainerName = fmt.Sprintf("uq-go-mysql-it-%d", os.Getpid())

// parseDockerPort extracts the host port from `docker port` output.
// Output may contain multiple lines (IPv4 + IPv6); we take the first one.
func parseDockerPort(output string) (int, error) {
	firstLine := strings.Split(strings.TrimSpace(string(output)), "\n")[0]
	// Format: "0.0.0.0:55484" or "[::]:55484"
	idx := strings.LastIndex(firstLine, ":")
	if idx < 0 {
		return 0, fmt.Errorf("unexpected port format: %s", firstLine)
	}
	var port int
	if _, err := fmt.Sscanf(firstLine[idx+1:], "%d", &port); err != nil {
		return 0, fmt.Errorf("parse port from %q: %w", firstLine, err)
	}
	return port, nil
}

// startGravitinoContainer starts an exact-version, process-owned Gravitino container.
func startGravitinoContainer(image string) (int, error) {
	cmd := exec.Command("docker", "run", "-d",
		"--name", containerName,
		"-p", fmt.Sprintf("0:%d", gravitinoPort),
		"--add-host", "host.docker.internal:host-gateway",
		image,
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		return 0, fmt.Errorf("docker run: %s: %w", string(out), err)
	}

	// Get mapped port
	portOut, err := exec.Command("docker", "port", containerName, fmt.Sprintf("%d/tcp", gravitinoPort)).Output()
	if err != nil {
		return 0, fmt.Errorf("get container port: %w", err)
	}
	return parseDockerPort(string(portOut))
}

func startMySQLContainer(image string) (int, error) {
	cmd := exec.Command("docker", "run", "-d",
		"--name", mysqlContainerName,
		"-p", "0:3306",
		"-e", "MYSQL_ROOT_PASSWORD=unified-query-root-it",
		"-e", "MYSQL_DATABASE=unified_query_test",
		"-e", "MYSQL_USER=unified_query",
		"-e", "MYSQL_PASSWORD=unified-query-mysql-it",
		image,
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		return 0, fmt.Errorf("docker run MySQL: %s: %w", string(out), err)
	}
	portOut, err := exec.Command("docker", "port", mysqlContainerName, "3306/tcp").Output()
	if err != nil {
		return 0, fmt.Errorf("get MySQL container port: %w", err)
	}
	return parseDockerPort(string(portOut))
}

// stopGravitinoContainer stops and removes the container.
func stopGravitinoContainer() {
	directory := strings.TrimSpace(os.Getenv("UQ_IT_LOG_DIR"))
	if directory == "" {
		directory = "/tmp/unified-query-it-logs"
	}
	if output, err := exec.Command("docker", "logs", containerName).CombinedOutput(); err == nil {
		_ = os.MkdirAll(directory, 0o755)
		_ = os.WriteFile(filepath.Join(directory, "go-gravitino.log"), output, 0o600)
	}
	_ = exec.Command("docker", "rm", "-f", containerName).Run()
}

func stopMySQLContainer() {
	directory := strings.TrimSpace(os.Getenv("UQ_IT_LOG_DIR"))
	if directory == "" {
		directory = "/tmp/unified-query-it-logs"
	}
	if output, err := exec.Command("docker", "logs", mysqlContainerName).CombinedOutput(); err == nil {
		_ = os.MkdirAll(directory, 0o755)
		_ = os.WriteFile(filepath.Join(directory, "go-mysql.log"), output, 0o600)
	}
	_ = exec.Command("docker", "rm", "-f", mysqlContainerName).Run()
}

func assertGravitinoDistribution(version string) error {
	path := fmt.Sprintf("/root/gravitino/libs/gravitino-server-%s.jar", version)
	if output, err := exec.Command("docker", "exec", containerName, "test", "-f", path).CombinedOutput(); err != nil {
		return fmt.Errorf("Gravitino runtime distribution lacks %s: %s: %w", path, output, err)
	}
	return nil
}

// waitForGravitinoReady polls the Gravitino API until it responds 200.
func waitForGravitinoReady(baseURL string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := http.Get(baseURL + "/api/metalakes")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		time.Sleep(2 * time.Second)
	}
	return fmt.Errorf("gravitino not ready after %s", timeout)
}

func prepareMySQL(version string) error {
	deadline := time.Now().Add(60 * time.Second)
	var last error
	for time.Now().Before(deadline) {
		command := exec.Command("docker", "exec", "-e", "MYSQL_PWD=unified-query-mysql-it", mysqlContainerName,
			"mysql", "-uunified_query", "unified_query_test", "-N", "-e",
			"SELECT VERSION(); CREATE TABLE IF NOT EXISTS uq_go_gravitino_it "+
				"(id BIGINT PRIMARY KEY, name VARCHAR(64));")
		output, err := command.CombinedOutput()
		if err == nil {
			actual := strings.Split(strings.TrimSpace(string(output)), "\n")[0]
			if !strings.Contains(actual, version) {
				return fmt.Errorf("MySQL runtime version %q does not contain %q", actual, version)
			}
			return nil
		}
		last = err
		time.Sleep(time.Second)
	}
	return fmt.Errorf("MySQL not ready: %w", last)
}

// createMetalake creates a metalake via the REST API.
func createMetalake(baseURL, name string) error {
	body := fmt.Sprintf(`{"name":"%s","comment":"Go IT test metalake"}`, name)
	req, err := http.NewRequest(http.MethodPost, baseURL+"/api/metalakes", bytes.NewBufferString(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/vnd.gravitino.v1+json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("create metalake %s: HTTP %d: %s", name, resp.StatusCode, string(data))
	}
	return nil
}

// registerMySQLCatalog registers a MySQL catalog in the given metalake.
func registerMySQLCatalog(baseURL, metalake, catalog string, mysqlPort int) error {
	body := fmt.Sprintf(`{
		"name": "%s",
		"type": "RELATIONAL",
		"provider": "jdbc-mysql",
		"comment": "Go IT test MySQL catalog",
		"properties": {
			"jdbc-url": "jdbc:mysql://host.docker.internal:%d/unified_query_test?allowPublicKeyRetrieval=true&useSSL=false",
			"jdbc-driver": "com.mysql.cj.jdbc.Driver",
			"jdbc-user": "unified_query",
			"jdbc-password": "unified-query-mysql-it"
		}
	}`, catalog, mysqlPort)

	url := fmt.Sprintf("%s/api/metalakes/%s/catalogs", baseURL, metalake)
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewBufferString(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/vnd.gravitino.v1+json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("register catalog %s: HTTP %d: %s", catalog, resp.StatusCode, string(data))
	}
	return nil
}

// ── TestMain: container lifecycle ──

var (
	itURI      string
	itClient   *GravitinoClient
	itMetalake string
	itCatalog  string
)

func TestMain(m *testing.M) {
	code := runTests(m)
	os.Exit(code)
}

func runTests(m *testing.M) int {
	versions, err := itversions.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Load IT version manifest: %v\n", err)
		return 1
	}
	// If GRAVITINO_URI is set, connect to existing instance (e.g. managed by Java UQContainers)
	itURI = os.Getenv("GRAVITINO_URI")
	ml := os.Getenv("GRAVITINO_METALAKE")
	if itURI == "" {
		image, _ := versions.Image("gravitino")
		version, _ := versions.Version("gravitino")
		port, err := startGravitinoContainer(image)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Failed to start Gravitino container: %v\n", err)
			return 1
		}
		itURI = fmt.Sprintf("http://localhost:%d", port)
		defer stopGravitinoContainer()

		if err := waitForGravitinoReady(itURI, 60*time.Second); err != nil {
			fmt.Fprintf(os.Stderr, "Gravitino not ready: %v\n", err)
			return 1
		}
		if err := assertGravitinoDistribution(version); err != nil {
			fmt.Fprintf(os.Stderr, "Gravitino version assertion: %v\n", err)
			return 1
		}

		ml = metalake
		if err := createMetalake(itURI, ml); err != nil {
			fmt.Fprintf(os.Stderr, "Create metalake: %v\n", err)
			return 1
		}
		// Use an explicitly provided MySQL or start the exact manifest version.
		mysqlPortEnv := os.Getenv("MYSQL_PORT")
		var mysqlPort int
		if mysqlPortEnv == "" {
			mysqlImage, _ := versions.Image("mysql")
			mysqlVersion, _ := versions.Version("mysql")
			mysqlPort, err = startMySQLContainer(mysqlImage)
			if err != nil {
				fmt.Fprintf(os.Stderr, "Start MySQL container: %v\n", err)
				return 1
			}
			defer stopMySQLContainer()
			if err := prepareMySQL(mysqlVersion); err != nil {
				fmt.Fprintf(os.Stderr, "Prepare MySQL: %v\n", err)
				return 1
			}
		} else if _, err := fmt.Sscanf(mysqlPortEnv, "%d", &mysqlPort); err != nil {
			fmt.Fprintf(os.Stderr, "Invalid MYSQL_PORT=%q: %v\n", mysqlPortEnv, err)
			return 1
		}
		cat := os.Getenv("GRAVITINO_CATALOG")
		if cat == "" {
			cat = catalogName
		}
		if err := registerMySQLCatalog(itURI, ml, cat, mysqlPort); err != nil {
			fmt.Fprintf(os.Stderr, "Register catalog: %v\n", err)
			return 1
		}
	} else {
		// Use provided metalake name, or fall back to default
		if ml == "" {
			ml = metalake
		}
	}

	itMetalake = ml
	itCatalog = os.Getenv("GRAVITINO_CATALOG")
	if itCatalog == "" {
		itCatalog = catalogName
	}
	itClient = NewGravitinoClient(GravitinoConfig{
		URI:         itURI,
		HTTPTimeout: 30 * time.Second,
		Username:    os.Getenv("GRAVITINO_USERNAME"),
		Password:    os.Getenv("GRAVITINO_PASSWORD"),
	})

	code := m.Run()
	// Container cleanup is handled by defer above
	return code
}

// ── Helpers ──

// hasCatalog checks if a catalog exists in the metalake.
func hasCatalog(t *testing.T, name string) bool {
	t.Helper()
	ctx := context.Background()
	catalogs, err := itClient.ListCatalogs(ctx, itMetalake)
	if err != nil {
		t.Logf("ListCatalogs: %v", err)
		return false
	}
	for _, c := range catalogs {
		if c.Name == name {
			return true
		}
	}
	return false
}

// ── Integration tests ──

// TestIT_ListCatalogs verifies that the ListCatalogs API works.
func TestIT_ListCatalogs(t *testing.T) {
	ctx := context.Background()
	catalogs, err := itClient.ListCatalogs(ctx, itMetalake)
	if err != nil {
		t.Fatalf("ListCatalogs: %v", err)
	}
	t.Logf("found %d catalogs", len(catalogs))
	for _, c := range catalogs {
		t.Logf("catalog: %s (type=%s, provider=%s)", c.Name, c.CatalogType, c.Provider)
	}
}

// TestIT_ListSchemas verifies that schemas are listed under the catalog.
func TestIT_ListSchemas(t *testing.T) {
	if !hasCatalog(t, itCatalog) {
		t.Skipf("catalog %q not available, skipping", itCatalog)
	}
	ctx := context.Background()
	schemas, err := itClient.ListSchemas(ctx, itMetalake, itCatalog)
	if err != nil {
		t.Fatalf("ListSchemas: %v", err)
	}
	if len(schemas) == 0 {
		t.Fatal("expected at least 1 schema, got 0")
	}
	for _, s := range schemas {
		t.Logf("schema: %s (catalog=%s)", s.Name, s.Catalog)
		if s.Catalog != itCatalog {
			t.Errorf("schema.Catalog = %q, want %q", s.Catalog, itCatalog)
		}
	}
	// "system" should be filtered out by parseSchemas
	for _, s := range schemas {
		if s.Name == "system" {
			t.Error("schema 'system' should have been filtered out")
		}
	}
}

// TestIT_ListTables verifies that tables are listed under a registered schema.
func TestIT_ListTables(t *testing.T) {
	if !hasCatalog(t, itCatalog) {
		t.Skipf("catalog %q not available, skipping", itCatalog)
	}

	ctx := context.Background()

	// First get available schemas
	schemas, err := itClient.ListSchemas(ctx, itMetalake, itCatalog)
	if err != nil {
		t.Fatalf("ListSchemas: %v", err)
	}
	if len(schemas) == 0 {
		t.Skip("no schemas available, skipping table listing")
	}

	schema := schemas[0].Name
	tables, err := itClient.ListTables(ctx, itMetalake, itCatalog, schema)
	if err != nil {
		t.Fatalf("ListTables(%s.%s): %v", itCatalog, schema, err)
	}
	for _, tb := range tables {
		t.Logf("table: %s (schema=%s, catalog=%s)", tb.Name, tb.Schema, tb.Catalog)
		if tb.Schema != schema {
			t.Errorf("table.Schema = %q, want %q", tb.Schema, schema)
		}
		if tb.Catalog != itCatalog {
			t.Errorf("table.Catalog = %q, want %q", tb.Catalog, itCatalog)
		}
	}
}

// TestIT_FetchAllMetadata verifies recursive metadata fetching (strict mode).
func TestIT_FetchAllMetadata(t *testing.T) {
	if !hasCatalog(t, itCatalog) {
		t.Skipf("catalog %q not available, skipping", itCatalog)
	}
	ctx := context.Background()
	meta, err := itClient.FetchAllMetadata(ctx, itMetalake)
	if err != nil {
		t.Fatalf("FetchAllMetadata: %v", err)
	}
	if len(meta) == 0 {
		t.Fatal("expected at least 1 catalog in metadata")
	}

	for catName, schemas := range meta {
		t.Logf("catalog: %s (%d schemas)", catName, len(schemas))
		for schName, tables := range schemas {
			t.Logf("  schema: %s (%d tables)", schName, len(tables))
			for _, tbName := range tables {
				t.Logf("    - %s", tbName)
			}
		}
	}

	chSchemas, ok := meta[itCatalog]
	if !ok {
		t.Fatalf("catalog %q not found in metadata", itCatalog)
	}
	if len(chSchemas) == 0 {
		t.Errorf("expected at least 1 schema under %s", itCatalog)
	}
}

// TestIT_FetchAllMetadataLenient verifies lenient mode skips broken catalogs.
func TestIT_FetchAllMetadataLenient(t *testing.T) {
	if !hasCatalog(t, itCatalog) {
		t.Skipf("catalog %q not available, skipping", itCatalog)
	}
	ctx := context.Background()
	meta, skipped, err := itClient.FetchAllMetadataLenient(ctx, itMetalake)
	if err != nil {
		t.Fatalf("FetchAllMetadataLenient: %v", err)
	}
	if len(meta) == 0 {
		t.Fatal("expected at least 1 catalog in metadata")
	}
	if len(skipped) > 0 {
		for _, e := range skipped {
			t.Logf("skipped: %v", e)
		}
	}

	for catName, schemas := range meta {
		t.Logf("catalog: %s (%d schemas)", catName, len(schemas))
		for schName, tables := range schemas {
			t.Logf("  schema: %s (%d tables)", schName, len(tables))
		}
	}
}

// TestIT_GetCatalogProperties verifies that Gravitino 1.2 credentials are filtered client-side.
func TestIT_GetCatalogProperties(t *testing.T) {
	if !hasCatalog(t, itCatalog) {
		t.Skipf("catalog %q not available, skipping", itCatalog)
	}
	ctx := context.Background()
	props, err := itClient.GetCatalogProperties(ctx, itMetalake, itCatalog)
	if err != nil {
		t.Fatalf("GetCatalogProperties: %v", err)
	}
	if len(props) == 0 {
		t.Fatal("expected non-empty properties")
	}
	for _, key := range []string{"jdbc-user", "jdbc-password"} {
		if _, ok := props[key]; ok {
			t.Errorf("sensitive catalog property %q was returned", key)
		}
	}
	for key := range props {
		t.Logf("  property: %s", key)
	}
	jdbcURL, ok := props["jdbc-url"]
	if !ok {
		t.Error("jdbc-url not found in properties")
	}
	if jdbcURL == "" {
		t.Error("jdbc-url is empty")
	}
}

func TestIT_MetadataResolverRealNotFoundFailsClosed(t *testing.T) {
	direct := &fakeMetadataProvider{source: MetadataSourceJDBC, engine: "mysql"}
	config := MetadataResolverConfig{
		Mode: GravitinoThenDirect,
		Direct: &DirectMetadataConfig{
			Engine: "mysql", Host: "unused", Catalog: itCatalog,
		},
		Gravitino: &GravitinoMetadataConfig{
			Connection: GravitinoConfig{URI: itURI, HTTPTimeout: 30 * time.Second},
			Metalake:   itMetalake,
		},
	}
	resolver, err := NewMetadataResolver(config, &GravitinoMetadataProvider{
		Client: itClient, Metalake: itMetalake,
	}, direct)
	if err != nil {
		t.Fatal(err)
	}
	_, err = resolver.LoadTable(
		context.Background(), itCatalog, "unified_query_test", "missing_table")
	if err == nil {
		t.Fatal("expected real Gravitino missing-table error")
	}
	if direct.callCount() != 0 {
		t.Fatal("real Gravitino fail-closed error called the direct provider")
	}
}

// TestIT_NonexistentMetalake verifies error handling for missing metalake.
func TestIT_NonexistentMetalake(t *testing.T) {
	ctx := context.Background()
	_, err := itClient.ListCatalogs(ctx, "nonexistent_metalake_xyz")
	if err == nil {
		t.Fatal("expected error for nonexistent metalake, got nil")
	}
	t.Logf("correctly got error: %v", err)
}

// TestIT_NonexistentCatalog verifies error handling for missing catalog.
func TestIT_NonexistentCatalog(t *testing.T) {
	ctx := context.Background()
	_, err := itClient.ListSchemas(ctx, itMetalake, "nonexistent_catalog_xyz")
	if err == nil {
		t.Fatal("expected error for nonexistent catalog, got nil")
	}
	t.Logf("correctly got error: %v", err)
}

// TestIT_NonexistentSchema verifies error handling for missing schema.
func TestIT_NonexistentSchema(t *testing.T) {
	if !hasCatalog(t, itCatalog) {
		t.Skipf("catalog %q not available, skipping", itCatalog)
	}
	ctx := context.Background()
	_, err := itClient.ListTables(ctx, itMetalake, itCatalog, "nonexistent_schema_xyz")
	if err == nil {
		t.Fatal("expected error for nonexistent schema, got nil")
	}
	t.Logf("correctly got error: %v", err)
}

// ── Auth integration tests ──

// TestIT_ListTablesWithAuth verifies that ListTables works when credentials are provided.
// On Gravitino instances without auth enabled, the credentials are simply ignored
// and the test verifies no regression. On auth-enabled instances, this test
// validates that Basic Auth is correctly set.
func TestIT_ListTablesWithAuth(t *testing.T) {
	if !hasCatalog(t, itCatalog) {
		t.Skipf("catalog %q not available, skipping", itCatalog)
	}

	ctx := context.Background()

	// Build a client with explicit auth credentials.
	// If GRAVITINO_USERNAME is not set, use a dummy credential —
	// this still validates the auth header path without breaking.
	username := os.Getenv("GRAVITINO_USERNAME")
	password := os.Getenv("GRAVITINO_PASSWORD")
	if username == "" {
		username = "it_test_user"
		password = "it_test_pass"
	}

	authClient := NewGravitinoClient(GravitinoConfig{
		URI:         itURI,
		HTTPTimeout: 30 * time.Second,
		Username:    username,
		Password:    password,
	})

	schemas, err := authClient.ListSchemas(ctx, itMetalake, itCatalog)
	if err != nil {
		t.Fatalf("ListSchemas with auth: %v", err)
	}
	if len(schemas) == 0 {
		t.Skip("no schemas available, skipping")
	}

	tables, err := authClient.ListTables(ctx, itMetalake, itCatalog, schemas[0].Name)
	if err != nil {
		t.Fatalf("ListTables with auth (%s.%s): %v", itCatalog, schemas[0].Name, err)
	}
	t.Logf("auth client listed %d tables in schema %s", len(tables), schemas[0].Name)
	for _, tb := range tables {
		if tb.Schema != schemas[0].Name {
			t.Errorf("table.Schema = %q, want %q", tb.Schema, schemas[0].Name)
		}
	}
}

// ── LoadTable integration tests ──

// findFirstTable finds the first table in the first non-system schema of a catalog.
// Returns (schemaName, tableName, true) if found, or ("", "", false) otherwise.
func findFirstTable(t *testing.T) (schemaName, tableName string, ok bool) {
	t.Helper()
	ctx := context.Background()
	schemas, err := itClient.ListSchemas(ctx, itMetalake, itCatalog)
	if err != nil {
		t.Logf("ListSchemas: %v", err)
		return "", "", false
	}
	for _, sch := range schemas {
		tables, err := itClient.ListTables(ctx, itMetalake, itCatalog, sch.Name)
		if err != nil {
			t.Logf("ListTables(%s): %v", sch.Name, err)
			continue
		}
		if len(tables) > 0 {
			return sch.Name, tables[0].Name, true
		}
	}
	return "", "", false
}

// TestIT_LoadTable verifies that LoadTable returns column-level metadata.
func TestIT_LoadTable(t *testing.T) {
	if !hasCatalog(t, itCatalog) {
		t.Skipf("catalog %q not available, skipping", itCatalog)
	}
	schema, table, ok := findFirstTable(t)
	if !ok {
		t.Skip("no tables available, skipping")
	}

	ctx := context.Background()
	detail, err := itClient.LoadTable(ctx, itMetalake, itCatalog, schema, table)
	if err != nil {
		t.Fatalf("LoadTable(%s.%s): %v", schema, table, err)
	}
	if detail.Name != table {
		t.Errorf("Name = %q, want %q", detail.Name, table)
	}
	t.Logf("Table: %s.%s.%s (comment=%q, %d columns)", itCatalog, schema, detail.Name, detail.Comment, len(detail.Columns))
	for _, col := range detail.Columns {
		t.Logf("  column: %-30s %-20s %q", col.Name, col.Type.String, col.Comment)
	}

	// Basic validation
	if len(detail.Columns) == 0 {
		t.Error("expected at least 1 column, got 0")
	}
	for _, col := range detail.Columns {
		if col.Name == "" {
			t.Error("column name should not be empty")
		}
		if col.Type.String == "" {
			t.Errorf("column %s: type should not be empty", col.Name)
		}
	}
}

// TestIT_LoadTableNotFound verifies error handling for a nonexistent table.
func TestIT_LoadTableNotFound(t *testing.T) {
	if !hasCatalog(t, itCatalog) {
		t.Skipf("catalog %q not available, skipping", itCatalog)
	}
	ctx := context.Background()
	_, err := itClient.LoadTable(ctx, itMetalake, itCatalog, "default", "__nonexistent_table_xyz__")
	if err == nil {
		t.Fatal("expected error for nonexistent table, got nil")
	}
	t.Logf("correctly got error: %v", err)
}

// TestIT_LoadTableNonexistentSchema verifies error handling for a nonexistent schema.
func TestIT_LoadTableNonexistentSchema(t *testing.T) {
	if !hasCatalog(t, itCatalog) {
		t.Skipf("catalog %q not available, skipping", itCatalog)
	}
	ctx := context.Background()
	_, err := itClient.LoadTable(ctx, itMetalake, itCatalog, "__nonexistent_schema__", "any_table")
	if err == nil {
		t.Fatal("expected error for nonexistent schema, got nil")
	}
	t.Logf("correctly got error: %v", err)
}

// ── FetchMetadata integration tests ──

// TestIT_FetchMetadata verifies full recursive metadata (schema → tables → columns).
func TestIT_FetchMetadata(t *testing.T) {
	if !hasCatalog(t, itCatalog) {
		t.Skipf("catalog %q not available, skipping", itCatalog)
	}

	ctx := context.Background()
	dbs, err := itClient.FetchMetadata(ctx, itMetalake, itCatalog)
	if err != nil {
		t.Fatalf("FetchMetadata: %v", err)
	}
	if len(dbs) == 0 {
		t.Fatal("expected at least 1 schema, got 0")
	}

	totalTables := 0
	totalColumns := 0
	for _, db := range dbs {
		t.Logf("schema: %s (%d tables)", db.Name, len(db.Tables))
		totalTables += len(db.Tables)
		for _, tb := range db.Tables {
			totalColumns += len(tb.Columns)
			t.Logf("  table: %s.%s (comment=%q, %d columns)", db.Name, tb.Name, tb.Comment, len(tb.Columns))
			if tb.Name == "" {
				t.Error("table name should not be empty")
			}
			if len(tb.Columns) == 0 {
				t.Errorf("table %s.%s: expected at least 1 column", db.Name, tb.Name)
			}
		}
	}
	t.Logf("total: %d schemas, %d tables, %d columns", len(dbs), totalTables, totalColumns)
}
