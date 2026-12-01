//go:build integration

package integration

// This suite validates Hive metadata through HiveServer2 and Gravitino.

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	uq "github.com/jiangxt2/unified-query/go/v2"
	"github.com/jiangxt2/unified-query/go/v2/hiveserver2metadata"
	"github.com/jiangxt2/unified-query/go/v2/internal/itversions"
	"github.com/jiangxt2/unified-query/go/v2/metadatafactory"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	hiveMetastoreDatabase = "metastore_db"
	hiveWriterUser        = "hive"
	hiveWriterPassword    = "hive-metastore-it"
	hiveRootPassword      = "hive-root-it"
)

func TestRealHiveServer2MetadataProviderAndGravitinoParity(t *testing.T) {
	versions, err := itversions.Load()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	resource, hive := startHive(ctx, t, versions)
	t.Cleanup(func() { resource.close(t, "hive") })

	provider, err := hiveserver2metadata.New(hiveServer2Config(resource), "hive_catalog")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = provider.Close() })
	catalogs, err := provider.ListCatalogs(ctx)
	if err != nil || len(catalogs) != 1 || catalogs[0].Provider != "hive" ||
		catalogs[0].Properties["engine"] != "hive" ||
		catalogs[0].Properties["database"] != "default" ||
		catalogs[0].Properties["metadataTransport"] != "hiveserver2" {
		t.Fatalf("unexpected HiveServer2 catalogs: %#v %v", catalogs, err)
	}
	properties, err := provider.GetCatalogProperties(ctx, "hive_catalog")
	if err != nil || properties["engine"] != "hive" || properties["database"] != "default" ||
		properties["metadataTransport"] != "hiveserver2" {
		t.Fatalf("unexpected HiveServer2 properties: %#v %v", properties, err)
	}
	schemas, err := provider.ListSchemas(ctx, "hive_catalog")
	if err != nil || !containsSchema(schemas, "uq_go_hive") {
		t.Fatalf("unexpected schemas: %#v %v", schemas, err)
	}
	tables, err := provider.ListTables(ctx, "hive_catalog", "uq_go_hive")
	if err != nil || !containsAllTables(tables,
		"items_2026", "itemsx2026", "external_items", "items_view", "comparison_items") {
		t.Fatalf("unexpected tables: %#v %v", tables, err)
	}
	table, err := provider.LoadTable(ctx, "hive_catalog", "uq_go_hive", "items_2026")
	if err != nil {
		t.Fatal(err)
	}
	expectedNames := []string{"id", "amount", "bare_decimal", "tags", "attributes", "payload",
		"nested_payload", "choice", "empty_comment", "region"}
	expectedTypes := []string{"INT", "DECIMAL(18,2)", "DECIMAL(10,0)", "array<string>", "map<string,int>",
		"struct<label:string,score:int>", "array<struct<name:string,metrics:map<string,int>>>",
		"uniontype<int,string>", "STRING", "STRING"}
	if table.Comment != "items table" || len(table.Columns) != len(expectedNames) ||
		len(table.PartitionKeys) != 0 || len(table.Partitions) != 0 {
		t.Fatalf("unexpected table: %#v", table)
	}
	for index, column := range table.Columns {
		if column.Name != expectedNames[index] || column.DataType != expectedTypes[index] ||
			column.OrdinalPosition != index+1 || column.DefaultValue != nil {
			t.Fatalf("unexpected column %d: %#v", index, column)
		}
	}
	if table.Columns[0].Comment != "identifier" || table.Columns[8].Comment != "" ||
		table.Columns[9].Comment != "partition region" {
		t.Fatalf("unexpected Hive column comments: %#v", table.Columns)
	}
	_, err = provider.ListPartitions(ctx, "hive_catalog", "uq_go_hive", "items_2026", 10)
	assertMetadataClass(t, err, uq.MetadataUnavailable)
	privileges, err := provider.ListDatabasePrivileges(ctx, "hive_catalog")
	if err != nil {
		t.Fatal(err)
	}
	for _, privilege := range privileges {
		if privilege.Name == "uq_go_hive" && (privilege.CanSelect != nil || privilege.CanInsert != nil ||
			privilege.CanUpdate != nil || privilege.CanDelete != nil || privilege.CanCreateTable != nil ||
			privilege.CanCreateDistributedTable != nil) {
			t.Fatalf("Hive database privilege unknowns were not preserved: %#v", privilege)
		}
	}
	_, err = provider.LoadTable(ctx, "hive_catalog", "uq_go_hive", "missing")
	assertMetadataClass(t, err, uq.MetadataNotFound)
	expired, expire := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer expire()
	_, err = provider.ListSchemas(expired, "hive_catalog")
	assertMetadataClass(t, err, uq.MetadataTimeout)
	if _, err := provider.ListSchemas(ctx, "hive_catalog"); err != nil {
		t.Fatalf("provider did not recover after canceled transport: %v", err)
	}

	assertHiveVersion(ctx, t, hive, versions)
	assertHiveGravitinoConsistency(ctx, t, provider, resource)
	assertHiveFactoryRouting(ctx, t, resource, hive)
}

func assertHiveFactoryRouting(
	ctx context.Context,
	t *testing.T,
	resource *databaseResource,
	hive testcontainers.Container,
) {
	t.Helper()
	directConfig := hiveServer2Config(resource)
	gravitinoConfig := func(username string, endpoint string) *uq.GravitinoMetadataConfig {
		return &uq.GravitinoMetadataConfig{
			Connection: uq.GravitinoConfig{
				URI: endpoint, HTTPTimeout: 3 * time.Second, Username: username,
			},
			Metalake: resource.gravitinoMetalake,
		}
	}

	withGravitino, err := metadatafactory.NewResolver(uq.MetadataResolverConfig{
		Mode: uq.GravitinoThenDirect, Direct: &directConfig,
		Gravitino: gravitinoConfig("admin", resource.gravitinoEndpoint),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = withGravitino.Close() })
	healthyCatalogs, err := withGravitino.ListCatalogs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if healthyCatalogs.Source != uq.MetadataSourceGravitino || healthyCatalogs.Fallback ||
		len(healthyCatalogs.Data) != 1 || healthyCatalogs.Data[0].Name != "hive_catalog" {
		t.Fatalf("unexpected healthy Hive Gravitino catalogs: %#v", healthyCatalogs)
	}
	healthy, err := withGravitino.ListSchemas(ctx, "hive_catalog")
	if err != nil {
		t.Fatal(err)
	}
	if healthy.Source != uq.MetadataSourceGravitino || healthy.Fallback || len(healthy.Data) == 0 {
		t.Fatalf("unexpected healthy Hive Gravitino result: %#v", healthy)
	}
	restricted, err := metadatafactory.NewResolver(uq.MetadataResolverConfig{
		Mode: uq.GravitinoThenDirect, Direct: &directConfig,
		Gravitino: gravitinoConfig("restricted", resource.gravitinoEndpoint),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = restricted.Close() })
	_, err = restricted.ListSchemas(ctx, "hive_catalog")
	assertMetadataClass(t, err, uq.MetadataPermission)

	authentication, err := metadatafactory.NewResolver(uq.MetadataResolverConfig{
		Mode: uq.GravitinoThenDirect, Direct: &directConfig,
		Gravitino: gravitinoConfig("", resource.gravitinoAuthEndpoint),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = authentication.Close() })
	_, err = authentication.ListSchemas(ctx, "hive_catalog")
	assertMetadataClass(t, err, uq.MetadataAuthentication)
	stopTimeout := 10 * time.Second
	if err := resource.gravitino.Stop(ctx, &stopTimeout); err != nil {
		t.Fatal(err)
	}
	fallbackCatalogs, err := withGravitino.ListCatalogs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if fallbackCatalogs.Source != uq.MetadataSourceJDBC || !fallbackCatalogs.Fallback ||
		len(fallbackCatalogs.Data) != 1 || fallbackCatalogs.Data[0].Name != "hive_catalog" {
		t.Fatalf("unexpected Hive catalog fallback: %#v", fallbackCatalogs)
	}
	fallback, err := withGravitino.LoadTable(ctx, "hive_catalog", "uq_go_hive", "comparison_items")
	if err != nil {
		t.Fatal(err)
	}
	if fallback.Source != uq.MetadataSourceJDBC || !fallback.Fallback || fallback.Data.Name != "comparison_items" {
		t.Fatalf("unexpected Hive fallback result: %#v", fallback)
	}

	directOnly, err := metadatafactory.NewResolver(uq.MetadataResolverConfig{
		Mode: uq.DirectOnly, Direct: &directConfig,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = directOnly.Close() })
	directCatalogs, err := directOnly.ListCatalogs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if directCatalogs.Source != uq.MetadataSourceJDBC || directCatalogs.Fallback ||
		len(directCatalogs.Data) != 1 || directCatalogs.Data[0].Name != "hive_catalog" {
		t.Fatalf("unexpected Hive direct-only catalogs: %#v", directCatalogs)
	}
	direct, err := directOnly.LoadTable(ctx, "hive_catalog", "uq_go_hive", "comparison_items")
	if err != nil {
		t.Fatal(err)
	}
	if direct.Source != uq.MetadataSourceJDBC || direct.Fallback || direct.Data.Name != "comparison_items" {
		t.Fatalf("unexpected Hive direct-only result: %#v", direct)
	}
	stopTimeout = 10 * time.Second
	if err := hive.Stop(ctx, &stopTimeout); err != nil {
		t.Fatal(err)
	}
	_, err = withGravitino.ListSchemas(ctx, "hive_catalog")
	if err == nil || !strings.Contains(err.Error(), "Gravitino metadata failed") ||
		!strings.Contains(err.Error(), "direct metadata failed") {
		t.Fatalf("double infrastructure failure lost either error context: %v", err)
	}
}

func assertHiveGravitinoConsistency(
	ctx context.Context,
	t *testing.T,
	direct *hiveserver2metadata.Provider,
	resource *databaseResource,
) {
	t.Helper()
	gravitino := &uq.GravitinoMetadataProvider{
		Client: uq.NewGravitinoClient(uq.GravitinoConfig{
			URI: resource.gravitinoEndpoint, HTTPTimeout: 3 * time.Second, Username: "admin",
		}),
		Metalake: resource.gravitinoMetalake,
	}
	directSchemas, err := direct.ListSchemas(ctx, "hive_catalog")
	if err != nil {
		t.Fatal(err)
	}
	gravitinoSchemas, err := gravitino.ListSchemas(ctx, resource.gravitinoCatalog)
	if err != nil {
		t.Fatal(err)
	}
	directSchemaNames := make(map[string]struct{}, len(directSchemas))
	for _, schema := range directSchemas {
		directSchemaNames[schema.Name] = struct{}{}
	}
	for _, schema := range gravitinoSchemas {
		if _, exists := directSchemaNames[schema.Name]; !exists {
			t.Fatalf("Gravitino schema %q is outside the same-identity direct set", schema.Name)
		}
	}

	directTables, err := direct.ListTables(ctx, "hive_catalog", "uq_go_hive")
	if err != nil {
		t.Fatal(err)
	}
	gravitinoTables, err := gravitino.ListTables(ctx, resource.gravitinoCatalog, "uq_go_hive")
	if err != nil {
		t.Fatal(err)
	}
	if !containsAllTables(gravitinoTables, "items_2026") {
		t.Fatalf("Gravitino ListTables omitted the complex Hive table: %#v", gravitinoTables)
	}
	directTableNames := make(map[string]struct{}, len(directTables))
	for _, table := range directTables {
		directTableNames[table.Name] = struct{}{}
	}
	for _, table := range gravitinoTables {
		if _, exists := directTableNames[table.Name]; !exists {
			t.Fatalf("Gravitino table %q is outside the same-identity direct set", table.Name)
		}
	}

	directTable, err := direct.LoadTable(ctx, "hive_catalog", "uq_go_hive", "comparison_items")
	if err != nil {
		t.Fatal(err)
	}
	gravitinoTable, err := gravitino.LoadTable(
		ctx, resource.gravitinoCatalog, "uq_go_hive", "comparison_items")
	if err != nil {
		t.Fatal(err)
	}
	if directTable.Name != gravitinoTable.Name ||
		(gravitinoTable.Comment != "" && directTable.Comment != gravitinoTable.Comment) {
		t.Fatalf("common Hive table fields differ: direct=%#v Gravitino=%#v", directTable, gravitinoTable)
	}
	directColumns := make(map[string]uq.ColumnMetadata, len(directTable.Columns))
	for _, column := range directTable.Columns {
		directColumns[column.Name] = column
	}
	for _, column := range gravitinoTable.Columns {
		directColumn, exists := directColumns[column.Name]
		if !exists || canonicalHiveType(directColumn.DataType) != canonicalHiveType(column.DataType) ||
			directColumn.Comment != column.Comment || directColumn.Nullable != column.Nullable {
			t.Fatalf("common Hive column differs: direct=%#v Gravitino=%#v", directColumn, column)
		}
	}

	gravitinoComplex, err := gravitino.LoadTable(
		ctx, resource.gravitinoCatalog, "uq_go_hive", "items_2026")
	if err != nil {
		t.Fatal(err)
	}
	gravitinoColumns, err := gravitino.ListColumns(
		ctx, resource.gravitinoCatalog, "uq_go_hive", "items_2026")
	if err != nil {
		t.Fatal(err)
	}
	expectedNames := []string{"id", "amount", "bare_decimal", "tags", "attributes", "payload",
		"nested_payload", "choice", "empty_comment", "region"}
	expectedTypes := []string{"integer", "decimal(18,2)", "decimal(10,0)", "list<string>",
		"map<string,integer>", "struct<label:string NULL,score:integer NULL>",
		"list<struct<name:string NULL,metrics:map<string,integer> NULL>>", "union<integer,string>",
		"string", "string"}
	if gravitinoComplex.Comment != "items table" || len(gravitinoComplex.Columns) != len(expectedNames) ||
		len(gravitinoColumns) != len(expectedNames) {
		t.Fatalf("unexpected Gravitino complex columns: table=%#v listed=%#v",
			gravitinoComplex.Columns, gravitinoColumns)
	}
	for index := range expectedNames {
		column := gravitinoComplex.Columns[index]
		listed := gravitinoColumns[index]
		if column.Name != expectedNames[index] || column.DataType != expectedTypes[index] ||
			!column.Nullable || column.OrdinalPosition != index+1 || listed.Name != column.Name ||
			listed.DataType != column.DataType || listed.Nullable != column.Nullable ||
			listed.PartitionKey != column.PartitionKey {
			t.Fatalf("unexpected Gravitino complex column %d: table=%#v listed=%#v",
				index, column, listed)
		}
	}
	if len(gravitinoComplex.PartitionKeys) != 1 || gravitinoComplex.PartitionKeys[0].Name != "region" ||
		!gravitinoComplex.PartitionKeys[0].PartitionKey {
		t.Fatalf("unexpected Gravitino complex partition keys: %#v", gravitinoComplex.PartitionKeys)
	}
}

func hiveServer2Config(resource *databaseResource) uq.DirectMetadataConfig {
	return uq.DirectMetadataConfig{
		Catalog: "hive_catalog", Engine: uq.EngineHive,
		Host: resource.host, Port: resource.port, Database: "default",
		Username: "admin", Password: "admin",
	}
}

func canonicalHiveType(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "integer":
		return "int"
	case "long":
		return "bigint"
	default:
		return strings.ToLower(strings.TrimSpace(value))
	}
}

func assertMetadataClass(t *testing.T, err error, expected uq.MetadataErrorClass) {
	t.Helper()
	var metadataErr *uq.MetadataError
	if !errors.As(err, &metadataErr) || metadataErr.Class != expected {
		t.Fatalf("expected metadata class %s, got %v", expected, err)
	}
}

func startHive(
	ctx context.Context,
	t *testing.T,
	versions *itversions.Manifest,
) (*databaseResource, testcontainers.Container) {
	t.Helper()
	networkName := fmt.Sprintf("uq-go-hive-%d", time.Now().UnixNano())
	network, err := testcontainers.GenericNetwork(ctx, testcontainers.GenericNetworkRequest{
		NetworkRequest: testcontainers.NetworkRequest{Name: networkName, CheckDuplicate: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	resource := &databaseResource{network: network}
	t.Cleanup(func() { resource.close(t, "hive") })
	mysqlImage, _ := versions.Image("mysql")
	hiveImage, _ := versions.Image("hive")
	mysqlContainer := startContainer(ctx, t, testcontainers.ContainerRequest{
		Image: mysqlImage, Networks: []string{networkName},
		NetworkAliases: map[string][]string{networkName: {"hive-mysql"}}, ExposedPorts: []string{"3306/tcp"},
		Env: map[string]string{
			"MYSQL_ROOT_PASSWORD": hiveRootPassword, "MYSQL_DATABASE": hiveMetastoreDatabase,
			"MYSQL_USER": hiveWriterUser, "MYSQL_PASSWORD": hiveWriterPassword,
		},
		WaitingFor: wait.ForListeningPort("3306/tcp").WithStartupTimeout(3 * time.Minute),
	})
	resource.containers = append(resource.containers, mysqlContainer)
	host, mysqlPort := endpoint(ctx, t, mysqlContainer, "3306/tcp")
	writer, err := sql.Open("mysql", fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?parseTime=true",
		hiveWriterUser, hiveWriterPassword, host, mysqlPort, hiveMetastoreDatabase))
	if err != nil {
		t.Fatal(err)
	}
	waitForDatabase(ctx, t, "Hive metastore MySQL", writer)
	assertDatabaseVersion(ctx, t, writer, versions, "mysql")
	_ = writer.Close()
	repository := filepath.Dir(versions.Path())
	metastoreContainer := startContainer(ctx, t, testcontainers.ContainerRequest{
		Image: hiveImage, Name: networkName + "-metastore", Networks: []string{networkName},
		NetworkAliases: map[string][]string{networkName: {"hive-metastore"}},
		ExposedPorts:   []string{"9083/tcp"},
		Env: map[string]string{
			"SERVICE_NAME":         "metastore",
			"DB_DRIVER":            "mysql",
			"HIVE_CUSTOM_CONF_DIR": "/tmp/uq-hive-conf",
			// HS2 polls the remote notification ID during startup. This IT does
			// not exercise notification APIs, so do not require Hadoop proxyuser
			// superuser configuration merely to initialize the shared service.
			"SERVICE_OPTS": "-Dhive.metastore.event.db.notification.api.auth=false",
		},
		Files: []testcontainers.ContainerFile{
			{
				HostFilePath:      filepath.Join(repository, "src/test/resources/hive-3.1.3/hive-site.xml"),
				ContainerFilePath: "/tmp/uq-hive-conf/hive-site.xml", FileMode: 0o644,
			},
			{
				HostFilePath:      mysqlConnectorJar(t, repository),
				ContainerFilePath: "/opt/hive/lib/mysql-connector-j.jar", FileMode: 0o644,
			},
		},
		WaitingFor: wait.ForListeningPort("9083/tcp").WithStartupTimeout(5 * time.Minute),
	})
	resource.containers = append(resource.containers, metastoreContainer)
	assertHiveVersion(ctx, t, metastoreContainer, versions)
	startGravitinoForHive(ctx, t, versions, resource, networkName)

	hiveContainer := startContainer(ctx, t, testcontainers.ContainerRequest{
		Image: hiveImage, Networks: []string{networkName},
		NetworkAliases: map[string][]string{networkName: {"hive-server"}}, ExposedPorts: []string{"10000/tcp"},
		Env: map[string]string{
			"SERVICE_NAME":         "hiveserver2",
			"DB_DRIVER":            "mysql",
			"HIVE_CUSTOM_CONF_DIR": "/tmp/uq-hive-conf",
			// The remote metastore has already initialized the shared schema.
			// The official entrypoint maps IS_RESUME to SKIP_SCHEMA_INIT.
			"IS_RESUME": "true",
		},
		Files: []testcontainers.ContainerFile{
			{
				HostFilePath:      filepath.Join(repository, "src/test/resources/hive-3.1.3/hive-site-remote.xml"),
				ContainerFilePath: "/tmp/uq-hive-conf/hive-site.xml", FileMode: 0o644,
			},
		},
		WaitingFor: wait.ForListeningPort("10000/tcp").WithStartupTimeout(5 * time.Minute),
	})
	resource.containers = append(resource.containers, hiveContainer)
	resource.host, resource.port = endpoint(ctx, t, hiveContainer, "10000/tcp")
	assertHiveVersion(ctx, t, hiveContainer, versions)
	createHiveFixture(ctx, t, hiveContainer)
	return resource, hiveContainer
}

func startGravitinoForHive(
	ctx context.Context,
	t *testing.T,
	versions *itversions.Manifest,
	resource *databaseResource,
	networkName string,
) {
	t.Helper()
	image, _ := versions.Image("gravitino")
	version, _ := versions.Version("gravitino")
	container := startContainer(ctx, t, testcontainers.ContainerRequest{
		Image: image, Networks: []string{networkName}, ExposedPorts: []string{"8090/tcp"},
		Env: map[string]string{
			// The official image rewrites these settings from its documented
			// environment variables immediately before server startup.
			"GRAVITINO_AUTHORIZATION_ENABLE":         "true",
			"GRAVITINO_AUTHORIZATION_SERVICE_ADMINS": "admin",
		},
		WaitingFor: wait.ForListeningPort("8090/tcp").WithStartupTimeout(2 * time.Minute),
	})
	resource.containers = append(resource.containers, container)
	exitCode, _, err := container.Exec(ctx, []string{
		"test", "-f", fmt.Sprintf("/opt/gravitino/libs/gravitino-server-%s.jar", version),
	})
	if err != nil || exitCode != 0 {
		t.Fatalf("Gravitino runtime distribution does not match %s: exit=%d error=%v", version, exitCode, err)
	}
	host, port := endpoint(ctx, t, container, "8090/tcp")
	baseURL := fmt.Sprintf("http://%s:%d", host, port)
	waitForGravitinoStatus(ctx, t, baseURL+"/api/metalakes", "admin", http.StatusOK)
	metalake := "go_hive_it_metalake"
	postJSONAs(ctx, t, baseURL+"/api/metalakes", fmt.Sprintf(
		`{"name":%q,"comment":"Go Hive metadata IT metalake"}`, metalake))
	catalog := "hive_catalog"
	postJSONAs(ctx, t, fmt.Sprintf("%s/api/metalakes/%s/catalogs", baseURL, metalake), fmt.Sprintf(`{
		"name":%q,
		"type":"RELATIONAL",
		"provider":"hive",
		"comment":"Go Hive IT catalog",
		"properties":{
			"metastore.uris":"thrift://hive-metastore:9083",
			"impersonation-enable":"true",
			"gravitino.bypass.hive.metastore.client.capability.check":"false"
		}
	}`, catalog))
	postJSONAs(ctx, t, fmt.Sprintf("%s/api/metalakes/%s/users", baseURL, metalake),
		`{"name":"restricted"}`)
	resource.gravitino = container
	resource.gravitinoEndpoint = baseURL
	resource.gravitinoMetalake = metalake
	resource.gravitinoCatalog = catalog
	resource.gravitinoAuthEndpoint = startGravitinoAuthenticationProbe(
		ctx, t, image, resource, networkName)
}

func startGravitinoAuthenticationProbe(
	ctx context.Context,
	t *testing.T,
	image string,
	resource *databaseResource,
	networkName string,
) string {
	t.Helper()
	container := startContainer(ctx, t, testcontainers.ContainerRequest{
		Image: image, Networks: []string{networkName}, ExposedPorts: []string{"8090/tcp"},
		Entrypoint: []string{"bash", "-lc"},
		Cmd: []string{
			"echo 'gravitino.authenticators = oauth' >> /opt/gravitino/conf/gravitino.conf; " +
				"echo 'gravitino.authenticator.oauth.defaultSignKey = MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=' >> " +
				"/opt/gravitino/conf/gravitino.conf; " +
				"echo 'gravitino.authenticator.oauth.signAlgorithmType = HS256' >> " +
				"/opt/gravitino/conf/gravitino.conf; " +
				"echo 'gravitino.authenticator.oauth.serverUri = http://127.0.0.1:1' >> " +
				"/opt/gravitino/conf/gravitino.conf; " +
				"echo 'gravitino.authenticator.oauth.tokenPath = /oauth/token' >> " +
				"/opt/gravitino/conf/gravitino.conf; " +
				"exec /bin/bash /opt/gravitino/docker/docker-entrypoint.sh",
		},
		WaitingFor: wait.ForListeningPort("8090/tcp").WithStartupTimeout(2 * time.Minute),
	})
	resource.containers = append(resource.containers, container)
	host, port := endpoint(ctx, t, container, "8090/tcp")
	baseURL := fmt.Sprintf("http://%s:%d", host, port)
	waitForGravitinoStatus(ctx, t, baseURL+"/api/metalakes", "", http.StatusUnauthorized)
	return baseURL
}

func waitForGravitinoStatus(
	ctx context.Context,
	t *testing.T,
	url string,
	username string,
	expected int,
) {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	var last error
	for time.Now().Before(deadline) {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			t.Fatal(err)
		}
		if username != "" {
			request.SetBasicAuth(username, "")
		}
		response, err := http.DefaultClient.Do(request)
		if err == nil {
			_ = response.Body.Close()
			if response.StatusCode == expected {
				return
			}
			last = fmt.Errorf("unexpected HTTP status %d", response.StatusCode)
		} else {
			last = err
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("Gravitino endpoint %s did not return %d: %v", url, expected, last)
}

func postJSONAs(ctx context.Context, t *testing.T, url, body string) {
	t.Helper()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewBufferString(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/vnd.gravitino.v1+json")
	request.SetBasicAuth("admin", "")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		detail, _ := io.ReadAll(response.Body)
		t.Fatalf("POST %s returned %d: %s", url, response.StatusCode, detail)
	}
}

func createHiveFixture(ctx context.Context, t *testing.T, container testcontainers.Container) {
	t.Helper()
	statement := "DROP DATABASE IF EXISTS uq_go_hive CASCADE; " +
		"CREATE DATABASE uq_go_hive; " +
		"CREATE TABLE uq_go_hive.items_2026 (id INT COMMENT 'identifier', amount DECIMAL(18,2), " +
		"bare_decimal DECIMAL, " +
		"tags ARRAY<STRING>, attributes MAP<STRING,INT>, payload STRUCT<label:STRING,score:INT>, " +
		"nested_payload ARRAY<STRUCT<name:STRING,metrics:MAP<STRING,INT>>>, " +
		"choice UNIONTYPE<INT,STRING>, " +
		"empty_comment STRING) COMMENT 'items table' " +
		"PARTITIONED BY (region STRING COMMENT 'partition region') STORED AS TEXTFILE; " +
		"ALTER TABLE uq_go_hive.items_2026 ADD PARTITION (region='cn'); " +
		"CREATE EXTERNAL TABLE uq_go_hive.external_items (id INT) COMMENT 'external table' " +
		"STORED AS TEXTFILE LOCATION 'file:///tmp/uq-go-hive-external'; " +
		"CREATE VIEW uq_go_hive.items_view COMMENT 'items view' AS " +
		"SELECT id, region FROM uq_go_hive.items_2026; " +
		"CREATE TABLE uq_go_hive.itemsx2026 (id INT) STORED AS TEXTFILE; " +
		"CREATE TABLE uq_go_hive.comparison_items " +
		"(id BIGINT COMMENT 'identifier', name STRING COMMENT 'display name') " +
		"COMMENT 'comparison table' STORED AS TEXTFILE"
	exitCode, output, err := container.Exec(ctx, []string{
		"/opt/hive/bin/beeline", "-u", "jdbc:hive2://localhost:10000/default", "-n", "admin", "-p", "admin", "-e", statement,
	}, tcexec.ProcessOptionFunc(func(options *tcexec.ProcessOptions) {
		options.ExecConfig.Tty = true
	}))
	content, _ := io.ReadAll(output)
	if err != nil || exitCode != 0 {
		t.Fatalf("create Hive metadata fixture: exit=%d error=%v output=%s", exitCode, err, content)
	}
}

func assertHiveVersion(
	ctx context.Context,
	t *testing.T,
	container testcontainers.Container,
	versions *itversions.Manifest,
) {
	t.Helper()
	exitCode, output, err := container.Exec(ctx, []string{"/opt/hive/bin/hive", "--version"})
	content, _ := io.ReadAll(output)
	expected, _ := versions.Version("hive")
	if err != nil || exitCode != 0 || !strings.Contains(string(content), expected) {
		t.Fatalf("unexpected Hive runtime version: exit=%d error=%v output=%s", exitCode, err, content)
	}
}

func assertDatabaseVersion(
	ctx context.Context,
	t *testing.T,
	db *sql.DB,
	versions *itversions.Manifest,
	component string,
) {
	t.Helper()
	var actual string
	if err := db.QueryRowContext(ctx, "SELECT VERSION()").Scan(&actual); err != nil {
		t.Fatal(err)
	}
	expected, _ := versions.Version(component)
	if !strings.Contains(actual, expected) {
		t.Fatalf("runtime version %q does not contain exact manifest version %q", actual, expected)
	}
}

func mysqlConnectorJar(t *testing.T, repository string) string {
	t.Helper()
	pom, err := os.ReadFile(filepath.Join(repository, "pom.xml"))
	if err != nil {
		t.Fatal(err)
	}
	match := regexp.MustCompile(`<mysql\.version>([^<]+)</mysql\.version>`).FindSubmatch(pom)
	if len(match) != 2 {
		t.Fatal("pom.xml does not define mysql.version")
	}
	userHome, err := os.UserHomeDir()
	if err != nil {
		t.Fatal(err)
	}
	version := string(match[1])
	path := filepath.Join(userHome, ".m2", "repository", "com", "mysql", "mysql-connector-j", version,
		fmt.Sprintf("mysql-connector-j-%s.jar", version))
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("MySQL Connector/J is required for Hive IT at %s: %v", path, err)
	}
	return path
}

func containsSchema(values []uq.SchemaMetadata, name string) bool {
	for _, value := range values {
		if value.Name == name {
			return true
		}
	}
	return false
}

func containsAllTables(values []uq.TableMetadata, names ...string) bool {
	actual := make(map[string]struct{}, len(values))
	for _, value := range values {
		actual[value.Name] = struct{}{}
	}
	for _, name := range names {
		if _, exists := actual[name]; !exists {
			return false
		}
	}
	return true
}
