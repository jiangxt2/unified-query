// Package metadatafactory creates unified metadata resolvers from structured configuration.
package metadatafactory

import (
	"database/sql"
	"database/sql/driver"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	_ "github.com/ClickHouse/clickhouse-go/v2"
	mysql "github.com/go-sql-driver/mysql"
	_ "github.com/lib/pq"

	uq "github.com/jiangxt2/unified-query/go/v2"
	"github.com/jiangxt2/unified-query/go/v2/hiveserver2metadata"
	"github.com/jiangxt2/unified-query/go/v2/internal/dorisendpoints"
	"github.com/jiangxt2/unified-query/go/v2/sqlmetadata"
)

// NewResolver validates the complete mode configuration before creating any
// client or database resource. The returned resolver owns all resources it opens.
func NewResolver(config uq.MetadataResolverConfig) (*uq.MetadataResolver, error) {
	config.Mode = uq.FallbackStrategy(strings.ToUpper(strings.TrimSpace(string(config.Mode))))
	if err := uq.ValidateMetadataResolverConfig(config); err != nil {
		return nil, err
	}

	var gravitino uq.MetadataProvider
	if config.Mode != uq.DirectOnly {
		gravitino = &uq.GravitinoMetadataProvider{
			Client:   uq.NewGravitinoClient(config.Gravitino.Connection),
			Metalake: strings.TrimSpace(config.Gravitino.Metalake),
		}
	}

	var direct uq.MetadataProvider
	if config.Mode != uq.GravitinoOnly {
		provider, err := newDirectProvider(*config.Direct)
		if err != nil {
			return nil, err
		}
		direct = provider
	}

	resolver, err := uq.NewMetadataResolver(config, gravitino, direct)
	if err != nil {
		if direct != nil {
			_ = direct.Close()
		}
		return nil, err
	}
	return resolver, nil
}

func newDirectProvider(config uq.DirectMetadataConfig) (uq.MetadataProvider, error) {
	normalized := normalizeDirectConfig(config)
	if normalized.Engine == uq.EngineHive {
		return hiveserver2metadata.New(normalized, normalized.Catalog)
	}

	db, err := openDatabase(normalized)
	if err != nil {
		return nil, err
	}
	defaultSchema := normalized.Database
	if normalized.Engine == uq.EngineClickHouse {
		// The configured database selects the initial connection database only;
		// metadata discovery still enumerates every database visible to the user.
		defaultSchema = ""
	}
	provider, err := sqlmetadata.New(db, sqlmetadata.Config{
		Engine: string(normalized.Engine), LogicalCatalog: normalized.Catalog,
		DefaultSchema: defaultSchema, InitialDatabase: normalized.Database, CloseDB: true,
	})
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return provider, nil
}

func normalizeDirectConfig(config uq.DirectMetadataConfig) uq.DirectMetadataConfig {
	config.Engine = config.Engine.Canonical()
	config.Host = strings.TrimSpace(config.Host)
	config.Database = strings.TrimSpace(config.Database)
	if config.ConnectTimeoutSeconds > 0 {
		config.ConnectTimeout = time.Duration(config.ConnectTimeoutSeconds) * time.Second
	}
	if config.OperationTimeoutSeconds > 0 {
		config.OperationTimeout = time.Duration(config.OperationTimeoutSeconds) * time.Second
	} else if config.QueryTimeoutSeconds > 0 {
		config.OperationTimeout = time.Duration(config.QueryTimeoutSeconds) * time.Second
	}
	if strings.TrimSpace(config.Catalog) == "" {
		config.Catalog = string(config.Engine)
	} else {
		config.Catalog = strings.TrimSpace(config.Catalog)
	}
	if config.Port == 0 {
		switch config.Engine {
		case uq.EngineClickHouse:
			config.Port = 9000
		case uq.EngineDoris:
			config.Port = 9030
		case uq.EngineMySQL:
			config.Port = 3306
		case uq.EnginePostgreSQL:
			config.Port = 5432
		case uq.EngineHive:
			config.Port = 10000
		}
	}
	if strings.TrimSpace(config.Database) == "" {
		switch config.Engine {
		case uq.EngineClickHouse:
			config.Database = "default"
		case uq.EngineDoris, uq.EngineMySQL:
			config.Database = "information_schema"
		case uq.EnginePostgreSQL:
			config.Database = "postgres"
		case uq.EngineHive:
			config.Database = "default"
		}
	}
	return config
}

func openDatabase(config uq.DirectMetadataConfig) (*sql.DB, error) {
	address := net.JoinHostPort(config.Host, strconv.Itoa(config.Port))
	switch config.Engine {
	case uq.EngineClickHouse:
		username := config.Username
		if username == "" {
			username = "default"
		}
		connectionURL := &url.URL{
			Scheme: "clickhouse", Host: address, Path: "/" + config.Database,
			User: url.UserPassword(username, config.Password),
		}
		db, err := sql.Open("clickhouse", connectionURL.String())
		if err != nil {
			return nil, invalidConfig("cannot initialize ClickHouse metadata connection", err)
		}
		return db, nil
	case uq.EngineDoris, uq.EngineMySQL:
		driverConfig := mysql.NewConfig()
		driverConfig.User = config.Username
		driverConfig.Passwd = config.Password
		driverConfig.Net = "tcp"
		driverConfig.Addr = address
		driverConfig.DBName = config.Database
		driverConfig.ParseTime = true
		driverConfig.Timeout = 10 * time.Second
		if config.Engine == uq.EngineDoris {
			addresses, err := dorisendpoints.Parse(config.Host, config.Port)
			if err != nil {
				return nil, invalidConfig(err.Error(), nil)
			}
			driverConfig.Addr = addresses[0]
			if len(addresses) > 1 {
				connectors := make([]driver.Connector, 0, len(addresses))
				for _, endpoint := range addresses {
					driverConfig.Addr = endpoint
					connector, err := mysql.NewConnector(driverConfig)
					if err != nil {
						return nil, invalidConfig("cannot initialize Doris metadata connection", err)
					}
					connectors = append(connectors, connector)
				}
				return sql.OpenDB(&dorisFailoverConnector{connectors: connectors}), nil
			}
		}
		if config.Engine == uq.EngineMySQL {
			// Match JVM/Python MySQL metadata defaults: negotiate TLS when the
			// server supports it, while retaining the driver's preferred fallback.
			driverConfig.TLSConfig = "preferred"
		}
		db, err := sql.Open("mysql", driverConfig.FormatDSN())
		if err != nil {
			return nil, invalidConfig("cannot initialize MySQL-compatible metadata connection", err)
		}
		return db, nil
	case uq.EnginePostgreSQL:
		connectionURL := &url.URL{
			Scheme: "postgres", Host: address, Path: "/" + config.Database,
		}
		if config.Username != "" {
			connectionURL.User = url.UserPassword(config.Username, config.Password)
		}
		query := connectionURL.Query()
		query.Set("connect_timeout", "10")
		query.Set("sslmode", "disable")
		connectionURL.RawQuery = query.Encode()
		db, err := sql.Open("postgres", connectionURL.String())
		if err != nil {
			return nil, invalidConfig("cannot initialize PostgreSQL metadata connection", err)
		}
		return db, nil
	default:
		return nil, invalidConfig(fmt.Sprintf(
			"unsupported direct metadata engine %q", config.Engine), nil)
	}
}

func invalidConfig(message string, cause error) error {
	return &uq.MetadataError{Class: uq.MetadataInvalidConfig, Msg: message, Cause: cause}
}
