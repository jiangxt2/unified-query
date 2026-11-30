package unifiedquery

import "strings"

// MetadataEngine identifies a direct metadata engine. The canonical values are
// shared by the resolver configuration and all direct providers.
type MetadataEngine string

const (
	EngineClickHouse MetadataEngine = "clickhouse"
	EngineDoris      MetadataEngine = "doris"
	EngineMySQL      MetadataEngine = "mysql"
	EnginePostgreSQL MetadataEngine = "postgresql"
	EngineHive       MetadataEngine = "hive"

	// Compatibility aliases. They normalize to the canonical engine above.
	EngineDorisInstance      MetadataEngine = "doris-instance"
	EngineMySQLInstance      MetadataEngine = "mysql-instance"
	EnginePostgreSQLDatabase MetadataEngine = "postgresql-database"
)

// Canonical returns the canonical engine value for a direct engine or a
// supported compatibility alias. Unknown values are normalized but not
// accepted as supported engines by resolver validation.
func (engine MetadataEngine) Canonical() MetadataEngine {
	normalized := MetadataEngine(strings.ToLower(strings.TrimSpace(string(engine))))
	switch normalized {
	case EngineDorisInstance:
		return EngineDoris
	case EngineMySQLInstance:
		return EngineMySQL
	case EnginePostgreSQLDatabase:
		return EnginePostgreSQL
	default:
		return normalized
	}
}
