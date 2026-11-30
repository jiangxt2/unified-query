package unifiedquery

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"
)

// GravitinoConfig holds connection parameters for a Gravitino server.
type GravitinoConfig struct {
	// URI is the Gravitino server address (e.g. "http://localhost:18090").
	URI string
	// Host and Port provide the structured endpoint form. URI remains supported
	// for compatibility and takes precedence when both forms are set.
	Host string `json:"host,omitempty"`
	Port int    `json:"port,omitempty"`
	// HTTPTimeout is the timeout for HTTP requests. Defaults to 10s if zero.
	HTTPTimeout time.Duration
	// HTTPTimeoutSeconds is the language-neutral resolver configuration field.
	// When positive, it takes precedence over HTTPTimeout; zero preserves the
	// existing HTTPTimeout behavior, which defaults to 10s.
	HTTPTimeoutSeconds int `json:"httpTimeoutSeconds,omitempty"`
	// Username for HTTP Basic Auth (optional, matches Scala GravitinoClient).
	Username string
	// Password for HTTP Basic Auth (optional, matches Scala GravitinoClient).
	// When Username is non-empty, this is sent as part of the Basic Auth header
	// even if empty (i.e. "user:" form), matching Scala behaviour.
	Password string
}

func (c GravitinoConfig) String() string {
	normalized := c.normalize()
	return fmt.Sprintf(
		"GravitinoConfig{URI:%q Host:%q Port:%d HTTPTimeout:%s Username:%q Password:[REDACTED]}",
		sanitizedURL(normalized.URI), normalized.Host, normalized.Port, normalized.HTTPTimeout, normalized.Username,
	)
}

// NewGravitinoConfig creates the structured host/port form while retaining the
// existing URI-based GravitinoConfig literal for callers that need a path or HTTPS.
func NewGravitinoConfig(host string, port int, username, password string, httpTimeoutSeconds int) GravitinoConfig {
	return GravitinoConfig{
		Host: host, Port: port, Username: username, Password: password,
		HTTPTimeoutSeconds: httpTimeoutSeconds,
	}
}

// DirectMetadataConfig contains the structured connection information used by
// the SDK to create and own a read-only metadata connection.
type DirectMetadataConfig struct {
	Catalog  string         `json:"catalog,omitempty"`
	Engine   MetadataEngine `json:"engine"`
	Host     string         `json:"host"`
	Port     int            `json:"port,omitempty"`
	Username string         `json:"username,omitempty"`
	Password string         `json:"password,omitempty"`
	Database string         `json:"database,omitempty"`

	// The following fields are used only by the HiveServer2 engine. They keep
	// authentication and transport selection inside metadatafactory.NewResolver.
	AuthMechanism           string `json:"authMechanism,omitempty"`
	TransportMode           string `json:"transportMode,omitempty"`
	HTTPPath                string `json:"httpPath,omitempty"`
	ConnectTimeoutSeconds   int    `json:"connectTimeoutSeconds,omitempty"`
	OperationTimeoutSeconds int    `json:"operationTimeoutSeconds,omitempty"`
	QueryTimeoutSeconds     int    `json:"queryTimeoutSeconds,omitempty"`
	// These code-level duration fields remain for Go callers. JSON uses the
	// explicit *TimeoutSeconds fields above and no longer accepts nanoseconds.
	ConnectTimeout   time.Duration `json:"-"`
	OperationTimeout time.Duration `json:"-"`
}

func (c DirectMetadataConfig) String() string {
	return fmt.Sprintf(
		"DirectMetadataConfig{Catalog:%q Engine:%q Host:%q Port:%d Username:%q Password:[REDACTED] Database:%q}",
		c.Catalog, c.Engine, c.Host, c.Port, c.Username, c.Database,
	)
}

// GravitinoMetadataConfig binds a Gravitino connection to one metalake.
type GravitinoMetadataConfig struct {
	Connection GravitinoConfig `json:"connection"`
	Metalake   string          `json:"metalake"`
}

func (c GravitinoMetadataConfig) String() string {
	return fmt.Sprintf("GravitinoMetadataConfig{Connection:%s Metalake:%q}", c.Connection, c.Metalake)
}

// normalize fills in default values for unset fields, returning a copy so the
// original config is not mutated.
func (c GravitinoConfig) normalize() GravitinoConfig {
	if strings.TrimSpace(c.URI) == "" && strings.TrimSpace(c.Host) != "" && c.Port > 0 {
		c.URI = "http://" + net.JoinHostPort(strings.TrimSpace(c.Host), strconv.Itoa(c.Port))
	}
	if c.HTTPTimeoutSeconds > 0 {
		c.HTTPTimeout = time.Duration(c.HTTPTimeoutSeconds) * time.Second
	}
	if c.HTTPTimeout == 0 {
		c.HTTPTimeout = 10 * time.Second
	}
	return c
}

func (c DirectMetadataConfig) normalizeTimeouts() DirectMetadataConfig {
	if c.ConnectTimeoutSeconds > 0 {
		c.ConnectTimeout = time.Duration(c.ConnectTimeoutSeconds) * time.Second
	}
	if c.OperationTimeoutSeconds > 0 {
		c.OperationTimeout = time.Duration(c.OperationTimeoutSeconds) * time.Second
	} else if c.QueryTimeoutSeconds > 0 {
		c.OperationTimeout = time.Duration(c.QueryTimeoutSeconds) * time.Second
	}
	return c
}
