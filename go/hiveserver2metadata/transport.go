package hiveserver2metadata

import (
	"context"
	"encoding/base64"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/beltran/gohive"
	"github.com/beltran/gohive/hiveserver"

	uq "github.com/jiangxt2/unified-query/go/v2"
)

type normalizedConfig struct {
	host             string
	port             int
	database         string
	username         string
	password         string
	authMechanism    string
	transportMode    string
	httpPath         string
	connectTimeout   time.Duration
	operationTimeout time.Duration
}

type closingHTTPTransport struct {
	thrift.TTransport
	httpTransport *http.Transport
}

type authorizationRoundTripper struct {
	next          http.RoundTripper
	authorization string
}

func (t authorizationRoundTripper) RoundTrip(request *http.Request) (*http.Response, error) {
	copy := request.Clone(request.Context())
	copy.Header = request.Header.Clone()
	copy.Header.Set("Authorization", t.authorization)
	return t.next.RoundTrip(copy)
}

func (t *closingHTTPTransport) Close() error {
	err := t.TTransport.Close()
	t.httpTransport.CloseIdleConnections()
	return err
}

func normalizeConfig(config uq.DirectMetadataConfig) (normalizedConfig, error) {
	connectTimeout := config.ConnectTimeout
	operationTimeout := config.OperationTimeout
	if config.ConnectTimeoutSeconds > 0 {
		connectTimeout = time.Duration(config.ConnectTimeoutSeconds) * time.Second
	}
	if config.OperationTimeoutSeconds > 0 {
		operationTimeout = time.Duration(config.OperationTimeoutSeconds) * time.Second
	} else if config.QueryTimeoutSeconds > 0 {
		operationTimeout = time.Duration(config.QueryTimeoutSeconds) * time.Second
	}
	authMechanism := strings.ToUpper(strings.TrimSpace(config.AuthMechanism))
	if authMechanism == "" {
		authMechanism = "NOSASL"
		if config.Username != "" {
			authMechanism = "PLAIN"
		}
	}
	transportMode := strings.ToLower(strings.TrimSpace(config.TransportMode))
	httpPath := strings.Trim(strings.TrimSpace(config.HTTPPath), "/")
	result := normalizedConfig{
		host: strings.TrimSpace(config.Host), port: config.Port,
		database: strings.TrimSpace(config.Database), username: config.Username,
		password: config.Password, authMechanism: authMechanism,
		transportMode: transportMode, httpPath: httpPath,
		connectTimeout: connectTimeout, operationTimeout: operationTimeout,
	}
	if result.host == "" {
		return normalizedConfig{}, invalidConfig("HiveServer2 host must not be empty", nil)
	}
	if result.port < 1 || result.port > 65535 {
		return normalizedConfig{}, invalidConfig("HiveServer2 port must be between 1 and 65535", nil)
	}
	if result.database == "" {
		result.database = "default"
	}
	if result.authMechanism != "PLAIN" && result.authMechanism != "NOSASL" {
		return normalizedConfig{}, invalidConfig("HiveServer2 auth mechanism must be PLAIN or NOSASL", nil)
	}
	if result.transportMode == "" {
		result.transportMode = "binary"
	}
	if result.transportMode != "binary" && result.transportMode != "http" {
		return normalizedConfig{}, invalidConfig("HiveServer2 transport mode must be binary or http", nil)
	}
	if result.httpPath == "" {
		result.httpPath = "cliservice"
	}
	if result.connectTimeout < 0 || result.operationTimeout < 0 {
		return normalizedConfig{}, invalidConfig("HiveServer2 timeouts must not be negative", nil)
	}
	if result.connectTimeout == 0 {
		result.connectTimeout = 10 * time.Second
	}
	return result, nil
}

func (c normalizedConfig) cleanupTimeout() time.Duration {
	if c.operationTimeout > 0 && c.operationTimeout < c.connectTimeout {
		return c.operationTimeout
	}
	return c.connectTimeout
}

func dialClient(
	ctx context.Context, config normalizedConfig,
) (cliClient, thrift.TTransport, error) {
	var transport thrift.TTransport
	var err error
	if config.transportMode == "http" {
		transport, err = config.httpTransport()
	} else {
		transport, err = config.binaryTransport(ctx)
	}
	if err != nil {
		return nil, nil, err
	}
	if !transport.IsOpen() {
		if err := transport.Open(); err != nil {
			_ = transport.Close()
			return nil, nil, err
		}
	}
	protocolFactory := thrift.NewTBinaryProtocolFactoryDefault()
	return hiveserver.NewTCLIServiceClientFactory(transport, protocolFactory), transport, nil
}

func (c normalizedConfig) binaryTransport(ctx context.Context) (thrift.TTransport, error) {
	connectCtx, cancel := context.WithTimeout(ctx, c.connectTimeout)
	defer cancel()
	address := net.JoinHostPort(c.host, fmt.Sprintf("%d", c.port))
	connection, err := (&net.Dialer{}).DialContext(connectCtx, "tcp", address)
	if err != nil {
		return nil, err
	}
	socketTimeout, err := socketTimeoutForContext(ctx, c.operationTimeout)
	if err != nil {
		_ = connection.Close()
		return nil, err
	}
	socket := thrift.NewTSocketFromConnConf(connection, &thrift.TConfiguration{
		ConnectTimeout: c.connectTimeout,
		SocketTimeout:  socketTimeout,
	})
	if c.authMechanism == "PLAIN" {
		transport, err := gohive.NewTSaslTransport(
			socket, c.host, "PLAIN",
			map[string]string{"username": c.username, "password": c.password},
			gohive.DEFAULT_MAX_LENGTH,
		)
		if err != nil {
			_ = connection.Close()
			return nil, err
		}
		transport.OpeningContext = connectCtx
		return transport, nil
	}
	return thrift.NewTBufferedTransport(socket, 4096), nil
}

func (c normalizedConfig) httpTransport() (thrift.TTransport, error) {
	endpoint := &url.URL{
		Scheme: "http",
		Host:   net.JoinHostPort(c.host, fmt.Sprintf("%d", c.port)),
		Path:   "/" + c.httpPath,
	}
	dialer := &net.Dialer{Timeout: c.connectTimeout}
	underlying := &http.Transport{
		DialContext: dialer.DialContext,
	}
	var roundTripper http.RoundTripper = underlying
	if c.authMechanism == "PLAIN" {
		authorization := "Basic " + base64.StdEncoding.EncodeToString(
			[]byte(c.username+":"+c.password))
		roundTripper = authorizationRoundTripper{
			next: underlying, authorization: authorization,
		}
	}
	httpClient := &http.Client{
		Transport: roundTripper,
		// HiveServer2's HTTP endpoint is not a discovery endpoint. Refusing
		// redirects prevents Basic credentials from being re-injected by the
		// custom RoundTripper on a redirected cross-host request.
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	factory := thrift.NewTHttpClientTransportFactoryWithOptions(
		endpoint.String(), thrift.THttpClientOptions{Client: httpClient})
	transport, err := factory.GetTransport(nil)
	if err != nil {
		underlying.CloseIdleConnections()
		return nil, err
	}
	return &closingHTTPTransport{TTransport: transport, httpTransport: underlying}, nil
}

func socketTimeoutForContext(ctx context.Context, configured time.Duration) (time.Duration, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	result := configured
	if deadline, exists := ctx.Deadline(); exists {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return 0, context.DeadlineExceeded
		}
		if result <= 0 || remaining < result {
			result = remaining
		}
	}
	return result, nil
}
