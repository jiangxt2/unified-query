package hiveserver2metadata

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/beltran/gohive"

	uq "github.com/jiangxt2/unified-query/go/v2"
)

func TestBinaryTransportMapsPlainAndNoSASLWithoutOpeningAnOperation(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	accepted := make(chan net.Conn, 2)
	go func() {
		for index := 0; index < 2; index++ {
			connection, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			accepted <- connection
		}
	}()
	port := listener.Addr().(*net.TCPAddr).Port

	plain, err := normalizeConfig(uq.DirectMetadataConfig{
		Engine: uq.EngineHive, Host: "127.0.0.1", Port: port, Username: "hive-user",
	})
	if err != nil {
		t.Fatal(err)
	}
	plainTransport, err := plain.binaryTransport(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := plainTransport.(*gohive.TSaslTransport); !ok {
		t.Fatalf("PLAIN did not select GoHive SASL transport: %T", plainTransport)
	}
	_ = plainTransport.Close()
	_ = (<-accepted).Close()

	noSASL, err := normalizeConfig(uq.DirectMetadataConfig{
		Engine: uq.EngineHive, Host: "127.0.0.1", Port: port,
	})
	if err != nil {
		t.Fatal(err)
	}
	noSASLTransport, err := noSASL.binaryTransport(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := noSASLTransport.(*thrift.TBufferedTransport); !ok {
		t.Fatalf("NOSASL did not select buffered transport: %T", noSASLTransport)
	}
	_ = noSASLTransport.Close()
	_ = (<-accepted).Close()
}

func TestHTTPTransportMapsPathBasicAuthContextAndClosesIdleConnections(t *testing.T) {
	requestSeen := make(chan *http.Request, 1)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		_, _ = io.Copy(io.Discard, request.Body)
		requestSeen <- request.Clone(request.Context())
		writer.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	endpoint, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(endpoint.Port())
	if err != nil {
		t.Fatal(err)
	}
	config := normalizedConfig{
		host: endpoint.Hostname(), port: port, username: "hive-user", password: "secret",
		authMechanism: "PLAIN", transportMode: "http", httpPath: "custom/cliservice",
		connectTimeout: 10 * time.Second,
	}
	transport, err := config.httpTransport()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := transport.(*closingHTTPTransport); !ok {
		t.Fatalf("HTTP transport does not own idle connection cleanup: %T", transport)
	}
	if err := transport.Open(); err != nil {
		t.Fatal(err)
	}
	if _, err := transport.Write([]byte("tcli-request")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := transport.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	request := <-requestSeen
	username, password, ok := request.BasicAuth()
	if request.URL.Path != "/custom/cliservice" || !ok || username != "hive-user" || password != "secret" {
		t.Fatalf("unexpected HTTP transport request: path=%q auth=%t user=%q", request.URL.Path, ok, username)
	}
	if err := transport.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestHTTPTransportErrorsDoNotExposeCredentialsInRequestURL(t *testing.T) {
	config := normalizedConfig{
		host: "127.0.0.1", port: 1, username: "distinct-user", password: "distinct-password",
		authMechanism: "PLAIN", transportMode: "http", httpPath: "cliservice",
		connectTimeout: 10 * time.Millisecond,
	}
	transport, err := config.httpTransport()
	if err != nil {
		t.Fatal(err)
	}
	defer transport.Close()
	if err := transport.Open(); err != nil {
		t.Fatal(err)
	}
	if _, err := transport.Write([]byte("request")); err != nil {
		t.Fatal(err)
	}
	err = transport.Flush(context.Background())
	if err == nil {
		t.Fatal("expected connection failure")
	}
	if strings.Contains(err.Error(), "distinct-user") || strings.Contains(err.Error(), "distinct-password") {
		t.Fatalf("HTTP transport error exposed credentials: %v", err)
	}
	var urlError *url.Error
	if !errors.As(err, &urlError) || urlError.URL == "" {
		t.Fatalf("expected URL error evidence, got %T: %v", err, err)
	}
}

func TestHTTPTransportDoesNotForwardAuthorizationAcrossRedirects(t *testing.T) {
	destinationSeen := make(chan struct{}, 1)
	destination := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		destinationSeen <- struct{}{}
	}))
	defer destination.Close()
	authorizationSeen := make(chan bool, 1)
	redirect := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		_, _, ok := request.BasicAuth()
		authorizationSeen <- ok
		http.Redirect(writer, request, destination.URL, http.StatusTemporaryRedirect)
	}))
	defer redirect.Close()
	endpoint, err := url.Parse(redirect.URL)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(endpoint.Port())
	if err != nil {
		t.Fatal(err)
	}
	config := normalizedConfig{
		host: endpoint.Hostname(), port: port, username: "hive-user", password: "secret",
		authMechanism: "PLAIN", transportMode: "http", httpPath: "cliservice",
		connectTimeout: 10 * time.Second,
	}
	transport, err := config.httpTransport()
	if err != nil {
		t.Fatal(err)
	}
	defer transport.Close()
	if err := transport.Open(); err != nil {
		t.Fatal(err)
	}
	if _, err := transport.Write([]byte("request")); err != nil {
		t.Fatal(err)
	}
	if err := transport.Flush(context.Background()); err == nil {
		t.Fatal("redirect response was unexpectedly accepted")
	}
	if !<-authorizationSeen {
		t.Fatal("initial HiveServer2 request did not contain Basic authorization")
	}
	select {
	case <-destinationSeen:
		t.Fatal("authorization-bearing request followed a cross-host redirect")
	default:
	}
}

func TestSocketTimeoutRejectsExpiredContextInsteadOfDisablingTimeout(t *testing.T) {
	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	if _, err := socketTimeoutForContext(expired, 0); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expired context did not fail immediately: %v", err)
	}
	withoutDeadline, err := socketTimeoutForContext(context.Background(), 0)
	if err != nil || withoutDeadline != 0 {
		t.Fatalf("zero timeout semantics changed: %v, %s", err, withoutDeadline)
	}
}

func TestTransportErrorsUseStableFailClosedClasses(t *testing.T) {
	timedOut := classifyError(thrift.NewTTransportException(thrift.TIMED_OUT, "timeout"))
	endOfFile := classifyError(thrift.NewTTransportException(thrift.END_OF_FILE, "closed"))
	for _, test := range []struct {
		err  error
		want uq.MetadataErrorClass
	}{
		{timedOut, uq.MetadataTimeout},
		{endOfFile, uq.MetadataNetwork},
	} {
		metadataErr, ok := test.err.(*uq.MetadataError)
		if !ok || metadataErr.Class != test.want {
			t.Fatalf("classified %v as %#v, want %s", test.err, metadataErr, test.want)
		}
	}
}
