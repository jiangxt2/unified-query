package unifiedquery

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// writeResponse writes data to w, ignoring write errors. Unlike mustWrite
// (which calls t.Fatalf), this is safe to use from httptest handler goroutines
// under high concurrency — a client closing the connection mid-write is
// benign and must not fail the test.
func writeResponse(w http.ResponseWriter, data string) {
	_, _ = w.Write([]byte(data))
}

// --- GravitinoClient concurrency tests ---
//
// GravitinoClient holds no shared mutable state (uri / httpClient / authHeader are
// immutable after construction), so it must be safe for concurrent use by many
// goroutines. These tests exercise that contract under -race.

// newConcurrentTestServer builds an httptest server that serves the standard
// Gravitino list responses for one catalog "cat1" with schema "db1" and table "t1".
// The caller must close the returned server via defer.
func newConcurrentTestServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/metalakes/m1/catalogs":
			writeResponse(w, `{"code":0,"identifiers":[{"namespace":["m1"],"name":"cat1"}]}`)
		case "/api/metalakes/m1/catalogs/cat1/schemas":
			writeResponse(w, `{"code":0,"identifiers":[{"namespace":["m1","cat1"],"name":"db1"}]}`)
		case "/api/metalakes/m1/catalogs/cat1/schemas/db1/tables":
			writeResponse(w, `{"code":0,"identifiers":[{"namespace":["m1","cat1","db1"],"name":"t1"}]}`)
		case "/api/metalakes/m1/catalogs/cat1/schemas/db1/tables/t1":
			writeResponse(w, `{"code":0,"table":{"name":"t1","comment":"","columns":[{"name":"id","type":"integer","comment":""}]}}`)
		case "/api/metalakes/m1/catalogs/cat1":
			writeResponse(w, `{"code":0,"catalog":{"name":"cat1","type":"RELATIONAL","provider":"doris","properties":{"jdbc-url":"jdbc:mysql://127.0.0.1:9030"}}}`)
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	return srv
}

// TestClientConcurrentMixedAPIs runs many goroutines against different endpoints
// on a single shared client, verifying every response is correct and independent.
func TestClientConcurrentMixedAPIs(t *testing.T) {
	srv := newConcurrentTestServer(t)
	defer srv.Close()
	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})

	const workers = 50
	var wg sync.WaitGroup
	errCh := make(chan error, workers)

	run := func(name string, fn func() error) {
		defer wg.Done()
		if err := fn(); err != nil {
			errCh <- fmt.Errorf("%s: %w", name, err)
		}
	}

	for i := 0; i < workers; i++ {
		wg.Add(1)
		switch i % 5 {
		case 0:
			go run("ListCatalogs", func() error {
				cats, err := client.ListCatalogs(context.Background(), "m1")
				if err != nil {
					return err
				}
				if len(cats) != 1 || cats[0].Name != "cat1" {
					return fmt.Errorf("catalogs = %+v, want [cat1]", cats)
				}
				return nil
			})
		case 1:
			go run("ListSchemas", func() error {
				schemas, err := client.ListSchemas(context.Background(), "m1", "cat1")
				if err != nil {
					return err
				}
				if len(schemas) != 1 || schemas[0].Name != "db1" {
					return fmt.Errorf("schemas = %+v, want [db1]", schemas)
				}
				return nil
			})
		case 2:
			go run("ListTables", func() error {
				tables, err := client.ListTables(context.Background(), "m1", "cat1", "db1")
				if err != nil {
					return err
				}
				if len(tables) != 1 || tables[0].Name != "t1" {
					return fmt.Errorf("tables = %+v, want [t1]", tables)
				}
				return nil
			})
		case 3:
			go run("LoadTable", func() error {
				detail, err := client.LoadTable(context.Background(), "m1", "cat1", "db1", "t1")
				if err != nil {
					return err
				}
				if detail.Name != "t1" || len(detail.Columns) != 1 {
					return fmt.Errorf("detail = %+v, want name=t1 with 1 column", detail)
				}
				return nil
			})
		case 4:
			go run("GetCatalogProperties", func() error {
				props, err := client.GetCatalogProperties(context.Background(), "m1", "cat1")
				if err != nil {
					return err
				}
				if props["jdbc-url"] != "jdbc:mysql://127.0.0.1:9030" {
					return fmt.Errorf("jdbc-url = %q", props["jdbc-url"])
				}
				return nil
			})
		}
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
}

// TestClientConcurrentSameEndpoint hammers a single endpoint from many goroutines
// and verifies all responses are correct — no cross-talk, no dropped requests.
func TestClientConcurrentSameEndpoint(t *testing.T) {
	srv := newConcurrentTestServer(t)
	defer srv.Close()
	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})

	const workers = 100
	var wg sync.WaitGroup
	var failures atomic.Int64

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tables, err := client.ListTables(context.Background(), "m1", "cat1", "db1")
			if err != nil {
				failures.Add(1)
				return
			}
			if len(tables) != 1 || tables[0].Name != "t1" {
				failures.Add(1)
			}
		}()
	}
	wg.Wait()

	if n := failures.Load(); n != 0 {
		t.Fatalf("%d of %d concurrent ListTables calls failed", n, workers)
	}
}

// TestClientConcurrentErrorsIsolated verifies that a failing endpoint does not
// disturb concurrent successful requests on the same client.
func TestClientConcurrentErrorsIsolated(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/metalakes/m1/catalogs/good/schemas":
			writeResponse(w, `{"code":0,"identifiers":[{"namespace":["m1","good"],"name":"db1"}]}`)
		case "/api/metalakes/m1/catalogs/bad/schemas":
			http.Error(w, `{"code":1002,"message":"backend down"}`, http.StatusInternalServerError)
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})

	const workers = 40
	var wg sync.WaitGroup
	errCh := make(chan error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(seq int) {
			defer wg.Done()
			catalog := "good"
			if seq%2 == 1 {
				catalog = "bad"
			}
			_, err := client.ListSchemas(context.Background(), "m1", catalog)
			if catalog == "bad" {
				if err == nil {
					errCh <- fmt.Errorf("goroutine %d: expected error for bad catalog", seq)
				}
				return
			}
			if err != nil {
				errCh <- fmt.Errorf("goroutine %d: good catalog failed: %w", seq, err)
			}
		}(i)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
}

// TestClientConcurrentContextCancel verifies that cancelling one goroutine's
// context mid-flight fails only that request — other in-flight requests complete
// normally. The handler deliberately delays its response so every request is
// genuinely in flight when the cancellation happens.
func TestClientConcurrentContextCancel(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/metalakes/m1/catalogs" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		// Hold the request open briefly so callers can cancel it mid-flight.
		select {
		case <-r.Context().Done():
		case <-time.After(200 * time.Millisecond):
			writeResponse(w, `{"code":0,"identifiers":[{"namespace":["m1"],"name":"cat1"}]}`)
		}
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{URI: srv.URL})

	const workers = 30
	var wg sync.WaitGroup
	errCh := make(chan error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(seq int) {
			defer wg.Done()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			errCh2 := make(chan error, 1)
			go func() {
				_, err := client.ListCatalogs(ctx, "m1")
				errCh2 <- err
			}()

			if seq%3 == 0 {
				// Every third goroutine cancels while the request is in flight.
				time.Sleep(20 * time.Millisecond)
				cancel()
			}

			err := <-errCh2
			if seq%3 == 0 {
				if err == nil {
					errCh <- fmt.Errorf("goroutine %d: expected error for cancelled context", seq)
				}
				return
			}
			if err != nil {
				errCh <- fmt.Errorf("goroutine %d: unexpected error: %w", seq, err)
			}
		}(i)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
}

// TestClientConcurrentWithAuth verifies the pre-computed Basic Auth header is
// correct on every concurrent request.
func TestClientConcurrentWithAuth(t *testing.T) {
	expectedAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("admin:secret123"))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != expectedAuth {
			http.Error(w, fmt.Sprintf("expected auth %q, got %q",
				expectedAuth, r.Header.Get("Authorization")), http.StatusUnauthorized)
			return
		}
		writeResponse(w, `{"code":0,"identifiers":[{"namespace":["m1"],"name":"cat1"}]}`)
	}))
	defer srv.Close()

	client := NewGravitinoClient(GravitinoConfig{
		URI:      srv.URL,
		Username: "admin",
		Password: "secret123",
	})

	const workers = 40
	var wg sync.WaitGroup
	errCh := make(chan error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cats, err := client.ListCatalogs(context.Background(), "m1")
			if err != nil {
				errCh <- err
				return
			}
			if len(cats) != 1 || cats[0].Name != "cat1" {
				errCh <- fmt.Errorf("catalogs = %+v, want [cat1]", cats)
			}
		}()
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
}
