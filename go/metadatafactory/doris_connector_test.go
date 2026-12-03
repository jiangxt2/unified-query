package metadatafactory

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"reflect"
	"syscall"
	"testing"

	mysql "github.com/go-sql-driver/mysql"
)

type testDorisConnector func(context.Context) (driver.Conn, error)

func (c testDorisConnector) Connect(ctx context.Context) (driver.Conn, error) { return c(ctx) }
func (c testDorisConnector) Driver() driver.Driver                            { return &mysql.MySQLDriver{} }

type testDorisConnection struct{}

func (*testDorisConnection) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (*testDorisConnection) Begin() (driver.Tx, error)           { return nil, errors.New("unused") }
func (*testDorisConnection) Close() error                        { return nil }

func TestDorisFailoverSelectsInOrderForEveryNewConnection(t *testing.T) {
	var attempts []int
	connector := &dorisFailoverConnector{connectors: []driver.Connector{
		testDorisConnector(func(context.Context) (driver.Conn, error) {
			attempts = append(attempts, 1)
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
		}),
		testDorisConnector(func(context.Context) (driver.Conn, error) {
			attempts = append(attempts, 2)
			return &testDorisConnection{}, nil
		}),
		testDorisConnector(func(context.Context) (driver.Conn, error) {
			t.Fatal("must stop after the first successful FE")
			return nil, nil
		}),
	}}
	db := sql.OpenDB(connector)
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxIdleConns(0)
	for i := 0; i < 2; i++ {
		if err := db.PingContext(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if !reflect.DeepEqual(attempts, []int{1, 2, 1, 2}) {
		t.Fatalf("unexpected order: %v", attempts)
	}
}

func TestDorisFailoverPreservesErrorsAndLimitsAttempts(t *testing.T) {
	last := &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
	for _, test := range []struct {
		err      error
		attempts int
	}{
		{&net.DNSError{IsTimeout: true}, 2}, {io.EOF, 2}, {io.ErrUnexpectedEOF, 2},
		{driver.ErrBadConn, 2}, {mysql.ErrInvalidConn, 2},
		{&mysql.MySQLError{Number: 1045}, 1}, {&mysql.MySQLError{Number: 1044}, 1},
		{&mysql.MySQLError{Number: 1049}, 1}, {mysql.ErrUnknownPlugin, 1},
	} {
		t.Run(test.err.Error(), func(t *testing.T) {
			attempts := 0
			connector := &dorisFailoverConnector{connectors: []driver.Connector{
				testDorisConnector(func(context.Context) (driver.Conn, error) {
					attempts++
					return nil, test.err
				}),
				testDorisConnector(func(context.Context) (driver.Conn, error) {
					attempts++
					return nil, last
				}),
			}}
			want := test.err
			if test.attempts == 2 {
				want = last
			}
			_, err := connector.Connect(context.Background())
			if !errors.Is(err, want) || attempts != test.attempts {
				t.Fatalf("expected %d attempts and %v; got %d, %v", test.attempts, want, attempts, err)
			}
		})
	}
}

func TestDorisFailoverHonorsCancellationAndDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	attempts := 0
	connector := &dorisFailoverConnector{connectors: []driver.Connector{
		testDorisConnector(func(context.Context) (driver.Conn, error) {
			attempts++
			cancel()
			return nil, driver.ErrBadConn
		}),
		testDorisConnector(func(context.Context) (driver.Conn, error) {
			t.Fatal("cancellation must prevent the next FE")
			return nil, nil
		}),
	}}
	for i := 0; i < 2; i++ {
		if _, err := connector.Connect(ctx); !errors.Is(err, context.Canceled) || attempts != 1 {
			t.Fatalf("cancellation was not preserved: attempts=%d error=%v", attempts, err)
		}
	}
	expired, stop := context.WithTimeout(context.Background(), 0)
	defer stop()
	if _, err := connector.Connect(expired); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("deadline was not preserved: %v", err)
	}
}
