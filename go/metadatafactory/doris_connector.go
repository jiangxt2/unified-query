package metadatafactory

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"net"

	mysql "github.com/go-sql-driver/mysql"
)

// dorisFailoverConnector selects an FE only while creating a physical
// connection. Returned connections retain the driver's normal SQL behavior.
type dorisFailoverConnector struct {
	connectors []driver.Connector
}

func (c *dorisFailoverConnector) Connect(ctx context.Context) (driver.Conn, error) {
	var lastError error
	for _, connector := range c.connectors {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		connection, err := connector.Connect(ctx)
		if err == nil {
			return connection, nil
		}
		if contextError := ctx.Err(); contextError != nil {
			return nil, contextError
		}
		if !isDorisConnectionFailure(err) {
			return nil, err
		}
		lastError = err
	}
	return nil, lastError
}

func (c *dorisFailoverConnector) Driver() driver.Driver {
	return c.connectors[0].Driver()
}

func isDorisConnectionFailure(err error) bool {
	// A server response, including authentication, privilege, or missing-database
	// errors, must remain visible even if another FE might accept the connection.
	var serverError *mysql.MySQLError
	if errors.As(err, &serverError) {
		return false
	}
	var networkError net.Error
	return errors.As(err, &networkError) || errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, mysql.ErrInvalidConn) ||
		errors.Is(err, driver.ErrBadConn)
}
