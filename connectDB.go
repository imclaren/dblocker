package dblocker

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jmoiron/sqlx"
)

// DefaultConnectDBFunc is the default function used to connecct to the database
// This default function has an unused id variable.  This function could be customised, for example, to send requests to different database shards based on the provided id.
func DefaultConnectDBFunc(ctx context.Context, id interface{}, driverName, dataSourceName string, statementTimeout *time.Duration) (db *sqlx.DB, err error) {
	switch driverName {
	case "mock":
		mockDB, _, err := sqlmock.New()
		if err == nil && statementTimeout != nil {
			return nil, fmt.Errorf("connectDB error: statementTimeout for database type not implemented: %s", driverName)
		}
		db = sqlx.NewDb(mockDB, "sqlmock")
	case "sqlite3":
		db, err = sqlx.ConnectContext(ctx, driverName, dataSourceName)
		if err == nil && statementTimeout != nil {
			return nil, fmt.Errorf("connectDB error: statementTimeout for database type not implemented: %s", driverName)
		}
	case "postgres":
		if statementTimeout == nil {
			db, err = sqlx.ConnectContext(ctx, driverName, dataSourceName)
		} else {
			db, err = connectWithSessionStatement(ctx, driverName, dataSourceName, fmt.Sprintf("SET statement_timeout = %d;", statementTimeout.Milliseconds()))
		}
	case "mysql":
		if statementTimeout == nil {
			db, err = sqlx.ConnectContext(ctx, driverName, dataSourceName)
		} else {
			db, err = connectWithSessionStatement(ctx, driverName, dataSourceName, fmt.Sprintf("SET SESSION MAX_EXECUTION_TIME=%d;", statementTimeout.Milliseconds()))
		}
	default:
		return nil, fmt.Errorf("connectDB error: database type not implemented: %s", driverName)
	}
	return db, err
}

// connectWithSessionStatement opens a pool whose every connection runs
// statement when it is opened, and checks that the database can be reached.
// A *sql.DB is a pool of connections, so a statement that sets a session
// value, such as a statement timeout, must run on each connection of the
// pool and not only on the one that happens to run it first.
func connectWithSessionStatement(ctx context.Context, driverName, dataSourceName, statement string) (*sqlx.DB, error) {
	// sql.Open does not connect. It is used here only to find the driver
	// that is registered under driverName.
	probe, err := sql.Open(driverName, dataSourceName)
	if err != nil {
		return nil, err
	}
	d := probe.Driver()
	probe.Close()

	var base driver.Connector
	if dc, ok := d.(driver.DriverContext); ok {
		base, err = dc.OpenConnector(dataSourceName)
		if err != nil {
			return nil, err
		}
	} else {
		base = dsnConnector{dsn: dataSourceName, driver: d}
	}

	db := sqlx.NewDb(sql.OpenDB(&sessionConnector{base: base, statement: statement}), driverName)
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

// sessionConnector runs statement on each new connection of the connector
// that it wraps.
type sessionConnector struct {
	base      driver.Connector
	statement string
}

func (c *sessionConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.base.Connect(ctx)
	if err != nil {
		return nil, err
	}
	if err := execOnConn(ctx, conn, c.statement); err != nil {
		conn.Close()
		return nil, fmt.Errorf("dblocker: the statement %q failed on a new connection: %w", c.statement, err)
	}
	return conn, nil
}

func (c *sessionConnector) Driver() driver.Driver { return c.base.Driver() }

// Close closes the wrapped connector, if it can be closed, when the pool
// closes.
func (c *sessionConnector) Close() error {
	if closer, ok := c.base.(io.Closer); ok {
		return closer.Close()
	}
	return nil
}

// execOnConn executes statement, which has no arguments, on conn.
func execOnConn(ctx context.Context, conn driver.Conn, statement string) error {
	if ec, ok := conn.(driver.ExecerContext); ok {
		_, err := ec.ExecContext(ctx, statement, nil)
		if !errors.Is(err, driver.ErrSkip) {
			return err
		}
	}
	var stmt driver.Stmt
	var err error
	if pc, ok := conn.(driver.ConnPrepareContext); ok {
		stmt, err = pc.PrepareContext(ctx, statement)
	} else {
		stmt, err = conn.Prepare(statement)
	}
	if err != nil {
		return err
	}
	defer stmt.Close()
	if sc, ok := stmt.(driver.StmtExecContext); ok {
		_, err = sc.ExecContext(ctx, nil)
		return err
	}
	_, err = stmt.Exec(nil) //nolint:staticcheck // The fallback for drivers without StmtExecContext.
	return err
}

// dsnConnector is a connector for a driver that does not implement
// driver.DriverContext.
type dsnConnector struct {
	dsn    string
	driver driver.Driver
}

func (c dsnConnector) Connect(ctx context.Context) (driver.Conn, error) {
	return c.driver.Open(c.dsn)
}

func (c dsnConnector) Driver() driver.Driver { return c.driver }

// connectDBAndWait retries connectDBFunc every 2 seconds until it succeeds,
// maxWait elapses, or ctx is cancelled.  On failure the last connect error is
// returned so callers can surface the real cause (e.g. "unable to open
// database file") instead of retrying forever and never reporting anything.
func connectDBAndWait(
	ctx context.Context,
	id interface{},
	connectDBFunc func(ctx context.Context, id interface{}, driverName, dataSourceName string, statementTimeout *time.Duration) (db *sqlx.DB, err error),
	driverName string,
	dataSourceName string,
	statementTimeout *time.Duration,
	maxWait time.Duration,
) (db *sqlx.DB, err error) {

	idleDuration := 2 * time.Second
	idleDelay := time.NewTimer(idleDuration)
	defer idleDelay.Stop()

	deadline := time.Now().Add(maxWait)
	for {
		db, err = connectDBFunc(ctx, id, driverName, dataSourceName, statementTimeout)
		if err == nil {
			return db, nil
		}

		fmt.Println("dbLocker connect error:", err.Error())

		// Give up if the next retry would land past the deadline
		if time.Now().Add(idleDuration).After(deadline) {
			return nil, err
		}

		idleDelay.Reset(idleDuration)
		select {
		case <-ctx.Done():
			return nil, err
		case <-idleDelay.C:
		}
	}
}
