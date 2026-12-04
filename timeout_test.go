package dblocker

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jmoiron/sqlx"
)

// recordingDriver is a database driver for the tests. It records the
// statements that each of its connections executes. It is registered as
// "postgres" and as "mysql", which the test binary does not otherwise use,
// so that DefaultConnectDBFunc can be tested without a database.
type recordingDriver struct {
	mu    sync.Mutex
	conns []*recordingConn
}

func (d *recordingDriver) Open(name string) (driver.Conn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	c := &recordingConn{}
	d.conns = append(d.conns, c)
	return c, nil
}

// statements returns the statements of each connection that the driver
// has opened since reset.
func (d *recordingDriver) statements() [][]string {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out [][]string
	for _, c := range d.conns {
		c.mu.Lock()
		out = append(out, append([]string(nil), c.execs...))
		c.mu.Unlock()
	}
	return out
}

func (d *recordingDriver) reset() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.conns = nil
}

type recordingConn struct {
	mu    sync.Mutex
	execs []string
}

func (c *recordingConn) Prepare(query string) (driver.Stmt, error) {
	return nil, errors.New("Prepare is not supported by the recording driver.")
}
func (c *recordingConn) Close() error              { return nil }
func (c *recordingConn) Begin() (driver.Tx, error) { return nil, errors.New("Begin is not supported.") }
func (c *recordingConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.execs = append(c.execs, query)
	return driver.RowsAffected(0), nil
}
func (c *recordingConn) Ping(ctx context.Context) error { return nil }

var testPostgres = &recordingDriver{}
var testMySQL = &recordingDriver{}

func init() {
	sql.Register("postgres", testPostgres)
	sql.Register("mysql", testMySQL)
}

// The statement timeout applies to every connection of the pool, not only
// to the first.
func TestTheStatementTimeoutAppliesToEveryConnection(t *testing.T) {
	cases := []struct {
		driverName string
		d          *recordingDriver
		want       string
	}{
		{"postgres", testPostgres, "SET statement_timeout = 1500;"},
		{"mysql", testMySQL, "SET SESSION MAX_EXECUTION_TIME=1500;"},
	}
	for _, c := range cases {
		t.Run(c.driverName, func(t *testing.T) {
			c.d.reset()
			timeout := 1500 * time.Millisecond
			db, err := DefaultConnectDBFunc(context.Background(), "id", c.driverName, "dsn", &timeout)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()

			// Hold three connections at once, so that the pool opens three.
			ctx := context.Background()
			var conns []*sql.Conn
			for i := 0; i < 3; i++ {
				conn, err := db.Conn(ctx)
				if err != nil {
					t.Fatal(err)
				}
				conns = append(conns, conn)
			}
			for _, conn := range conns {
				conn.Close()
			}

			got := c.d.statements()
			if len(got) < 3 {
				t.Fatalf("The pool opened %d connections, and the test needs 3.", len(got))
			}
			for i, execs := range got {
				if len(execs) == 0 || execs[0] != c.want {
					t.Fatalf("Connection %d executed %q, and the first statement must be %q.", i, execs, c.want)
				}
			}
		})
	}
}

// Without a statement timeout, no statement is executed on connect.
func TestNoStatementWithoutATimeout(t *testing.T) {
	testPostgres.reset()
	db, err := DefaultConnectDBFunc(context.Background(), "id", "postgres", "dsn", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Ping(); err != nil {
		t.Fatal(err)
	}
	for _, execs := range testPostgres.statements() {
		if len(execs) != 0 {
			t.Fatalf("A connection executed %q, although no statement timeout was given.", execs)
		}
	}
}

// The connection that RWGetDBWithTimeout and RWGetDBxWithTimeout open is
// closed when the caller's cancel function runs.
func TestTheSeparateConnectionIsClosedByCancel(t *testing.T) {
	var opened []*sqlx.DB
	var mu sync.Mutex
	connect := func(ctx context.Context, id interface{}, driverName, dataSourceName string, statementTimeout *time.Duration) (*sqlx.DB, error) {
		mockDB, _, err := sqlmock.New()
		if err != nil {
			return nil, err
		}
		db := sqlx.NewDb(mockDB, "sqlmock")
		mu.Lock()
		opened = append(opened, db)
		mu.Unlock()
		return db, nil
	}
	ctx, cancelStore := context.WithCancel(context.Background())
	defer cancelStore()
	unlock := time.Second
	s, err := NewWithConnectDBFuncAndTimeouts(ctx, connect, "mock", "", &unlock, nil, false)
	if err != nil {
		t.Fatal(err)
	}

	isClosed := func(db *sql.DB) bool {
		err := db.Ping()
		return err != nil && strings.Contains(err.Error(), "database is closed")
	}

	cancel, db, err := s.RWGetDBWithTimeout("a", context.Background(), "sql", nil)
	if err != nil {
		t.Fatal(err)
	}
	if isClosed(db) {
		t.Fatal("The connection is closed before cancel runs.")
	}
	cancel()
	if !isClosed(db) {
		t.Fatal("RWGetDBWithTimeout left its connection open after cancel.")
	}
	cancel() // A second call must not fail.

	cancelx, dbx, err := s.RWGetDBxWithTimeout("b", context.Background(), "sqlx", nil)
	if err != nil {
		t.Fatal(err)
	}
	cancelx()
	if !isClosed(dbx.DB) {
		t.Fatal("RWGetDBxWithTimeout left its connection open after cancel.")
	}
}

// The connector closes the connector that it wraps when the pool closes.
var _ io.Closer = (*sessionConnector)(nil)
