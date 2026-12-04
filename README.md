# dblocker

[![godoc](https://godoc.org/github.com/imclaren/dblocker?status.svg)](https://godoc.org/github.com/imclaren/dblocker)

`github.com/imclaren/dblocker` is a Go library that gives each user, or
each other identifier that the caller chooses, one shared database
connection, and controls access to it as a `sync.RWMutex` would. Several
readers of an identifier may hold its connection at once, while a writer
holds it alone. The connection is a [database/sql](https://pkg.go.dev/database/sql)
`*sql.DB` or an [sqlx](https://github.com/jmoiron/sqlx) `*sqlx.DB`. sqlx is a
library that adds a set of extensions to Go's standard `database/sql`.

## Purpose

A server that handles many requests for the same user at once can run into
the following problems:

- SQLite fails when several sessions read and write the same file at the
  same time;
- Postgres refuses connections when too many are open, unless a pooler
  such as [pgbouncer](https://www.pgbouncer.org) stands in front of it;
- a sequence of statements for one user, mixed with other Go code, can be
  interleaved with another request for the same user unless all of it runs
  in one transaction.

dblocker addresses these problems as follows:

- Each identifier has one connection, which is opened on the first request
  and closed when no request for that identifier remains.
- `ReadGetDB` and `ReadGetDBx` act as `RLock`. Any number of readers of an
  identifier may hold its connection at once.
- `RWGetDB` and `RWGetDBx` act as `Lock`. A writer holds the connection of
  its identifier alone, so that several statements, and any Go code between
  them, run without another request for that identifier, and without one
  transaction around them all.
- Each of these functions returns a cancel function, which acts as
  `Unlock` or `RUnlock`.

With a custom connect function, the library can also shard the database by
identifier, by opening the connection for each identifier on a different
database.

## When to use it and when not to

Use it when all of the following are true:

- one process makes all of the requests that must be kept apart;
- the requests divide naturally by an identifier, such as a user;
- the database is SQLite, Postgres or MySQL, or the caller supplies a
  function that connects to another database.

Do not use it in these cases:

- **Several processes or machines share the database.** The locks exist in
  the memory of one process only.
- **Writers of different identifiers share one SQLite file.** The lock
  applies to one identifier. Writers of different identifiers each have
  their own connection and can write to the file at the same time, which
  is the situation that SQLite handles badly (see
  [Limitations](#limitations)).
- **A transaction is enough.** If all of the statements for a request can
  run in one transaction, the database already keeps them apart.

## Installation

    go get github.com/imclaren/dblocker

The module declares Go 1.22.5 and depends on `github.com/jmoiron/sqlx` and
`github.com/DATA-DOG/go-sqlmock`. It does not include a database driver.
The program imports the driver for its database, such as
`github.com/mattn/go-sqlite3` for `sqlite3`, `github.com/lib/pq` for
`postgres` or `github.com/go-sql-driver/mysql` for `mysql`.

## Usage

The following program stores a file name for user 123 with exclusive
access, and then reads it back with shared access. It was run against the
library with `github.com/mattn/go-sqlite3` v1.14.33, and it printed
`[{123 notes.txt}]`.

```go
import (
	"context"
	"fmt"
	"log"

	"github.com/imclaren/dblocker"
	_ "github.com/mattn/go-sqlite3"
)

type File struct {
	UserID string `db:"user_id"`
	Name   string `db:"name"`
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// The store waits up to 2 minutes for access to a database. SQLite
	// has no statement timeout.
	store, err := dblocker.New(ctx, "sqlite3", "/path/to/files.db", false)
	if err != nil {
		log.Fatal(err)
	}
	userID := "123"

	// A writer has exclusive access to the database of user 123.
	release, db, err := store.RWGetDBx(userID, ctx, "add files")
	if err != nil {
		log.Fatal(err)
	}
	_, err = db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS files (user_id TEXT, name TEXT)")
	if err == nil {
		_, err = db.ExecContext(ctx, db.Rebind("INSERT INTO files (user_id, name) VALUES (?, ?)"), userID, "notes.txt")
	}
	release()
	if err != nil {
		log.Fatal(err)
	}

	// Readers of user 123 may hold the database at the same time.
	release, db, err = store.ReadGetDBx(userID, ctx, "list files")
	if err != nil {
		log.Fatal(err)
	}
	defer release()
	var files []File
	err = db.SelectContext(ctx, &files, db.Rebind("SELECT user_id, name FROM files WHERE user_id = ?"), userID)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(files)
}
```

Many goroutines can make such requests at once. Opening a new connection
for each of them instead would break SQLite through concurrent reads and
writes, and Postgres through too many connections.

The examples in `example_test.go` show the order of locking with the
`mock` driver, and `go test` runs them.

### Creating a store

| Function | Connect function | Wait for access | Hold limit | Statement timeout |
| --- | --- | --- | --- | --- |
| `New` | `DefaultConnectDBFunc` | 2 minutes | 30 minutes | 4 minutes for `postgres` and `mysql`, none for others |
| `NewWithUnlockAndStatementTimeouts` | `DefaultConnectDBFunc` | given | 30 minutes, or none when the wait has no limit | given |
| `NewWithConnectDBFuncAndTimeouts` | given | given | 30 minutes, or none when the wait has no limit | given |

- **The wait for access**, `UnlockTimeout`, limits how long a request may
  wait for its lock. A request that waits longer fails with
  `context.DeadlineExceeded`. `nil` means no limit.
- **The hold limit**, `HoldTimeout`, limits how long a lock is held after
  it is granted. It exists so that a caller that never calls its cancel
  function cannot stop every later request. When it runs out, the lock is
  released and the release is logged with the request's tag. The field can
  be changed after the store is made, and `nil` means no limit.
- **The statement timeout** is set with `SET statement_timeout` for
  `postgres` and `SET SESSION MAX_EXECUTION_TIME` for `mysql`. A `*sql.DB`
  is a pool of connections, so `DefaultConnectDBFunc` opens the pool
  through a connector that runs the `SET` statement on every connection
  that the pool opens, and every statement therefore has the timeout. A
  store with a statement timeout and any other driver name is refused with
  an error.
- **`DefaultConnectDBFunc`** connects to `sqlite3`, `postgres` and `mysql`
  with `sqlx.ConnectContext`, and to `mock`, which is an in-memory
  [go-sqlmock](https://github.com/DATA-DOG/go-sqlmock) database for tests.
  It ignores the identifier. A custom connect function has the same
  signature, receives the identifier, and can use it to choose a shard.
- **`debug`** set to true prints each request, and then a line every 2
  seconds while the request is open, to standard output.

If a connection fails, the store tries again every 2 seconds for up to half
of `UnlockTimeout`, or for 1 minute when there is no `UnlockTimeout`, and
prints each error to standard output. It then returns the last connect
error to every waiting request, and the next request starts afresh.

### Getting a connection

Each function takes the identifier, a context and a tag, which names the
request in debug output. Each returns a cancel function, which must be
called to release the connection, and the connection.

| Function | Returns | Acts as |
| --- | --- | --- |
| `ReadGetDB` | the shared `*sql.DB` | `RLock` |
| `ReadGetDBx` | the shared `*sqlx.DB` | `RLock` |
| `RWGetDB` | the shared `*sql.DB` | `Lock` |
| `RWGetDBx` | the shared `*sqlx.DB` | `Lock` |
| `RWGetDBWithTimeout` | a new `*sql.DB` with the given statement timeout | `Lock` |
| `RWGetDBxWithTimeout` | a new `*sqlx.DB` with the given statement timeout | `Lock` |

The connection that `RWGetDBWithTimeout` and `RWGetDBxWithTimeout` open
belongs to that request alone, and its cancel function closes it after it
releases the lock. The caller must not use it after it calls cancel.

## Testing

Run every test, including the examples, with the following command. It
takes about 28 seconds, because the tests wait for connection retries.

    go test ./...

Run them with the race detector with the following command.

    go test -race ./...

The tests use the `mock` driver and need no database. The tests of the
statement timeout in `timeout_test.go` register a driver that records the
statements of each connection under the names `postgres` and `mysql`, so
they check the `SET` statements without a database server.

## Limitations

- **The hold limit does not tell the holder.** A lock held for longer than
  `HoldTimeout`, 30 minutes by default, is released and the release is
  logged, but the holder can still use the connection. Work that may take
  longer must use a store with a longer limit.
- **The cancel function must be called.** Until it is called, until the
  context of the request ends, or until the hold limit runs out, every
  writer of that identifier waits, and the connection stays open.
- **Locks are not re-entrant.** A goroutine that holds the connection of an
  identifier and asks for it again as a writer waits until its wait for
  access runs out, as it would deadlock with a `sync.RWMutex`.
- **Locks apply to one identifier.** Requests for different identifiers run
  at the same time, each on its own connection, even when the connections
  lead to the same SQLite file.
- **A connection serves only one burst of requests.** The connection of an
  identifier is closed as soon as no request for it remains, and the next
  request opens a new one.
- **A statement timeout needs a known driver name.** A store with a
  statement timeout is refused for any driver name other than `postgres`
  and `mysql`, even when a custom connect function would support it.
- **The library prints to standard output.** Connection errors are always
  printed, and requests are printed when `debug` is true.

## Licence

The library is released under the MIT licence. The terms are in
[LICENSE](LICENSE).
