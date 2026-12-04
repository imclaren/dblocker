package dblocker

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/jmoiron/sqlx"
)

// Store is the dblocker store
type Store struct {
	sync.Mutex

	Ctx context.Context

	m             map[interface{}]*Group
	connectDBFunc func(ctx context.Context, id interface{}, driverName, dataSourceName string, statementTimeout *time.Duration) (db *sqlx.DB, err error)

	DriverName     string
	DataSourceName string
	// UnlockTimeout limits how long a request waits for the lock. Nil
	// means no limit.
	UnlockTimeout *time.Duration
	// HoldTimeout limits how long a lock is held after it is granted, so
	// that a caller that never calls its cancel function cannot stop every
	// later request. When it runs out, the lock is released and the release
	// is logged; the holder is not told, so it should be far longer than any
	// legitimate hold. Nil means no limit.
	HoldTimeout      *time.Duration
	StatementTimeout *time.Duration
	debug            bool
}

// DefaultHoldTimeout is the hold limit of a store made with a limit on the
// wait for the lock.
const DefaultHoldTimeout = 30 * time.Minute

// Request is a database access request
type Request struct {
	ctx context.Context
}

// New creates a new dblocker Store
// using the default connectDBFunc;
// with a default unlockTimeout for waiting for access to the database of 2 minutes, and
// with a default statemenTimeout for database sessions of 4 minutes (where the database supports statement timeouts)
func New(
	ctx context.Context,
	driverName string,
	dataSourceName string,
	debug bool,
) (s *Store, err error) {

	// Use default connectDBFunc
	connectDBFunc := DefaultConnectDBFunc

	// Default timeout for waiting for access to the database
	unlockTimeout := 2 * time.Minute
	defaultStatementTimeout := 4 * time.Minute

	// Default statement timeout for database sessions
	var statementTimeout *time.Duration
	switch driverName {
	case "postgres":
		statementTimeout = &defaultStatementTimeout
	case "mysql":
		statementTimeout = &defaultStatementTimeout
	default:
	}

	return NewWithConnectDBFuncAndTimeouts(ctx, connectDBFunc, driverName, dataSourceName, &unlockTimeout, statementTimeout, debug)
}

// NewWithUnlockAndStatementTimeouts creates a new dblocker Store
// using the default connectDBFunc;
// with an unlockTimeout for waiting for access to the database; and
// with a statemenTimeout for database sessions (returns an error if not nil and the database does not support statement timeouts).
func NewWithUnlockAndStatementTimeouts(
	ctx context.Context,
	driverName string,
	dataSourceName string,
	unlockTimeout *time.Duration,
	statementTimeout *time.Duration,
	debug bool,
) (s *Store, err error) {

	// Use default connectDBFunc
	connectDBFunc := DefaultConnectDBFunc

	return NewWithConnectDBFuncAndTimeouts(ctx, connectDBFunc, driverName, dataSourceName, unlockTimeout, statementTimeout, debug)
}

// NewWithConnectDBFuncAndTimeouts creates a new dblocker Store
// with a custom connectDBFunc (which can be used for database types not in the DefaultConnectDBFunc (i.e. sqlite, postgres, and mysql) and/or to shard requests by id for example);
// with an unlockTimeout for waiting for access to the database; and
// with a statemenTimeout for database sessions (returns an error if not nil and the database does not support statement timeouts).
func NewWithConnectDBFuncAndTimeouts(
	ctx context.Context,
	connectDBFunc func(ctx context.Context, id interface{}, driverName, dataSourceName string, statementTimeout *time.Duration) (db *sqlx.DB, err error),
	driverName string,
	dataSourceName string,
	unlockTimeout *time.Duration,
	statementTimeout *time.Duration,
	debug bool,
) (s *Store, err error) {

	// Return an error if statementTimeout is not nil and the database does not support statement timeouts
	if statementTimeout != nil {
		switch driverName {
		case "mock":
			return nil, fmt.Errorf("connectDB error: statementTimeout for database type not implemented: %s", driverName)
		case "sqlite3":
			return nil, fmt.Errorf("connectDB error: statementTimeout for database type not implemented: %s", driverName)
		case "postgres":
		case "mysql":
		default:
			return nil, fmt.Errorf("connectDB error: database type not implemented: %s", driverName)
		}
	}

	// A store with a limit on the wait also has a limit on the hold. A
	// store with no limits keeps none.
	var holdTimeout *time.Duration
	if unlockTimeout != nil {
		d := DefaultHoldTimeout
		holdTimeout = &d
	}

	return &Store{
		Ctx:              ctx,
		m:                make(map[interface{}]*Group),
		connectDBFunc:    connectDBFunc,
		DriverName:       driverName,
		DataSourceName:   dataSourceName,
		UnlockTimeout:    unlockTimeout,
		HoldTimeout:      holdTimeout,
		StatementTimeout: statementTimeout,
		debug:            debug,
	}, nil
}

// RWGetDB returns a shared copy of a database session (*sql.DB) for the specified id.
// RWGetDB acts like Lock() for a RWMutex for the specified id.
// All other RWGetDB, RWGetDBWithTimeout, and ReadDB function calls will wait for access to the database for the specified id until the returned cancel() function is called.
func (s *Store) RWGetDB(id interface{}, ctx context.Context, tag string) (cancel context.CancelFunc, db *sql.DB, err error) {
	cancel, sqlxDB, err := s.waitGetDB(id, "rw", ctx, tag, nil)
	if err != nil {
		return cancel, nil, err
	}
	return cancel, sqlxDB.DB, err
}

// RWGetDB returns a shared copy of a database session (*sqlx.DB) for the specified id.
// github.com/jmoiron/sqlx is a library which provides a set of extensions on go's standard database/sql library.
// RWGetDB acts like Lock() for a RWMutex for the specified id.
// All other RWGetDB, RWGetDBWithTimeout, and ReadDB function calls will wait for access to the database for the specified id until the returned cancel() function is called.
func (s *Store) RWGetDBx(id interface{}, ctx context.Context, tag string) (cancel context.CancelFunc, db *sqlx.DB, err error) {
	return s.waitGetDB(id, "rw", ctx, tag, nil)
}

// RWGetDBWithTimeout returns a new database session (*sql.DB) for the specified id with a custom session timeout.
// RWGetDBWithTimeout acts like Lock() for a RWMutex for the specified id.
// All other RWGetDB, RWGetDBWithTimeout, and ReadDB function calls will wait for access to the database for the specified id until the returned cancel() function is called.
// The returned cancel() function also closes the new database session.
func (s *Store) RWGetDBWithTimeout(id interface{}, ctx context.Context, tag string, statementTimeout *time.Duration) (cancel context.CancelFunc, db *sql.DB, err error) {
	cancel, sqlxDB, err := s.waitGetDB(id, "rwseparate", ctx, tag, statementTimeout)
	if err != nil {
		return cancel, nil, err
	}
	return cancel, sqlxDB.DB, err
}

// RWGetDBWithTimeout returns a new database session (*sqlx.DB) for the specified id with a custom session timeout.
// github.com/jmoiron/sqlx is a library which provides a set of extensions on go's standard database/sql library.
// RWGetDBWithTimeout acts like Lock() for a RWMutex for the specified id.
// All other RWGetDB, RWGetDBWithTimeout, and ReadDB function calls will wait for access to the database for the specified id until the returned cancel() function is called.
// The returned cancel() function also closes the new database session.
func (s *Store) RWGetDBxWithTimeout(id interface{}, ctx context.Context, tag string, statementTimeout *time.Duration) (cancel context.CancelFunc, db *sqlx.DB, err error) {
	return s.waitGetDB(id, "rwseparate", ctx, tag, statementTimeout)
}

// ReadDB returns a shared copy of a database session (*sql.DB) for the specified id.
// ReadDB acts like RLock() for a RWMutex for the specified id.
// Multiple ReadDB function calls can access the shared database at the same time.
// All RWGetDB and RWGetDBWithTimeout function calls will wait for access to the database for the specified id until the returned cancel() function is called.
func (s *Store) ReadGetDB(id interface{}, ctx context.Context, tag string) (cancel context.CancelFunc, db *sql.DB, err error) {
	cancel, sqlxDB, err := s.waitGetDB(id, "read", ctx, tag, nil)
	if err != nil {
		return cancel, nil, err
	}
	return cancel, sqlxDB.DB, err
}

// ReadDB returns a shared copy of a database session (*sqlx.DB) for the specified id.
// github.com/jmoiron/sqlx is a library which provides a set of extensions on go's standard database/sql library.
// ReadDB acts like RLock() for a RWMutex for the specified id.
// Multiple ReadDB function calls can access the shared database at the same time.
// All RWGetDB and RWGetDBWithTimeout function calls will wait for access to the database for the specified id until the returned cancel() function is called.
func (s *Store) ReadGetDBx(id interface{}, ctx context.Context, tag string) (cancel context.CancelFunc, db *sqlx.DB, err error) {
	return s.waitGetDB(id, "read", ctx, tag, nil)
}

func (s *Store) waitGetDB(id interface{}, accessType string, parentCtx context.Context, tag string, statementTimeout *time.Duration) (cancel context.CancelFunc, db *sqlx.DB, err error) {

	// Check accessType
	switch accessType {
	case "rw", "rwseparate", "read":
	default:
		return nil, nil, fmt.Errorf("unknown access type error: %s", accessType)
	}

	// Two contexts. waitCtx limits the wait for the lock to UnlockTimeout.
	// lockCtx is the lock's lifetime: the group holds the lock until it
	// ends, which is when the caller calls cancel, when parentCtx or the
	// store's context ends, or when HoldTimeout runs out after the lock is
	// granted. The time spent waiting therefore never shortens the hold,
	// and a lock in use is never taken from its holder by the wait's limit.
	var waitCtx context.Context
	var cancelWait context.CancelFunc
	if s.UnlockTimeout == nil {
		waitCtx, cancelWait = context.WithCancel(parentCtx)
	} else {
		waitCtx, cancelWait = context.WithTimeout(parentCtx, *s.UnlockTimeout)
	}
	lockCtx, cancelLock := context.WithCancel(parentCtx)
	var holdTimer *time.Timer
	var holdMu sync.Mutex
	cancel = func() {
		holdMu.Lock()
		if holdTimer != nil {
			holdTimer.Stop()
		}
		holdMu.Unlock()
		cancelLock()
		cancelWait()
	}

	// Release the lock when the store's context ends.
	go func() {
		if s.debug {
			fmt.Println(fmt.Sprintf("dblocker: %s", accessType), tag)
			tickerCancel := s.ticker(lockCtx, tag)
			defer tickerCancel()
		}

		select {
		case <-s.Ctx.Done():
			cancelLock()
		case <-lockCtx.Done():
		}
	}()

	// fail releases the lock, if it was granted, and returns err.
	fail := func(err error) (context.CancelFunc, *sqlx.DB, error) {
		cancel()
		return nil, nil, err
	}

	// Add new Group to the Store map if required
	s.Lock()
	g, ok := s.m[id]
	if !ok {
		s.m[id] = &Group{
			requestCount:  0,
			rwRequestCh:   make(chan Request),
			readRequestCh: make(chan Request),
			dbCh:          make(chan *sqlx.DB),
		}
		g = s.m[id]
		go s.startGroup(id, g)
	}

	// Increment request count
	s.m[id].requestCount++
	s.Unlock()

	// Decrement request count when this function returns
	defer func() {
		s.Lock()
		s.m[id].requestCount--
		s.Unlock()
	}()

	// Send request and wait. The group accepts a request only when it can
	// grant the lock, and holds the lock from then until lockCtx ends.
	requestCh := g.readRequestCh
	if accessType != "read" {
		requestCh = g.rwRequestCh
	}
	select {
	case requestCh <- Request{ctx: lockCtx}:
	case <-s.Ctx.Done():
		return fail(s.Ctx.Err())
	case <-waitCtx.Done():
		return fail(waitCtx.Err())
	}

	// Get database
	switch accessType {
	case "rwseparate":

		// Get new database connection (immediately)
		db, err = s.connectDBFunc(waitCtx, id, s.DriverName, s.DataSourceName, statementTimeout)
		if err != nil {
			return fail(err)
		}

		// The connection belongs to this request alone, so the caller's
		// cancel function closes it after it releases the lock.
		separateDB := db
		var closeOnce sync.Once
		releaseLock := cancel
		cancel = func() {
			releaseLock()
			closeOnce.Do(func() { separateDB.Close() })
		}
	case "rw", "read":

		// Get shared database connection (wait)
		select {
		case db = <-g.dbCh:
		case <-s.Ctx.Done():
			return fail(s.Ctx.Err())
		case <-waitCtx.Done():
			return fail(waitCtx.Err())
		}

		// A nil db means the group's database connect failed (see
		// drainFailedGroup) — return the real connect error.
		// Reading g.connectErr without the store lock is safe: it is
		// written once before any nil db is sent on g.dbCh, so the
		// channel receive above orders the read after the write.
		if db == nil {
			return fail(fmt.Errorf("dblocker connect error: %w", g.connectErr))
		}
	}

	// The lock is granted. The wait's limit no longer applies, and the hold
	// limit starts.
	cancelWait()
	if s.HoldTimeout != nil {
		limit := *s.HoldTimeout
		holdMu.Lock()
		holdTimer = time.AfterFunc(limit, func() {
			log.Printf("dblocker: the %s lock on %v (%s) was held for longer than %v, so it was released.", accessType, id, tag, limit)
			cancelLock()
		})
		holdMu.Unlock()
	}

	// Return cancelFunc and database
	return cancel, db, nil
}
