package mysql

import (
	"database/sql"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

// Pool defaults. database/sql allows unlimited open connections and keeps two
// idle, which is wrong for a long-running process: a burst of concurrent
// requests opens connections MySQL then has to track, and a server-side
// wait_timeout closes idle ones that the pool hands out again as stale. The
// lifetime below is well under the usual wait_timeout so connections are
// retired before the server drops them.
const (
	DefaultMaxOpenConns    = 25
	DefaultMaxIdleConns    = 5
	DefaultConnMaxLifetime = 5 * time.Minute
	DefaultConnMaxIdleTime = time.Minute
)

// TunePool applies the pool defaults to db. Callers that need different limits
// can override them afterwards.
func TunePool(db *sql.DB) {
	if db == nil {
		return
	}
	db.SetMaxOpenConns(DefaultMaxOpenConns)
	db.SetMaxIdleConns(DefaultMaxIdleConns)
	db.SetConnMaxLifetime(DefaultConnMaxLifetime)
	db.SetConnMaxIdleTime(DefaultConnMaxIdleTime)
}

func Open(dsn, table string, ttl time.Duration) (*Coordinator, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	TunePool(db)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return NewCoordinator(db, table, ttl), nil
}
