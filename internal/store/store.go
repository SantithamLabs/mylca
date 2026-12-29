// Package store manages the orchestrator's durable SQLite state.
package store

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	_ "modernc.org/sqlite"
)

//go:embed schema.sql
var schema string

type Store struct {
	db            *sql.DB
	schedulerLock string
}

// Open initializes the database at path. The parent directory must exist.
func Open(ctx context.Context, path string) (*Store, error) {
	if path == "" {
		return nil, errors.New("state database path is required")
	}
	file, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve state database path: %w", err)
	}

	// The driver applies these settings to every new connection in the pool.
	dsn := url.URL{
		Scheme:   "file",
		Path:     filepath.ToSlash(file),
		RawQuery: "_busy_timeout=5000&_foreign_keys=on",
	}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, fmt.Errorf("open state database: %w", err)
	}
	if err := initialize(ctx, db); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: db, schedulerLock: file + ".scheduler.lock"}, nil
}

func (s *Store) Close() error {
	return s.db.Close()
}

type sqlExecutor interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Tx groups store operations in a single SQLite transaction.
type Tx struct {
	sql sqlExecutor
}

// WithTx commits only when fn succeeds. Keep external calls outside fn.
func (s *Store) WithTx(ctx context.Context, fn func(*Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin store transaction: %w", err)
	}
	defer tx.Rollback()
	if err := fn(&Tx{sql: tx}); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit store transaction: %w", err)
	}
	return nil
}

// WithWriteTx acquires a SQLite RESERVED write lock immediately via BEGIN
// IMMEDIATE so competing write transactions serialize cleanly under busy_timeout
// instead of failing on read-to-write lock upgrades.
func (s *Store) WithWriteTx(ctx context.Context, fn func(*Tx) error) error {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquire store connection: %w", err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return fmt.Errorf("begin immediate store transaction: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
		}
	}()
	if err := fn(&Tx{sql: conn}); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return fmt.Errorf("commit immediate store transaction: %w", err)
	}
	committed = true
	return nil
}

func initialize(ctx context.Context, db *sql.DB) error {
	// WAL is persistent for the database and must be set outside a transaction.
	var journalMode string
	if err := db.QueryRowContext(ctx, "PRAGMA journal_mode = WAL").Scan(&journalMode); err != nil {
		return fmt.Errorf("enable WAL for state database: %w", err)
	}
	if journalMode != "wal" {
		return fmt.Errorf("enable WAL for state database: got journal mode %q", journalMode)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin state schema initialization: %w", err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, schema); err != nil {
		return fmt.Errorf("initialize state schema: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit state schema: %w", err)
	}
	return nil
}

// newID generates the text primary key for a task or turn. Inbox rows use the delivery ID.
func newID() (string, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", err
	}
	return id.String(), nil
}

// timestamp uses fixed-width fractional seconds so SQLite text order is chronological.
func timestamp(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000000000Z")
}
