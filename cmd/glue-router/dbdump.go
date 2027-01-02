package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/store"
)

// runDBDump implements `glue-router dbdump`. It runs on the orchestrator beside
// the live database, so `mylca status` can read a consistent snapshot over a
// remote exec instead of copying SQLite files whose -wal it cannot see. It
// opens the database read-only and never initializes the schema.
func runDBDump(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("glue-router dbdump", flag.ContinueOnError)
	fs.SetOutput(out)
	db := fs.String("db", defaultDumpDBPath(), "state database path")
	limit := fs.Int("limit", 10, "number of recent turns to include")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %s", strings.Join(fs.Args(), " "))
	}

	conn, err := store.OpenReadOnly(ctx, *db)
	if err != nil {
		return err
	}
	defer conn.Close()
	report, err := store.CollectReport(ctx, conn, *limit)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(out)
	encoder.SetEscapeHTML(false)
	return encoder.Encode(report)
}

func defaultDumpDBPath() string {
	if path := strings.TrimSpace(os.Getenv("STATE_DB_PATH")); path != "" {
		return path
	}
	return config.DefaultStateDBPath
}
