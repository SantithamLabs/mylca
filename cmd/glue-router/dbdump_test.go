//go:build integration

package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/dkh/mylca/internal/store"
)

func TestRunDBDumpEmitsReportJSON(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	state, err := store.Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	state.Close()

	var out bytes.Buffer
	if err := runDBDump(t.Context(), []string{"--db", path, "--limit", "4"}, &out); err != nil {
		t.Fatal(err)
	}
	var report store.Report
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatalf("dbdump did not emit JSON: %v\n%s", err, out.String())
	}
	if report.TasksTotal != 0 || report.TurnsTotal != 0 {
		t.Fatalf("unexpected totals from an empty database: %+v", report)
	}
	if report.TasksByState == nil || report.TurnsByStatus == nil {
		t.Fatalf("dbdump omitted its breakdown objects: %s", out.String())
	}
}

func TestRunDBDumpReadsStateDBPathEnv(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	state, err := store.Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	state.Close()

	t.Setenv("STATE_DB_PATH", path)
	var out bytes.Buffer
	if err := runDBDump(t.Context(), nil, &out); err != nil {
		t.Fatal(err)
	}
	if !json.Valid(out.Bytes()) {
		t.Fatalf("dbdump did not emit JSON: %s", out.String())
	}
}

func TestRunDBDumpRejectsBadInput(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	state, err := store.Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	state.Close()

	var out bytes.Buffer
	if err := runDBDump(t.Context(), []string{"--db", path, "--limit", "0"}, &out); err == nil {
		t.Fatal("accepted a non-positive limit")
	}
	if err := runDBDump(t.Context(), []string{"extra"}, &out); err == nil {
		t.Fatal("accepted an unexpected argument")
	}
	missing := filepath.Join(t.TempDir(), "absent.db")
	if err := runDBDump(t.Context(), []string{"--db", missing}, &out); err == nil {
		t.Fatal("opened a missing database")
	}
	if _, err := os.Stat(missing); !os.IsNotExist(err) {
		t.Fatal("dbdump created a database instead of failing")
	}
}
