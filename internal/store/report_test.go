package store

import (
	"database/sql"
	"testing"
)

func TestCollectReportRejectsNonPositiveLimit(t *testing.T) {
	conn, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := CollectReport(t.Context(), conn, 0); err == nil || err.Error() != "recent turn limit must be positive" {
		t.Fatalf("CollectReport with zero limit: %v", err)
	}
}
