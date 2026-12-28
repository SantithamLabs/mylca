package store

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestRecordFormats(t *testing.T) {
	first, second := testID(t), testID(t)
	if first == second {
		t.Error("task and turn ID generator returned the same value twice")
	}
	for _, id := range []string{first, second} {
		parsed, err := uuid.Parse(id)
		if err != nil || parsed.Version() != 7 || parsed.Variant() != uuid.RFC4122 || parsed.String() != id {
			t.Errorf("%q is not a canonical UUIDv7", id)
		}
	}

	local := time.Date(2026, time.December, 1, 23, 59, 59, 0, time.FixedZone("test", -8*60*60))
	earlier, later := timestamp(local), timestamp(local.Add(time.Nanosecond))
	if earlier != "2026-12-02T07:59:59.000000000Z" || later != "2026-12-02T07:59:59.000000001Z" || earlier >= later {
		t.Errorf("timestamps should be fixed-width UTC in time order, got %q and %q", earlier, later)
	}
}

func testID(t *testing.T) string {
	t.Helper()
	id, err := newID()
	if err != nil {
		t.Fatal(err)
	}
	return id
}
