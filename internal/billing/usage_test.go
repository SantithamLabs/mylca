package billing

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestCheckThresholdsAndCreditsIgnored(t *testing.T) {
	now := time.Date(2026, time.December, 15, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name      string
		threshold int64
		body      string
		wantAdmit bool
		wantCause string
		wantUsage *int64
	}{
		{
			name:      "zero usage admitted with default threshold",
			body:      `{"organization":"my-org","period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":0}}`,
			wantAdmit: true,
			wantCause: ReasonOK,
			wantUsage: int64Ptr(0),
		},
		{
			name:      "negative usage blocked",
			body:      `{"organization":"my-org","period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":-1}}`,
			wantAdmit: false,
			wantCause: ReasonBillingInvalid,
		},
		{
			name:      "1799 cents admitted at default 1800 threshold",
			body:      `{"organization":"my-org","period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":1799}}`,
			wantAdmit: true,
			wantCause: ReasonOK,
			wantUsage: int64Ptr(1799),
		},
		{
			name:      "1800 cents blocked at default threshold even with large credits",
			body:      `{"organization":"my-org","credits_cents":50000,"net_usage_cents":0,"period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":1800,"post_credit_usage_cents":0}}`,
			wantAdmit: false,
			wantCause: ReasonBudgetReached,
			wantUsage: int64Ptr(1800),
		},
		{
			name:      "threshold override admits 1800 when threshold is 2500",
			threshold: 2500,
			body:      `{"organization":"my-org","period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":1800}}`,
			wantAdmit: true,
			wantCause: ReasonOK,
			wantUsage: int64Ptr(1800),
		},
		{
			name:      "threshold override blocks at 2500",
			threshold: 2500,
			body:      `{"organization":"my-org","period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":2500}}`,
			wantAdmit: false,
			wantCause: ReasonBudgetReached,
			wantUsage: int64Ptr(2500),
		},
		{
			name:      "wrong organization blocked",
			body:      `{"organization":"other-org","period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":10}}`,
			wantAdmit: false,
			wantCause: ReasonOrganizationMismatch,
		},
		{
			name:      "missing usage_cents blocked",
			body:      `{"organization":"my-org","period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z"}}`,
			wantAdmit: false,
			wantCause: ReasonBillingInvalid,
		},
		{
			name:      "null usage_cents blocked",
			body:      `{"organization":"my-org","period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":null}}`,
			wantAdmit: false,
			wantCause: ReasonBillingInvalid,
		},
		{
			name:      "float usage_cents blocked",
			body:      `{"organization":"my-org","period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":100.5}}`,
			wantAdmit: false,
			wantCause: ReasonBillingInvalid,
		},
		{
			name:      "string usage_cents blocked",
			body:      `{"organization":"my-org","period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":"100"}}`,
			wantAdmit: false,
			wantCause: ReasonBillingInvalid,
		},
		{
			name:      "malformed JSON blocked",
			body:      `{"organization":"my-org",`,
			wantAdmit: false,
			wantCause: ReasonBillingInvalid,
		},
		{
			name:      "trailing JSON blocked",
			body:      `{"organization":"my-org","period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":10}}{}`,
			wantAdmit: false,
			wantCause: ReasonBillingInvalid,
		},
		{
			name:      "empty or reversed period blocked",
			body:      `{"organization":"my-org","period":{"start":"2027-01-01T00:00:00Z","end":"2026-12-01T00:00:00Z","usage_cents":10}}`,
			wantAdmit: false,
			wantCause: ReasonInvalidPeriod,
		},
		{
			name:      "future period blocked",
			body:      `{"organization":"my-org","period":{"start":"2026-12-20T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":10}}`,
			wantAdmit: false,
			wantCause: ReasonInvalidPeriod,
		},
		{
			name:      "expired period blocked",
			body:      `{"organization":"my-org","period":{"start":"2026-11-01T00:00:00Z","end":"2026-12-01T00:00:00Z","usage_cents":10}}`,
			wantAdmit: false,
			wantCause: ReasonInvalidPeriod,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			adapter := New(Options{
				Organization:   "my-org",
				ThresholdCents: tc.threshold,
				Now:            func() time.Time { return now },
				Source: SourceFunc(func(context.Context) ([]byte, error) {
					return []byte(tc.body), nil
				}),
			})
			dec := adapter.Check(t.Context())
			if dec.Admitted != tc.wantAdmit || dec.Reason != tc.wantCause {
				t.Fatalf("Check = %+v, want admitted=%v reason=%q", dec, tc.wantAdmit, tc.wantCause)
			}
			if tc.wantUsage == nil && dec.Observation.UsageCents != nil {
				t.Fatalf("unexpected usage observation = %d", *dec.Observation.UsageCents)
			}
			if tc.wantUsage != nil && (dec.Observation.UsageCents == nil || *dec.Observation.UsageCents != *tc.wantUsage) {
				t.Fatalf("usage observation = %v, want %d", dec.Observation.UsageCents, *tc.wantUsage)
			}
		})
	}
}

func TestPeriodRolloverBoundaries(t *testing.T) {
	decStart := time.Date(2026, time.December, 1, 0, 0, 0, 0, time.UTC)
	janStart := time.Date(2027, time.January, 1, 0, 0, 0, 0, time.UTC)

	currentTime := decStart
	payload := `{"organization":"my-org","period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":1799}}`

	adapter := New(Options{
		Organization: "my-org",
		Now:          func() time.Time { return currentTime },
		Source: SourceFunc(func(context.Context) ([]byte, error) {
			return []byte(payload), nil
		}),
	})

	// Exact start boundary: start <= now < end is admitted.
	if dec := adapter.Check(t.Context()); !dec.Admitted {
		t.Fatalf("exact period start should be admitted, got %+v", dec)
	}

	// Hit threshold before rollover.
	payload = `{"organization":"my-org","period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":1800}}`
	if dec := adapter.Check(t.Context()); dec.Admitted || dec.Reason != ReasonBudgetReached {
		t.Fatalf("at threshold should block, got %+v", dec)
	}

	// Exact end boundary (now == period.end) while billing API still returns December: must block.
	currentTime = janStart
	payload = `{"organization":"my-org","period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":50}}`
	if dec := adapter.Check(t.Context()); dec.Admitted || dec.Reason != ReasonInvalidPeriod {
		t.Fatalf("expired period at rollover boundary should block, got %+v", dec)
	}

	// Billing API rolls over to January period: admitted again.
	payload = `{"organization":"my-org","period":{"start":"2027-01-01T00:00:00Z","end":"2027-02-01T00:00:00Z","usage_cents":0}}`
	if dec := adapter.Check(t.Context()); !dec.Admitted || dec.Reason != ReasonOK {
		t.Fatalf("new period after rollover should admit, got %+v", dec)
	}
}

func TestFailedReadAfterSuccessfulReadNeverFallsBack(t *testing.T) {
	now := time.Date(2026, time.December, 15, 12, 0, 0, 0, time.UTC)
	var calls atomic.Int32
	adapter := New(Options{
		Organization: "my-org",
		Now:          func() time.Time { return now },
		Source: SourceFunc(func(context.Context) ([]byte, error) {
			if calls.Add(1) == 1 {
				return []byte(`{"organization":"my-org","period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":100}}`), nil
			}
			return nil, errors.New("upstream unavailable")
		}),
	})

	first := adapter.Check(t.Context())
	if !first.Admitted || first.Observation.UsageCents == nil || *first.Observation.UsageCents != 100 {
		t.Fatalf("first Check = %+v, want admitted usage 100", first)
	}

	second := adapter.Check(t.Context())
	if second.Admitted || second.Reason != ReasonBillingUnavailable || !second.Transient || second.Observation.UsageCents != nil {
		t.Fatalf("second Check = %+v, want fail-closed unavailable without stale usage", second)
	}
	if calls.Load() != 2 {
		t.Fatalf("source calls = %d, want 2 fresh reads", calls.Load())
	}
}

func TestHTTPSourceTimeoutAndAuth(t *testing.T) {
	now := time.Date(2026, time.December, 15, 12, 0, 0, 0, time.UTC)
	var authHeader string
	var method string
	blockCh := make(chan struct{})
	var shouldBlock atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method = r.Method
		authHeader = r.Header.Get("Authorization")
		if shouldBlock.Load() {
			select {
			case <-blockCh:
			case <-r.Context().Done():
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"organization":"my-org","period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":420}}`))
	}))
	t.Cleanup(func() {
		close(blockCh)
		srv.Close()
	})

	src, err := NewHTTPSource(srv.URL+"/usage", "scoped-billing-token", srv.Client().Transport)
	if err != nil {
		t.Fatal(err)
	}
	adapter := New(Options{
		Organization: "my-org",
		Timeout:      40 * time.Millisecond,
		Source:       src,
		Now:          func() time.Time { return now },
	})

	dec := adapter.Check(t.Context())
	if !dec.Admitted || method != http.MethodGet || authHeader != "Bearer scoped-billing-token" {
		t.Fatalf("HTTP Check = %+v, method=%q auth=%q", dec, method, authHeader)
	}

	shouldBlock.Store(true)
	timedOut := adapter.Check(t.Context())
	if timedOut.Admitted || timedOut.Reason != ReasonBillingUnavailable || !timedOut.Transient {
		t.Fatalf("timed out Check = %+v, want unavailable", timedOut)
	}
}

func TestHTTPSourceRejectsRedirectAndBadURL(t *testing.T) {
	if _, err := NewHTTPSource("ftp://example.com/usage", "", nil); err == nil {
		t.Fatal("expected invalid scheme error")
	}
	if _, err := NewHTTPSource("https://user:pass@example.com/usage", "", nil); err == nil {
		t.Fatal("expected userinfo URL error")
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/other", http.StatusFound)
	}))
	t.Cleanup(srv.Close)

	src, err := NewHTTPSource(srv.URL+"/usage", "token", srv.Client().Transport)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := src.FetchUsage(t.Context()); err == nil {
		t.Fatal("expected redirect rejection")
	}
}

func int64Ptr(v int64) *int64 { return &v }
