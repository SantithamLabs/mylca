//go:build integration

package billing

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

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
