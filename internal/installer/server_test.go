package installer

import (
	"context"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestSecurityMiddlewareHostOriginAndCSRF(t *testing.T) {
	srv, err := NewServer(Options{
		Port:      8090,
		CSRFToken: "test-csrf-token",
		RegisterRoutes: func(mux *http.ServeMux, _ *Server) {
			mux.HandleFunc("POST /api/mutate", func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusAccepted)
			})
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	tests := []struct {
		name        string
		method      string
		target      string
		host        string
		origin      string
		csrfHeader  string
		formBody    string
		contentType string
		wantStatus  int
	}{
		{
			name:       "rejects non-loopback Host on GET",
			method:     http.MethodGet,
			target:     "/healthz",
			host:       "evil.example.com:8090",
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "rejects wrong port Host on GET",
			method:     http.MethodGet,
			target:     "/healthz",
			host:       "127.0.0.1:9999",
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "rejects POST without Origin",
			method:     http.MethodPost,
			target:     "/api/mutate",
			host:       "127.0.0.1:8090",
			csrfHeader: "test-csrf-token",
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "rejects POST with external Origin",
			method:     http.MethodPost,
			target:     "/api/mutate",
			host:       "127.0.0.1:8090",
			origin:     "https://evil.example.com",
			csrfHeader: "test-csrf-token",
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "rejects POST with wrong Origin port",
			method:     http.MethodPost,
			target:     "/api/mutate",
			host:       "127.0.0.1:8090",
			origin:     "http://127.0.0.1:8091",
			csrfHeader: "test-csrf-token",
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "rejects POST without CSRF token",
			method:     http.MethodPost,
			target:     "/api/mutate",
			host:       "127.0.0.1:8090",
			origin:     "http://127.0.0.1:8090",
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "rejects POST with wrong CSRF token",
			method:     http.MethodPost,
			target:     "/api/mutate",
			host:       "127.0.0.1:8090",
			origin:     "http://127.0.0.1:8090",
			csrfHeader: "wrong-token",
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "accepts POST with loopback Host, Origin and CSRF header",
			method:     http.MethodPost,
			target:     "/api/mutate",
			host:       "127.0.0.1:8090",
			origin:     "http://127.0.0.1:8090",
			csrfHeader: "test-csrf-token",
			wantStatus: http.StatusAccepted,
		},
		{
			name:        "accepts POST with localhost Origin and form CSRF field",
			method:      http.MethodPost,
			target:      "/api/mutate",
			host:        "localhost:8090",
			origin:      "http://localhost:8090",
			formBody:    url.Values{"csrf_token": {"test-csrf-token"}}.Encode(),
			contentType: "application/x-www-form-urlencoded",
			wantStatus:  http.StatusAccepted,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var body io.Reader
			if tc.formBody != "" {
				body = strings.NewReader(tc.formBody)
			}
			req := httptest.NewRequest(tc.method, tc.target, body)
			req.Host = tc.host
			if tc.origin != "" {
				req.Header.Set("Origin", tc.origin)
			}
			if tc.csrfHeader != "" {
				req.Header.Set(csrfHeaderName, tc.csrfHeader)
			}
			if tc.contentType != "" {
				req.Header.Set("Content-Type", tc.contentType)
			}
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body: %q)", rec.Code, tc.wantStatus, rec.Body.String())
			}
		})
	}
}

func TestShutdownReportsActiveStepOnTimeout(t *testing.T) {
	srv, err := NewServer(Options{Port: 0, Logger: log.New(io.Discard, "", 0)})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Lifecycle().StartRun("checkpoint-worker-template"); err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	defer srv.Lifecycle().FinishRun()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err = srv.Shutdown(ctx)
	if err == nil || !strings.Contains(err.Error(), "checkpoint-worker-template") {
		t.Fatalf("expected timeout error mentioning active step, got %v", err)
	}
}

func TestNewServerRejectsInvalidPort(t *testing.T) {
	for _, port := range []int{-1, 65536} {
		if _, err := NewServer(Options{Port: port}); err == nil {
			t.Errorf("NewServer(Port=%d) succeeded, want error", port)
		}
	}
}
