package installer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestServerLoopbackBindingAndEmbeddedAssets(t *testing.T) {
	srv, err := NewServer(Options{Port: 0})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	baseURL, err := srv.Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	if !strings.HasPrefix(baseURL, "http://127.0.0.1:") {
		t.Fatalf("expected 127.0.0.1 URL, got %q", baseURL)
	}

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve()
	}()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		<-serveDone
	})

	client := &http.Client{Timeout: 2 * time.Second}

	// Index HTML
	resp, err := client.Get(baseURL + "/")
	if err != nil {
		t.Fatalf("GET /: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read index body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET / status = %d, want 200", resp.StatusCode)
	}
	html := string(body)
	for _, want := range []string{
		"Authentication",
		"Configuration",
		"Preflight Review",
		"Installation Progress",
		"Verification Summary",
		`name="csrf-token" content="` + srv.CSRFToken() + `"`,
		`/static/styles.css`,
		`/static/app.js`,
	} {
		if !strings.Contains(html, want) {
			t.Errorf("index HTML missing %q", want)
		}
	}
	if strings.Contains(html, "http://") || strings.Contains(html, "https://") {
		t.Errorf("index HTML should not reference external CDNs or remote URLs")
	}

	// Static CSS & JS
	for _, asset := range []struct {
		path    string
		snippet string
	}{
		{"/static/styles.css", ".app-shell"},
		{"/static/app.js", "X-CSRF-Token"},
	} {
		r, err := client.Get(baseURL + asset.path)
		if err != nil {
			t.Fatalf("GET %s: %v", asset.path, err)
		}
		b, err := io.ReadAll(r.Body)
		r.Body.Close()
		if err != nil {
			t.Fatalf("read %s: %v", asset.path, err)
		}
		if r.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", asset.path, r.StatusCode)
		}
		if !strings.Contains(string(b), asset.snippet) {
			t.Errorf("asset %s missing expected snippet %q", asset.path, asset.snippet)
		}
	}

	// Healthz & Status
	hResp, err := client.Get(baseURL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	hResp.Body.Close()
	if hResp.StatusCode != http.StatusNoContent {
		t.Fatalf("GET /healthz status = %d, want 204", hResp.StatusCode)
	}

	sResp, err := client.Get(baseURL + "/api/status")
	if err != nil {
		t.Fatalf("GET /api/status: %v", err)
	}
	defer sResp.Body.Close()
	if sResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/status status = %d, want 200", sResp.StatusCode)
	}
	var status struct {
		ShuttingDown bool   `json:"shutting_down"`
		ActiveRun    bool   `json:"active_run"`
		ActiveStep   string `json:"active_step"`
	}
	if err := json.NewDecoder(sResp.Body).Decode(&status); err != nil {
		t.Fatalf("decode /api/status: %v", err)
	}
	if status.ShuttingDown || status.ActiveRun || status.ActiveStep != "" {
		t.Fatalf("unexpected initial status: %+v", status)
	}
}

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

func TestGracefulShutdownRejectsNewRunsAndWaitsForCleanup(t *testing.T) {
	var logBuf bytes.Buffer
	srv, err := NewServer(Options{
		Port:      0,
		CSRFToken: "shutdown-csrf",
		Logger:    log.New(&logBuf, "", 0),
		RegisterRoutes: func(mux *http.ServeMux, _ *Server) {
			mux.HandleFunc("POST /api/test-mutate", func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusAccepted)
			})
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	baseURL, err := srv.Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve()
	}()

	if err := srv.Lifecycle().StartRun("provision-connectors"); err != nil {
		t.Fatalf("StartRun: %v", err)
	}

	shutdownDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		shutdownDone <- srv.Shutdown(ctx)
	}()

	// Wait briefly until BeginShutdown has flipped shuttingDown.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		shuttingDown, _, _ := srv.Lifecycle().Status()
		if shuttingDown {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	if err := srv.Lifecycle().StartRun("another-step"); !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("StartRun during shutdown = %v, want ErrShuttingDown", err)
	}

	// Mutating HTTP request is rejected with 503 during shutdown.
	req := httptest.NewRequest(http.MethodPost, "/api/test-mutate", nil)
	u, _ := url.Parse(baseURL)
	req.Host = u.Host
	req.Header.Set("Origin", baseURL)
	req.Header.Set(csrfHeaderName, "shutdown-csrf")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("POST during shutdown status = %d, want 503", rec.Code)
	}

	// Finish the active step so Shutdown completes cleanly.
	srv.Lifecycle().FinishRun()

	if err := <-shutdownDone; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := <-serveDone; err != nil {
		t.Fatalf("Serve: %v", err)
	}
	if !strings.Contains(logBuf.String(), "provision-connectors") {
		t.Errorf("expected shutdown log to report active step %q, got %q", "provision-connectors", logBuf.String())
	}
}

func TestShutdownReportsActiveStepOnTimeout(t *testing.T) {
	srv, err := NewServer(Options{Port: 0})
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
