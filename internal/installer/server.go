// Package installer implements the local web UI and server for provisioning
// mylca infrastructure on Fly.io.
package installer

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

//go:embed web/templates/*.html web/static/*
var webFS embed.FS

const (
	DefaultPort            = 8090
	DefaultShutdownTimeout = 10 * time.Second
	csrfHeaderName         = "X-CSRF-Token"
	csrfFormField          = "csrf_token"
)

var (
	ErrShuttingDown = errors.New("installer is shutting down; new runs are rejected")
	ErrRunActive    = errors.New("a provisioning run is already active")
)

// Options configures a local installer HTTP server.
type Options struct {
	// Port is the loopback TCP port on 127.0.0.1. Use 0 to bind an ephemeral port.
	Port int
	// Logger receives server lifecycle messages. Defaults to log.Default().
	Logger *log.Logger
	// CSRFToken optionally overrides the generated per-process CSRF token (for tests).
	CSRFToken string
	// CredentialDetector overrides local flyctl/env token detection (for tests).
	CredentialDetector CredentialDetector
	// FlyGraphQLURL overrides the Fly.io GraphQL API endpoint (for tests).
	FlyGraphQLURL string
	// SpritesBaseURL overrides the Sprites control-plane base URL (for tests).
	SpritesBaseURL string
	// GitHubAPIBaseURL overrides the GitHub REST API base URL for PAT checks (for tests).
	GitHubAPIBaseURL string
	// HTTPClient overrides the outbound HTTP client used for Fly/Sprites API calls.
	HTTPClient *http.Client
	// SpriteExec overrides remote command execution on Sprites (for tests).
	SpriteExec SpriteExecFunc
	// StepSpecs optionally overrides the provisioning step graph (for tests).
	StepSpecs func(cfg ValidatedConfig) []StepSpec
	// RegisterRoutes allows higher-level installer features to register additional
	// routes on the server's mux before middleware is applied.
	RegisterRoutes func(mux *http.ServeMux, s *Server)
}

// Section describes one stage in the installer UI shell.
type Section struct {
	ID          string
	Step        int
	Title       string
	Description string
}

// DefaultSections returns the ordered sections rendered in the embedded UI shell.
func DefaultSections() []Section {
	return []Section{
		{
			ID:          "authentication",
			Step:        1,
			Title:       "Authentication",
			Description: "Detect local flyctl credentials or enter a Fly.io API token and select the target organization.",
		},
		{
			ID:          "configuration",
			Step:        2,
			Title:       "Configuration",
			Description: "Configure GitHub organization identity, bot credentials, model catalog and timing/budget overrides.",
		},
		{
			ID:          "preflight",
			Step:        3,
			Title:       "Preflight Review",
			Description: "Inspect existing Fly.io Sprites, Connectors and grants before making any changes.",
		},
		{
			ID:          "progress",
			Step:        4,
			Title:       "Installation Progress",
			Description: "Follow each provisioning step, inspect redacted live logs and retry failed steps.",
		},
		{
			ID:          "verification",
			Step:        5,
			Title:       "Verification Summary",
			Description: "Review smoke-test results, webhook endpoint details and repository onboarding steps.",
		},
	}
}

// Lifecycle coordinates graceful shutdown and tracks any active provisioning step.
type Lifecycle struct {
	mu           sync.Mutex
	shuttingDown bool
	activeRun    bool
	activeStep   string
	runDone      chan struct{}
}

// StartRun marks a new provisioning run as active unless shutdown has begun or
// another run is already in progress.
func (l *Lifecycle) StartRun(initialStep string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.shuttingDown {
		return ErrShuttingDown
	}
	if l.activeRun {
		return ErrRunActive
	}
	l.activeRun = true
	l.activeStep = initialStep
	l.runDone = make(chan struct{})
	return nil
}

// SetActiveStep updates the human-readable name of the current provisioning step.
func (l *Lifecycle) SetActiveStep(step string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.activeRun {
		l.activeStep = step
	}
}

// FinishRun marks the active provisioning run as complete and unblocks waiters.
func (l *Lifecycle) FinishRun() {
	l.mu.Lock()
	if !l.activeRun {
		l.mu.Unlock()
		return
	}
	l.activeRun = false
	l.activeStep = ""
	done := l.runDone
	l.runDone = nil
	l.mu.Unlock()
	if done != nil {
		close(done)
	}
}

// BeginShutdown rejects future runs and returns the active step name, if any.
func (l *Lifecycle) BeginShutdown() (activeStep string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.shuttingDown = true
	return l.activeStep
}

// Wait blocks until any active run completes or ctx is canceled.
func (l *Lifecycle) Wait(ctx context.Context) error {
	l.mu.Lock()
	done := l.runDone
	step := l.activeStep
	l.mu.Unlock()
	if done == nil {
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		l.mu.Lock()
		if l.activeStep != "" {
			step = l.activeStep
		}
		l.mu.Unlock()
		if step != "" {
			return fmt.Errorf("shutdown timed out with active provisioning step %q: %w", step, ctx.Err())
		}
		return fmt.Errorf("shutdown timed out waiting for active run: %w", ctx.Err())
	}
}

// Status returns a snapshot of the server's lifecycle state.
func (l *Lifecycle) Status() (shuttingDown bool, activeRun bool, activeStep string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.shuttingDown, l.activeRun, l.activeStep
}

// Server serves the local-only mylca installer web application.
type Server struct {
	csrfToken  string
	logger     *log.Logger
	tmpl       *template.Template
	staticFS   fs.FS
	lifecycle  *Lifecycle
	auth       *authSession
	engine     *Engine
	githubBase string
	githubHTTP *http.Client

	mu         sync.RWMutex
	port       int
	listener   net.Listener
	httpServer *http.Server
	handler    http.Handler
}

// NewServer constructs an installer Server bound to loopback port opts.Port.
func NewServer(opts Options) (*Server, error) {
	if opts.Port < 0 || opts.Port > 65535 {
		return nil, fmt.Errorf("port must be between 0 and 65535, got %d", opts.Port)
	}
	token := strings.TrimSpace(opts.CSRFToken)
	if token == "" {
		var err error
		token, err = generateCSRFToken()
		if err != nil {
			return nil, fmt.Errorf("generate CSRF token: %w", err)
		}
	}
	tmpl, err := template.ParseFS(webFS, "web/templates/*.html")
	if err != nil {
		return nil, fmt.Errorf("parse embedded templates: %w", err)
	}
	staticFS, err := fs.Sub(webFS, "web/static")
	if err != nil {
		return nil, fmt.Errorf("load embedded static assets: %w", err)
	}
	logger := opts.Logger
	if logger == nil {
		logger = log.Default()
	}

	lifecycle := &Lifecycle{}
	stepFactory := opts.StepSpecs
	if stepFactory == nil {
		stepFactory = func(cfg ValidatedConfig) []StepSpec {
			return defaultStepSpecs(cfg, opts)
		}
	}
	s := &Server{
		csrfToken:  token,
		logger:     logger,
		tmpl:       tmpl,
		staticFS:   staticFS,
		lifecycle:  lifecycle,
		auth:       newAuthSession(opts),
		engine:     NewEngine(lifecycle, stepFactory),
		githubBase: opts.GitHubAPIBaseURL,
		githubHTTP: opts.HTTPClient,
		port:       opts.Port,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", s.handleIndex)
	mux.Handle("GET /static/", http.StripPrefix("/static/", http.FileServer(http.FS(staticFS))))
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /api/status", s.handleStatus)
	mux.HandleFunc("GET /api/auth/status", s.handleAuthStatus)
	mux.HandleFunc("POST /api/auth/token", s.handleAuthToken)
	mux.HandleFunc("POST /api/auth/check-org", s.handleAuthCheckOrg)
	mux.HandleFunc("GET /api/config/defaults", s.handleConfigDefaults)
	mux.HandleFunc("POST /api/config/github-org", s.handleLookupGitHubOrg)
	mux.HandleFunc("POST /api/config/webhook-secret", s.handleGenerateWebhookSecret)
	mux.HandleFunc("POST /api/config/validate", s.handleConfigValidate)
	mux.HandleFunc("POST /api/preflight", s.handlePreflight)
	mux.HandleFunc("POST /api/runs", s.handleStartRun)
	mux.HandleFunc("GET /api/runs/{id}", s.handleGetRun)
	mux.HandleFunc("POST /api/runs/{id}/github-readiness", s.handleReadiness)
	mux.HandleFunc("POST /api/runs/{id}/cancel", s.handleCancelRun)
	mux.HandleFunc("POST /api/runs/{id}/retry", s.handleRetryRun)
	mux.HandleFunc("GET /api/runs/{id}/events", s.handleRunEvents)
	if opts.RegisterRoutes != nil {
		opts.RegisterRoutes(mux, s)
	}
	s.handler = s.securityMiddleware(mux)
	return s, nil
}

// CSRFToken returns the per-process CSRF token required on mutating requests.
func (s *Server) CSRFToken() string {
	return s.csrfToken
}

// Lifecycle returns the server's run/shutdown coordinator.
func (s *Server) Lifecycle() *Lifecycle {
	return s.lifecycle
}

// Handler returns the HTTP handler with loopback Host/Origin and CSRF protection.
func (s *Server) Handler() http.Handler {
	return s.handler
}

// Listen binds strictly to 127.0.0.1 and returns the local base URL.
func (s *Server) Listen() (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener != nil {
		return fmt.Sprintf("http://127.0.0.1:%d", s.port), nil
	}
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(s.port))
	ln, err := net.Listen("tcp4", addr)
	if err != nil {
		return "", fmt.Errorf("listen on %s: %w", addr, err)
	}
	tcpAddr, ok := ln.Addr().(*net.TCPAddr)
	if !ok || !tcpAddr.IP.Equal(net.IPv4(127, 0, 0, 1)) {
		_ = ln.Close()
		return "", fmt.Errorf("listener bound to non-loopback address %s", ln.Addr())
	}
	s.listener = ln
	s.port = tcpAddr.Port
	s.httpServer = &http.Server{
		Handler:           s.handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	return fmt.Sprintf("http://127.0.0.1:%d", s.port), nil
}

// URL returns the bound local URL, or empty if Listen has not been called.
func (s *Server) URL() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.listener == nil {
		return ""
	}
	return fmt.Sprintf("http://127.0.0.1:%d", s.port)
}

// Serve accepts incoming HTTP requests on the bound loopback listener until
// Shutdown is called or the listener fails.
func (s *Server) Serve() error {
	s.mu.RLock()
	srv := s.httpServer
	ln := s.listener
	s.mu.RUnlock()
	if srv == nil || ln == nil {
		return errors.New("server is not listening; call Listen first")
	}
	err := srv.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Shutdown stops accepting new runs, reports any active provisioning step,
// drains HTTP connections and waits for in-flight cleanup until ctx expires.
func (s *Server) Shutdown(ctx context.Context) error {
	activeStep := s.lifecycle.BeginShutdown()
	if activeStep != "" {
		s.logger.Printf("shutdown requested while provisioning step %q is active; waiting for cleanup", activeStep)
	}

	s.mu.RLock()
	srv := s.httpServer
	s.mu.RUnlock()

	var httpErr error
	if srv != nil {
		httpErr = srv.Shutdown(ctx)
	}
	waitErr := s.lifecycle.Wait(ctx)
	return errors.Join(httpErr, waitErr)
}

func (s *Server) boundPort() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.port
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	data := struct {
		CSRFToken string
		Sections  []Section
	}{
		CSRFToken: s.csrfToken,
		Sections:  DefaultSections(),
	}
	if err := s.tmpl.ExecuteTemplate(w, "index.html", data); err != nil {
		s.logger.Printf("render index.html: %v", err)
		http.Error(w, "internal template error", http.StatusInternalServerError)
	}
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleStatus(w http.ResponseWriter, _ *http.Request) {
	shuttingDown, activeRun, activeStep := s.lifecycle.Status()
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"shutting_down": shuttingDown,
		"active_run":    activeRun,
		"active_step":   activeStep,
	})
}

func (s *Server) securityMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Referrer-Policy", "same-origin")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'")

		port := s.boundPort()
		if !isAllowedLoopbackHost(r.Host, port) {
			http.Error(w, "forbidden host", http.StatusForbidden)
			return
		}

		if isMutatingMethod(r.Method) {
			if !isAllowedLoopbackOrigin(r.Header.Get("Origin"), port) {
				http.Error(w, "forbidden origin", http.StatusForbidden)
				return
			}
			if !s.validCSRFToken(r) {
				http.Error(w, "invalid or missing CSRF token", http.StatusForbidden)
				return
			}
			if shuttingDown, _, _ := s.lifecycle.Status(); shuttingDown {
				http.Error(w, ErrShuttingDown.Error(), http.StatusServiceUnavailable)
				return
			}
		}

		next.ServeHTTP(w, r)
	})
}

func isMutatingMethod(method string) bool {
	switch method {
	case http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch:
		return true
	default:
		return false
	}
}

func isAllowedLoopbackHost(hostHeader string, expectedPort int) bool {
	hostHeader = strings.TrimSpace(hostHeader)
	if hostHeader == "" {
		return false
	}
	host := hostHeader
	portStr := ""
	if strings.Contains(hostHeader, ":") {
		var err error
		host, portStr, err = net.SplitHostPort(hostHeader)
		if err != nil {
			return false
		}
	}
	if !isLoopbackHostname(host) {
		return false
	}
	if expectedPort > 0 && portStr != strconv.Itoa(expectedPort) {
		return false
	}
	return true
}

func isAllowedLoopbackOrigin(originHeader string, expectedPort int) bool {
	originHeader = strings.TrimSpace(originHeader)
	if originHeader == "" {
		return false
	}
	u, err := url.Parse(originHeader)
	if err != nil || u.Scheme != "http" || u.Host == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return false
	}
	return isAllowedLoopbackHost(u.Host, expectedPort)
}

func isLoopbackHostname(host string) bool {
	switch strings.ToLower(host) {
	case "127.0.0.1", "localhost":
		return true
	default:
		return false
	}
}

func (s *Server) validCSRFToken(r *http.Request) bool {
	provided := strings.TrimSpace(r.Header.Get(csrfHeaderName))
	if provided == "" && strings.HasPrefix(r.Header.Get("Content-Type"), "application/x-www-form-urlencoded") {
		if err := r.ParseForm(); err == nil {
			provided = strings.TrimSpace(r.PostFormValue(csrfFormField))
		}
	}
	if provided == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(provided), []byte(s.csrfToken)) == 1
}

func defaultStepSpecs(_ ValidatedConfig, opts Options) []StepSpec {
	return []StepSpec{
		provisionConnectorsStep(opts.GitHubAPIBaseURL, opts.HTTPClient),
		provisionTemplateStep(opts.SpriteExec),
		provisionOrchestratorStep(opts.SpriteExec),
		verifyDeploymentStep(opts.HTTPClient, opts.SpriteExec),
	}
}

func generateCSRFToken() (string, error) {
	var buf [32]byte
	if _, err := io.ReadFull(rand.Reader, buf[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf[:]), nil
}
