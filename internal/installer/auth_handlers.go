package installer

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
)

// AuthStatusResponse is returned by GET /api/auth/status and POST /api/auth/token.
// It never includes the raw Fly.io API token.
type AuthStatusResponse struct {
	Authenticated bool              `json:"authenticated"`
	Source        TokenSource       `json:"source"`
	Detail        string            `json:"detail,omitempty"`
	Email         string            `json:"email,omitempty"`
	Organizations []FlyOrganization `json:"organizations"`
	SelectedOrg   string            `json:"selected_org,omitempty"`
	Error         string            `json:"error,omitempty"`
}

// authSession holds the in-memory Fly.io credential and client for one local
// installer process. Tokens are never persisted or echoed back to callers.
type authSession struct {
	mu             sync.RWMutex
	detector       CredentialDetector
	graphqlURL     string
	spritesBaseURL string
	httpClient     *http.Client

	initialized bool
	cred        ResolvedCredential
	client      *FlyClient
	selectedOrg string
}

func newAuthSession(opts Options) *authSession {
	detector := opts.CredentialDetector
	if detector.LookupEnv == nil && detector.UserHomeDir == nil && detector.ReadFile == nil && detector.LookPath == nil && detector.RunFlyAuthToken == nil {
		detector = DefaultCredentialDetector()
	}
	return &authSession{
		detector:       detector,
		graphqlURL:     opts.FlyGraphQLURL,
		spritesBaseURL: opts.SpritesBaseURL,
		httpClient:     opts.HTTPClient,
	}
}

func (a *authSession) ensureDetected(ctx context.Context) {
	a.mu.Lock()
	if a.initialized {
		a.mu.Unlock()
		return
	}
	a.initialized = true
	detector := a.detector
	a.mu.Unlock()

	cred, _ := detector.Detect(ctx)
	if cred.Token == "" {
		a.mu.Lock()
		a.cred = cred
		a.mu.Unlock()
		return
	}

	client, err := NewFlyClient(FlyClientOptions{
		Token:          cred.Token,
		GraphQLURL:     a.graphqlURL,
		SpritesBaseURL: a.spritesBaseURL,
		HTTPClient:     a.httpClient,
	})
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cred.Source == TokenSourceManual && a.cred.Token != "" {
		return
	}
	a.cred = cred
	if err == nil {
		a.client = client
	}
}

func (a *authSession) setManualToken(token string) error {
	token = strings.TrimSpace(token)
	if token == "" {
		return ErrUnauthenticated
	}
	client, err := NewFlyClient(FlyClientOptions{
		Token:          token,
		GraphQLURL:     a.graphqlURL,
		SpritesBaseURL: a.spritesBaseURL,
		HTTPClient:     a.httpClient,
	})
	if err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.initialized = true
	a.cred = ResolvedCredential{
		Token:  token,
		Source: TokenSourceManual,
		Detail: "entered in installer UI",
	}
	a.client = client
	return nil
}

func (a *authSession) currentClient() (*FlyClient, ResolvedCredential, string) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.client, a.cred, a.selectedOrg
}

func (a *authSession) setSelectedOrg(org string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.selectedOrg = strings.TrimSpace(org)
}

func (a *authSession) status(ctx context.Context) AuthStatusResponse {
	a.ensureDetected(ctx)
	client, cred, selectedOrg := a.currentClient()
	resp := AuthStatusResponse{
		Authenticated: false,
		Source:        cred.Source,
		Detail:        cred.Detail,
		Organizations: []FlyOrganization{},
		SelectedOrg:   selectedOrg,
	}
	if resp.Source == "" {
		resp.Source = TokenSourceNone
	}
	if client == nil {
		return resp
	}

	identity, err := client.VerifyIdentity(ctx)
	if err != nil {
		if errors.Is(err, ErrUnauthenticated) {
			resp.Error = "Fly.io token was rejected or expired; enter a valid token to continue"
		} else {
			resp.Error = err.Error()
		}
		return resp
	}

	resp.Authenticated = true
	resp.Email = identity.Email
	resp.Organizations = identity.Organizations
	if resp.SelectedOrg == "" && len(identity.Organizations) > 0 {
		resp.SelectedOrg = identity.Organizations[0].Slug
		a.setSelectedOrg(resp.SelectedOrg)
	}
	return resp
}

func (s *Server) handleAuthStatus(w http.ResponseWriter, r *http.Request) {
	status := s.auth.status(r.Context())
	writeJSON(w, http.StatusOK, status)
}

func (s *Server) handleAuthToken(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 64<<10)).Decode(&body); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON payload")
		return
	}
	if err := s.auth.setManualToken(body.Token); err != nil {
		writeJSONError(w, http.StatusBadRequest, "a non-empty Fly.io API token is required")
		return
	}
	status := s.auth.status(r.Context())
	if !status.Authenticated {
		writeJSON(w, http.StatusUnauthorized, status)
		return
	}
	writeJSON(w, http.StatusOK, status)
}

func (s *Server) handleAuthCheckOrg(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Organization string `json:"organization"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 16<<10)).Decode(&body); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON payload")
		return
	}
	org := strings.TrimSpace(body.Organization)
	if org == "" {
		writeJSONError(w, http.StatusBadRequest, "organization slug is required")
		return
	}

	s.auth.ensureDetected(r.Context())
	client, _, _ := s.auth.currentClient()
	if client == nil {
		writeJSONError(w, http.StatusUnauthorized, ErrUnauthenticated.Error())
		return
	}

	avail, err := client.CheckSpritesAvailability(r.Context(), org)
	if err != nil {
		if errors.Is(err, ErrUnauthenticated) {
			writeJSON(w, http.StatusUnauthorized, avail)
			return
		}
		writeJSON(w, http.StatusBadGateway, avail)
		return
	}
	s.auth.setSelectedOrg(org)
	writeJSON(w, http.StatusOK, avail)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
