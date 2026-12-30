// Package sprites forks and verifies Sprites 2 Worker generations for the scheduler.
package sprites

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/dkh/mylca/internal/sidecar"
	"github.com/dkh/mylca/internal/store"
	spritesdk "github.com/superfly/sprites-go/v2"
)

const (
	DefaultAPIBaseURL       = "https://api.sprites.dev/v1"
	DefaultOrchestratorName = "orchestrator"
	DefaultTemplateName     = "worker-template"
	RequiredAPIVersion      = spritesdk.APIVersion // "2026-12-01"
	DefaultControlTimeout   = 30 * time.Second

	roleOrchestratorLabel = "role=orchestrator"
	roleWorkerLabel       = "role=worker"
)

var (
	ErrWrongBackend       = errors.New("sprite does not run on sprites_2 backend")
	ErrUnexpectedIdentity = errors.New("sprite identity or role mismatch")
)

// Options configures a Sprites 2 Worker Provisioner.
type Options struct {
	APIBaseURL            string
	APIToken              string
	WorkerReadToken       string
	Organization          string
	OrchestratorName      string
	TemplateName          string
	CheckpointID          string
	ControlPlaneTransport http.RoundTripper
	ControlPlaneTimeout   time.Duration
	Sidecar               *sidecar.Client
	Now                   func() time.Time
}

// Provisioner forks reserved Worker generations from the template checkpoint,
// verifies Sprites 2 backend and identity, checks private sidecar readiness,
// and records activation in SQLite.
type Provisioner struct {
	client           *spritesdk.Client
	workerReader     *spritesdk.Client
	organization     string
	orchestratorName string
	templateName     string
	checkpointID     string
	sidecar          *sidecar.Client
	now              func() time.Time
}

// NewProvisioner constructs a Sprites 2 control-plane adapter using the pinned
// sprites-go/v2 SDK with strict base URL and Sprites-Api-Version enforcement.
func NewProvisioner(opts Options) (*Provisioner, error) {
	baseURL := strings.TrimSpace(opts.APIBaseURL)
	if baseURL == "" {
		baseURL = DefaultAPIBaseURL
	}
	parsed, err := url.Parse(baseURL)
	if err != nil || (parsed.Scheme != "https" && parsed.Scheme != "http") ||
		parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return nil, errors.New("invalid Sprites API base URL")
	}
	if !strings.HasSuffix(strings.TrimRight(parsed.Path, "/"), "/v1") {
		return nil, errors.New("Sprites API base URL must target /v1")
	}
	baseURL = strings.TrimRight(baseURL, "/")

	token := strings.TrimSpace(opts.APIToken)
	if token == "" {
		return nil, errors.New("SPRITES_API_TOKEN is required for provisioning")
	}
	workerReadToken := strings.TrimSpace(opts.WorkerReadToken)
	if workerReadToken == "" {
		return nil, errors.New("SPRITES_WORKER_READ_TOKEN is required for provisioning")
	}
	checkpointID := strings.TrimSpace(opts.CheckpointID)
	if checkpointID == "" {
		return nil, errors.New("worker template checkpoint ID is required")
	}
	if opts.Sidecar == nil {
		return nil, errors.New("sidecar client is required")
	}

	orchName := strings.TrimSpace(opts.OrchestratorName)
	if orchName == "" {
		orchName = DefaultOrchestratorName
	}
	tmplName := strings.TrimSpace(opts.TemplateName)
	if tmplName == "" {
		tmplName = DefaultTemplateName
	}
	timeout := opts.ControlPlaneTimeout
	if timeout <= 0 {
		timeout = DefaultControlTimeout
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}

	httpClient := &http.Client{
		Timeout: timeout,
		Transport: guardedControlPlaneTransport{
			allowedScheme: parsed.Scheme,
			allowedHost:   parsed.Host,
			allowedPrefix: strings.TrimRight(parsed.Path, "/") + "/",
			base:          opts.ControlPlaneTransport,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return errors.New("unexpected Sprites control-plane redirect")
		},
	}

	newClient := func(token string) *spritesdk.Client {
		return spritesdk.NewClient(
			spritesdk.WithBaseURL(baseURL),
			spritesdk.WithToken(token),
			spritesdk.WithHTTPClient(httpClient),
			spritesdk.WithMaxRetries(0),
		)
	}

	return &Provisioner{
		client:           newClient(token),
		workerReader:     newClient(workerReadToken),
		organization:     strings.TrimSpace(opts.Organization),
		orchestratorName: orchName,
		templateName:     tmplName,
		checkpointID:     checkpointID,
		sidecar:          opts.Sidecar,
		now:              now,
	}, nil
}

type guardedControlPlaneTransport struct {
	allowedScheme string
	allowedHost   string
	allowedPrefix string
	base          http.RoundTripper
}

var defaultControlPlaneTransport = &http.Transport{IdleConnTimeout: 30 * time.Second}

func (g guardedControlPlaneTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL == nil || req.URL.Scheme != g.allowedScheme || req.URL.Host != g.allowedHost ||
		!strings.HasPrefix(req.URL.Path, g.allowedPrefix) {
		return nil, errors.New("Sprites request outside isolated /v1 control plane")
	}
	// Guarantee Sprites-Api-Version: 2026-12-01 on every control-plane request.
	if req.Header.Get("Sprites-Api-Version") != RequiredAPIVersion {
		req = req.Clone(req.Context())
		req.Header.Set("Sprites-Api-Version", RequiredAPIVersion)
	}
	base := g.base
	if base == nil {
		base = defaultControlPlaneTransport
	}
	resp, err := base.RoundTrip(req)
	if err == nil && resp.StatusCode >= 300 && resp.StatusCode < 400 {
		resp.Body.Close()
		return nil, errors.New("unexpected Sprites control-plane redirect")
	}
	return resp, err
}

// EnsureReady verifies the orchestrator, template, and reserved Worker on
// sprites_2, forks the reserved Worker if absent (inspecting first so an
// ambiguous response never forks an unrelated Sprite), verifies private sidecar
// readiness without sending credentials, and records activation in SQLite.
func (p *Provisioner) EnsureReady(ctx context.Context, st *store.Store, res store.WorkerReservation) error {
	if !sidecar.ValidSpriteName(res.SpriteName) {
		return fmt.Errorf("%w: invalid reserved sprite name", ErrUnexpectedIdentity)
	}

	// 1. Verify orchestrator runs on sprites_2 with role=orchestrator.
	if err := p.verifySprite(ctx, p.orchestratorName, roleOrchestratorLabel); err != nil {
		return fmt.Errorf("verify orchestrator sprite: %w", err)
	}

	// 2. If reusing an ACTIVE Worker, verify its backend, identity and role before returning.
	if !res.NeedsFork {
		worker, err := p.workerReader.Sprites.Get(ctx, res.SpriteName)
		if err == nil {
			err = p.validateSpriteResponse(worker, res.SpriteName, roleWorkerLabel)
		}
		if err != nil {
			return fmt.Errorf("verify active worker sprite: %w", err)
		}
		return nil
	}

	// 3. Verify template runs on sprites_2 with role=worker.
	if err := p.verifySprite(ctx, p.templateName, roleWorkerLabel); err != nil {
		return fmt.Errorf("verify template sprite: %w", err)
	}

	// 4. Inspect reserved Worker identity BEFORE calling Fork so retries after
	//    a lost or ambiguous fork response never create a second/unrelated Sprite.
	worker, err := p.workerReader.Sprites.Get(ctx, res.SpriteName)
	if errors.Is(err, spritesdk.ErrNotFound) {
		// Recheck SQLite before issuing external Fork (catches PR closure during verification).
		if err := p.checkStillProvisioning(ctx, st, res); err != nil {
			return err
		}
		forkErr := p.forkReserved(ctx, res.SpriteName)
		// Inspect the reserved identity even when Fork returned an ambiguous/lost error.
		worker, err = p.workerReader.Sprites.Get(ctx, res.SpriteName)
		if err != nil {
			if forkErr != nil {
				return fmt.Errorf("fork worker %q: %w", res.SpriteName, forkErr)
			}
			return fmt.Errorf("inspect forked worker %q: %w", res.SpriteName, err)
		}
	} else if err != nil {
		return fmt.Errorf("inspect reserved worker %q: %w", res.SpriteName, err)
	}

	// 5. Verify Worker backend, exact name, organization, role, and health
	//    BEFORE any request can reach its private sidecar.
	if err := p.validateSpriteResponse(worker, res.SpriteName, roleWorkerLabel); err != nil {
		return fmt.Errorf("verify worker %q: %w", res.SpriteName, err)
	}

	// 6. Recheck SQLite before sidecar readiness check (catches PR closure during fork).
	if err := p.checkStillProvisioning(ctx, st, res); err != nil {
		return err
	}

	// 7. Check private sidecar readiness (credential-free GET /readyz).
	if err := p.sidecar.Ready(ctx, res.SpriteName); err != nil {
		return err
	}

	// 8. Record activation conditionally on PROVISIONING + matching name/generation.
	if st != nil {
		if err := st.ActivateWorker(ctx, res.TaskID, res.SpriteName, res.Generation, p.now().UTC()); err != nil {
			return err
		}
	}
	return nil
}

func (p *Provisioner) verifySprite(ctx context.Context, name, requiredRole string) error {
	resp, err := p.client.Sprites.Get(ctx, name)
	if err != nil {
		return err
	}
	return p.validateSpriteResponse(resp, name, requiredRole)
}

func (p *Provisioner) validateSpriteResponse(resp *spritesdk.SpriteResponse, expectedName, requiredRole string) error {
	if resp == nil {
		return ErrUnexpectedIdentity
	}
	if resp.Backend != spritesdk.SpriteBackendSprites2 {
		return fmt.Errorf("%w: got %q", ErrWrongBackend, resp.Backend)
	}
	if resp.Name != expectedName {
		return fmt.Errorf("%w: got name %q, want %q", ErrUnexpectedIdentity, resp.Name, expectedName)
	}
	if p.organization != "" && resp.Organization != p.organization {
		return fmt.Errorf("%w: got org %q, want %q", ErrUnexpectedIdentity, resp.Organization, p.organization)
	}
	if requiredRole != "" && !slices.Contains(resp.Labels, requiredRole) {
		return fmt.Errorf("%w: missing required label %q", ErrUnexpectedIdentity, requiredRole)
	}
	if resp.Status == spritesdk.SpriteRunningStatusDeleting || resp.Status == spritesdk.SpriteRunningStatusError {
		return fmt.Errorf("%w: sprite status is %q", ErrUnexpectedIdentity, resp.Status)
	}
	return nil
}

func (p *Provisioner) forkReserved(ctx context.Context, reservedName string) error {
	stream, err := p.client.Sprites.Fork(ctx, p.templateName, spritesdk.SpriteForkParams{
		ID:            p.checkpointID,
		NewSpriteName: spritesdk.Some(reservedName),
	})
	if err != nil {
		return err
	}
	defer stream.Close()

	var sawFork bool
	for ev, err := range stream.All() {
		if err != nil {
			return err
		}
		if fe, ok := ev.(*spritesdk.ForkEvent); ok {
			sawFork = true
			if fe.Sprite != nil && fe.Sprite.Name != "" && fe.Sprite.Name != reservedName {
				return fmt.Errorf("%w: fork returned unexpected name %q", ErrUnexpectedIdentity, fe.Sprite.Name)
			}
			if fe.SpriteName != nil && *fe.SpriteName != "" && *fe.SpriteName != reservedName {
				return fmt.Errorf("%w: fork returned unexpected sprite_name %q", ErrUnexpectedIdentity, *fe.SpriteName)
			}
		}
	}
	if err := stream.Err(); err != nil {
		return err
	}
	if !sawFork {
		return errors.New("fork stream ended without fork event")
	}
	return nil
}

func (p *Provisioner) checkStillProvisioning(ctx context.Context, st *store.Store, res store.WorkerReservation) error {
	if st == nil {
		return nil
	}
	task, err := st.TaskByID(ctx, res.TaskID)
	if err != nil {
		return err
	}
	if task.State == "DESTROYED" {
		return store.ErrTaskDestroyed
	}
	if task.State != "PROVISIONING" || task.SpriteName != res.SpriteName || task.Generation != res.Generation {
		return store.ErrWorkerStateChanged
	}
	return nil
}
