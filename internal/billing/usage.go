// Package billing reads and validates Fly organization usage for admission.
package billing

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	DefaultBudgetCents int64 = 1_800
	DefaultTimeout           = 10 * time.Second

	ReasonOK                   = "ok"
	ReasonBudgetReached        = "budget_reached"
	ReasonBillingUnconfigured  = "billing_unconfigured"
	ReasonBillingUnavailable   = "billing_unavailable"
	ReasonBillingInvalid       = "billing_invalid"
	ReasonOrganizationMismatch = "billing_organization_mismatch"
	ReasonInvalidPeriod        = "billing_invalid_period"

	maxUsageBodyBytes = 1 << 20
)

// Observation records non-secret metadata from a single usage admission check.
type Observation struct {
	Organization   string    `json:"organization,omitempty"`
	PeriodStart    time.Time `json:"period_start,omitempty"`
	PeriodEnd      time.Time `json:"period_end,omitempty"`
	UsageCents     *int64    `json:"usage_cents,omitempty"`
	ThresholdCents int64     `json:"threshold_cents"`
	ObservedAt     time.Time `json:"observed_at"`
}

// Decision is the outcome of one fresh Fly organization usage evaluation.
type Decision struct {
	Admitted    bool        `json:"admitted"`
	Reason      string      `json:"reason"`
	Transient   bool        `json:"transient"`
	Observation Observation `json:"observation"`
}

// Source performs one read-only fetch of raw Fly organization usage JSON.
type Source interface {
	FetchUsage(ctx context.Context) ([]byte, error)
}

// SourceFunc adapts a function to Source.
type SourceFunc func(ctx context.Context) ([]byte, error)

func (f SourceFunc) FetchUsage(ctx context.Context) ([]byte, error) {
	return f(ctx)
}

// Evaluator checks fresh organization usage before admitting work.
type Evaluator interface {
	Check(ctx context.Context) Decision
}

// HTTPSource fetches Fly organization usage from a read-only HTTP endpoint.
type HTTPSource struct {
	endpoint string
	token    string
	client   *http.Client
}

// NewHTTPSource constructs a read-only HTTP usage source. Redirects are
// rejected so scoped billing credentials are never forwarded elsewhere.
func NewHTTPSource(endpoint, token string, transport http.RoundTripper) (*HTTPSource, error) {
	trimmed := strings.TrimSpace(endpoint)
	u, err := url.Parse(trimmed)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.Fragment != "" {
		return nil, errors.New("invalid Fly billing URL")
	}
	client := &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return errors.New("unexpected billing redirect")
		},
	}
	return &HTTPSource{
		endpoint: trimmed,
		token:    strings.TrimSpace(token),
		client:   client,
	}, nil
}

func (s *HTTPSource) FetchUsage(ctx context.Context) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.endpoint, http.NoBody)
	if err != nil {
		return nil, errors.New("build billing usage request")
	}
	req.Header.Set("Accept", "application/json")
	if s.token != "" {
		req.Header.Set("Authorization", "Bearer "+s.token)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, errors.New("billing usage request failed")
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxUsageBodyBytes+1))
	if err != nil {
		return nil, errors.New("read billing usage response")
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("billing usage returned HTTP %d", resp.StatusCode)
	}
	if len(body) > maxUsageBodyBytes {
		return nil, errors.New("billing usage response too large")
	}
	return body, nil
}

// Options configures an Adapter.
type Options struct {
	Organization   string
	ThresholdCents int64
	Timeout        time.Duration
	Source         Source
	Now            func() time.Time
}

// Adapter reads and validates fresh Fly organization usage without caching.
type Adapter struct {
	organization   string
	thresholdCents int64
	timeout        time.Duration
	source         Source
	now            func() time.Time
}

// New returns a fail-closed usage Adapter. Zero ThresholdCents defaults to
// 1,800 cents ($18). Negative ThresholdCents always blocks admission.
func New(opts Options) *Adapter {
	threshold := opts.ThresholdCents
	if threshold == 0 {
		threshold = DefaultBudgetCents
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	return &Adapter{
		organization:   strings.TrimSpace(opts.Organization),
		thresholdCents: threshold,
		timeout:        timeout,
		source:         opts.Source,
		now:            now,
	}
}

type usagePayload struct {
	Organization *string      `json:"organization"`
	Period       *periodField `json:"period"`
}

type periodField struct {
	Start      *string          `json:"start"`
	End        *string          `json:"end"`
	UsageCents *json.RawMessage `json:"usage_cents"`
}

// Check performs a fresh read and never falls back to any prior observation.
// Always call Check outside SQLite transactions.
func (a *Adapter) Check(ctx context.Context) Decision {
	now := a.now().UTC()
	obs := Observation{
		Organization:   a.organization,
		ThresholdCents: a.thresholdCents,
		ObservedAt:     now,
	}
	if a.thresholdCents <= 0 {
		return Decision{Admitted: false, Reason: ReasonBillingInvalid, Transient: false, Observation: obs}
	}
	if a.organization == "" || a.source == nil {
		return Decision{Admitted: false, Reason: ReasonBillingUnconfigured, Transient: true, Observation: obs}
	}

	readCtx, cancel := context.WithTimeout(ctx, a.timeout)
	defer cancel()

	raw, err := a.source.FetchUsage(readCtx)
	if err != nil {
		return Decision{Admitted: false, Reason: ReasonBillingUnavailable, Transient: true, Observation: obs}
	}

	var payload usagePayload
	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(&payload); err != nil {
		return Decision{Admitted: false, Reason: ReasonBillingInvalid, Transient: true, Observation: obs}
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return Decision{Admitted: false, Reason: ReasonBillingInvalid, Transient: true, Observation: obs}
	}

	if payload.Organization == nil || *payload.Organization != a.organization {
		return Decision{Admitted: false, Reason: ReasonOrganizationMismatch, Transient: true, Observation: obs}
	}
	if payload.Period == nil || payload.Period.Start == nil || payload.Period.End == nil || payload.Period.UsageCents == nil {
		return Decision{Admitted: false, Reason: ReasonBillingInvalid, Transient: true, Observation: obs}
	}

	start, err := time.Parse(time.RFC3339Nano, *payload.Period.Start)
	if err != nil {
		return Decision{Admitted: false, Reason: ReasonInvalidPeriod, Transient: true, Observation: obs}
	}
	end, err := time.Parse(time.RFC3339Nano, *payload.Period.End)
	if err != nil {
		return Decision{Admitted: false, Reason: ReasonInvalidPeriod, Transient: true, Observation: obs}
	}
	start, end = start.UTC(), end.UTC()
	obs.PeriodStart = start
	obs.PeriodEnd = end

	if !start.Before(end) || now.Before(start) || !now.Before(end) {
		return Decision{Admitted: false, Reason: ReasonInvalidPeriod, Transient: true, Observation: obs}
	}

	usageCents, err := parseStrictInt64(*payload.Period.UsageCents)
	if err != nil || usageCents < 0 {
		return Decision{Admitted: false, Reason: ReasonBillingInvalid, Transient: true, Observation: obs}
	}
	obs.UsageCents = &usageCents

	if usageCents >= a.thresholdCents {
		return Decision{Admitted: false, Reason: ReasonBudgetReached, Transient: false, Observation: obs}
	}
	return Decision{Admitted: true, Reason: ReasonOK, Transient: false, Observation: obs}
}

func parseStrictInt64(raw json.RawMessage) (int64, error) {
	s := strings.TrimSpace(string(raw))
	if s == "" {
		return 0, errors.New("empty integer")
	}
	start := 0
	if s[0] == '-' {
		start = 1
	}
	if start >= len(s) {
		return 0, errors.New("missing digits")
	}
	for i := start; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, errors.New("non-integer JSON number")
		}
	}
	return strconv.ParseInt(s, 10, 64)
}
