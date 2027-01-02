//go:build integration

package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/billing"
	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/lease"
	"github.com/dkh/mylca/internal/sidecar"
	"github.com/dkh/mylca/internal/sprites"
	"github.com/dkh/mylca/internal/store"
	"github.com/dkh/mylca/internal/testgithub"
)

// e2eHarness runs the real Scheduler, SQLite file store, billing HTTP adapter,
// Sprites 2 SDK provisioner, GitHub OAuth gateway, sidecar client and lease
// manager against local in-memory fakes with a controlled clock and full call
// trace capture.
type e2eHarness struct {
	t      *testing.T
	dbPath string
	store  *store.Store

	clockMu sync.Mutex
	now     time.Time

	gh            *testgithub.Gateway
	billServer    *httptest.Server
	billMu        sync.Mutex
	billStatus    int
	billBody      string
	billCalls     int
	spritesFake   *e2eSpritesFake
	destroyWorker func(context.Context, string) error
	sidecarFake   *e2eSidecarFake
	leaseRunner   *fakeLeaseRunner
	leases        *lease.Manager

	traceMu sync.Mutex
	trace   []string
}

func newE2EHarness(t *testing.T, start time.Time) *e2eHarness {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "state.db")
	st, err := store.Open(t.Context(), dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if st != nil {
			_ = st.Close()
		}
	})

	h := &e2eHarness{
		t:          t,
		dbPath:     dbPath,
		store:      st,
		now:        start.UTC(),
		gh:         testgithub.New(t),
		billStatus: http.StatusOK,
		billBody:   `{"organization":"my-fly-org","period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":100}}`,
	}

	h.gh.SetRoute("graphql", "unavailable")
	// Add a second public repository (ID 13) with explicit bot grant and public fork (ID 45).
	h.gh.SetRoute("repositories/13", `{"id":13,"name":"public-repo","owner":{"type":"Organization","id":42,"login":"org"},"visibility":"public","default_branch":"main","permissions":{"pull":true,"push":false}}`)
	h.gh.SetRoute("user/repos/1", `[{"id":13}]`)
	h.gh.SetRoute("repositories/45", `{"id":45,"name":"public-repo","owner":{"login":"HELPER","id":99},"parent":{"id":13},"visibility":"public","permissions":{"push":true},"default_branch":"main"}`)
	h.gh.SetRoute("repos/HELPER/public-repo/git/ref/heads/main", `{"ref":"refs/heads/main","object":{"sha":"def"}}`)
	h.gh.SetRoute("repos/HELPER/public-repo/git/commits/def", `{"sha":"def"}`)

	h.billServer = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.record("billing:" + r.Method)
		h.billMu.Lock()
		h.billCalls++
		status := h.billStatus
		body := h.billBody
		h.billMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(h.billServer.Close)

	h.spritesFake = newE2ESpritesFake(t, h.record)
	h.sidecarFake = newE2ESidecarFake(t, h.record)
	h.leaseRunner = &fakeLeaseRunner{}
	h.leases, err = lease.New(lease.Options{
		TTL:        10 * time.Minute,
		RenewEvery: 3 * time.Minute,
		Runner:     h.leaseRunner,
	})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func (h *e2eHarness) record(ev string) {
	h.traceMu.Lock()
	h.trace = append(h.trace, ev)
	h.traceMu.Unlock()
}

func (h *e2eHarness) Now() time.Time {
	h.clockMu.Lock()
	defer h.clockMu.Unlock()
	return h.now
}

func (h *e2eHarness) SetNow(t time.Time) {
	h.clockMu.Lock()
	h.now = t.UTC()
	h.clockMu.Unlock()
}

func (h *e2eHarness) Advance(d time.Duration) {
	h.clockMu.Lock()
	h.now = h.now.Add(d)
	h.clockMu.Unlock()
}

func (h *e2eHarness) SetBilling(status int, body string) {
	h.billMu.Lock()
	h.billStatus = status
	h.billBody = body
	h.billMu.Unlock()
}

func (h *e2eHarness) NewScheduler(mutateCfg func(*config.Config)) *Scheduler {
	h.t.Helper()
	cfg := h.gh.Config
	cfg.FlyOrg = "my-fly-org"
	cfg.FlyMonthlyBudgetCents = 1800
	cfg.MaxConcurrentWorkers = 2
	cfg.TurnTimeout = 20 * time.Minute
	if mutateCfg != nil {
		mutateCfg(&cfg)
	}

	billSrc, err := billing.NewHTTPSource(h.billServer.URL+"/usage", "billing-token", h.billServer.Client().Transport)
	if err != nil {
		h.t.Fatal(err)
	}
	bill := billing.New(billing.Options{
		Organization:   cfg.FlyOrg,
		ThresholdCents: cfg.FlyMonthlyBudgetCents,
		Source:         billSrc,
		Now:            h.Now,
	})
	sc := sidecar.NewClient(h.sidecarFake, 5*time.Second)
	prov, err := sprites.NewProvisioner(sprites.Options{
		APIToken:              "scoped-sprites-token",
		WorkerReadToken:       "worker-read-token",
		Organization:          cfg.FlyOrg,
		CheckpointID:          "ckpt-v1",
		ControlPlaneTransport: h.spritesFake,
		Sidecar:               sc,
		Now:                   h.Now,
	})
	if err != nil {
		h.t.Fatal(err)
	}

	return NewWithOptions(h.store, cfg, Options{
		Gateway:       connectors.Gateway{Transport: h.gh},
		Billing:       bill,
		Provisioner:   prov,
		DestroyWorker: h.destroyWorker,
		Sidecar:       sc,
		Leases:        h.leases,
		Now:           h.Now,
	})
}

func (h *e2eHarness) RestartStore() {
	h.t.Helper()
	if err := h.store.Close(); err != nil {
		h.t.Fatal(err)
	}
	st, err := store.Open(h.t.Context(), h.dbPath)
	if err != nil {
		h.t.Fatal(err)
	}
	h.store = st
}

func (h *e2eHarness) CreateIssueTask(repoID, forkID int64, repoName, baseRef string, issue int) store.Task {
	h.t.Helper()
	var task store.Task
	err := h.store.WithTx(h.t.Context(), func(tx *store.Tx) error {
		var err error
		task, err = tx.CreateTask(h.t.Context(), github.Event{
			DeliveryID: "init", EventType: "issues", Action: "assigned",
			RepoID: repoID, RepoFullName: repoName, IssueNumber: issue, BaseRef: baseRef,
		}, forkID, "configured", h.Now())
		return err
	})
	if err != nil {
		h.t.Fatal(err)
	}
	return task
}

func (h *e2eHarness) QueueCodeTurn(task store.Task, dedup string, queuedAt time.Time) string {
	h.t.Helper()
	var tid string
	err := h.store.WithTx(h.t.Context(), func(tx *store.Tx) error {
		var err error
		tid, _, err = tx.QueueTurn(h.t.Context(), task.ID, store.TurnRequest{
			Event: github.Event{
				DeliveryID: dedup, EventType: "issues", Action: "assigned",
				RepoID: task.RepoID, RepoFullName: task.RepoFullName,
				IssueNumber: task.IssueNumber, BaseRef: task.BaseRef, ForkRepoID: task.ForkRepoID,
			},
			Mode: "CODE", DedupKey: dedup, ReadyAfter: queuedAt,
		}, queuedAt)
		return err
	})
	if err != nil {
		h.t.Fatal(err)
	}
	return tid
}

// e2eSpritesFake emulates api.sprites.dev/v1 for sprites-go/v2.
type e2eSpritesFake struct {
	t      *testing.T
	record func(string)

	mu           sync.Mutex
	sprites      map[string]map[string]any
	forkCalls    []string
	destroyCalls []string
	destroyErr   error
	failNextFork bool
	onFork       func(name string)
}

func newE2ESpritesFake(t *testing.T, record func(string)) *e2eSpritesFake {
	return &e2eSpritesFake{
		t:      t,
		record: record,
		sprites: map[string]map[string]any{
			"orchestrator": {
				"name": "orchestrator", "organization": "my-fly-org", "backend": "sprites_2",
				"labels": []string{"role=orchestrator"}, "status": "running",
			},
			"worker-template": {
				"name": "worker-template", "organization": "my-fly-org", "backend": "sprites_2",
				"labels": []string{"role=worker"}, "status": "cold",
			},
		},
	}
}

func (f *e2eSpritesFake) RoundTrip(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if req.Header.Get("Sprites-Api-Version") != "2026-12-01" {
		f.t.Errorf("missing Sprites-Api-Version: 2026-12-01 on %s", req.URL)
	}
	path := strings.TrimPrefix(req.URL.Path, "/v1/sprites/")
	if req.Method == http.MethodGet && !strings.Contains(path, "/") {
		f.record("sprites:GET:" + path)
		rec, ok := f.sprites[path]
		if !ok {
			return makeHTTPResp(http.StatusNotFound, `{"error":"not found"}`), nil
		}
		b, _ := json.Marshal(rec)
		return makeHTTPResp(http.StatusOK, string(b)), nil
	}
	if req.Method == http.MethodPost && strings.HasSuffix(path, "/fork") {
		var params struct {
			ID            string `json:"id"`
			NewSpriteName string `json:"new_sprite_name"`
		}
		_ = json.NewDecoder(req.Body).Decode(&params)
		f.forkCalls = append(f.forkCalls, params.NewSpriteName)
		f.record("sprites:FORK:" + params.NewSpriteName)
		if f.onFork != nil {
			f.onFork(params.NewSpriteName)
		}
		if f.failNextFork {
			f.failNextFork = false
			return nil, errors.New("simulated fork transport failure before creation")
		}
		f.sprites[params.NewSpriteName] = map[string]any{
			"name": params.NewSpriteName, "organization": "my-fly-org", "backend": "sprites_2",
			"labels": []string{"role=worker"}, "status": "cold",
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"application/x-ndjson"}},
			Body:       io.NopCloser(strings.NewReader(`{"type":"fork","sprite_name":"` + params.NewSpriteName + `"}` + "\n")),
		}, nil
	}
	return makeHTTPResp(http.StatusNotFound, `{}`), nil
}

func (f *e2eSpritesFake) destroy(_ context.Context, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.destroyCalls = append(f.destroyCalls, name)
	f.record("sprites:DESTROY:" + name)
	if f.destroyErr != nil {
		return f.destroyErr
	}
	delete(f.sprites, name)
	return nil
}

func (f *e2eSpritesFake) forkCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.forkCalls)
}

// e2eSidecarFake emulates the private sidecar HTTP service.
type e2eSidecarFake struct {
	t      *testing.T
	record func(string)

	mu                sync.Mutex
	accepted          map[string]sidecar.DispatchRequest // turnID -> dispatch
	results           map[string]sidecar.TurnResult      // turnID -> completed result
	acked             map[string]bool                    // turnID -> acked
	cancelled         map[string]int                     // turnID -> cancel request count
	dispatches        []sidecar.DispatchRequest
	dropNextDispatch  bool
	failNextDelete    bool
	sidecarRequestCnt int
	deleteCallsByTurn map[string]int
}

func newE2ESidecarFake(t *testing.T, record func(string)) *e2eSidecarFake {
	return &e2eSidecarFake{
		t:                 t,
		record:            record,
		accepted:          make(map[string]sidecar.DispatchRequest),
		results:           make(map[string]sidecar.TurnResult),
		acked:             make(map[string]bool),
		cancelled:         make(map[string]int),
		deleteCallsByTurn: make(map[string]int),
	}
}

func (s *e2eSidecarFake) CompleteTurn(res sidecar.TurnResult) {
	s.mu.Lock()
	s.results[res.TurnID] = res
	s.mu.Unlock()
}

func (s *e2eSidecarFake) RoundTrip(req *http.Request) (*http.Response, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if req.Header.Get("Authorization") != "" || req.Header.Get("Cookie") != "" {
		s.t.Errorf("credentials sent to sidecar")
	}
	s.sidecarRequestCnt++
	sprite := strings.TrimSuffix(strings.TrimPrefix(req.URL.Host, "sidecar--"), ".sprite.internal")

	switch {
	case req.Method == http.MethodGet && req.URL.Path == "/readyz":
		s.record("sidecar:READY:" + sprite)
		return makeHTTPResp(http.StatusNoContent, ""), nil

	case req.Method == http.MethodPost && req.URL.Path == "/internal/v1/turns":
		var dr sidecar.DispatchRequest
		if err := json.NewDecoder(req.Body).Decode(&dr); err != nil {
			return makeHTTPResp(http.StatusBadRequest, ""), nil
		}
		s.record("sidecar:DISPATCH:" + sprite + ":" + dr.TurnID)
		s.dispatches = append(s.dispatches, dr)
		if s.dropNextDispatch {
			s.dropNextDispatch = false
			return nil, errors.New("lost dispatch response before persistence")
		}
		if s.acked[dr.TurnID] {
			return makeHTTPResp(http.StatusGone, ""), nil
		}
		if res, ok := s.results[dr.TurnID]; ok {
			b, _ := json.Marshal(res)
			return makeHTTPResp(http.StatusOK, string(b)), nil
		}
		s.accepted[dr.TurnID] = dr
		return makeHTTPResp(http.StatusAccepted, ""), nil

	case req.Method == http.MethodGet && strings.HasSuffix(req.URL.Path, "/result"):
		turnID := strings.TrimSuffix(strings.TrimPrefix(req.URL.Path, "/internal/v1/turns/"), "/result")
		s.record("sidecar:RESULT:" + sprite + ":" + turnID)
		if s.acked[turnID] {
			return makeHTTPResp(http.StatusGone, ""), nil
		}
		if res, ok := s.results[turnID]; ok {
			b, _ := json.Marshal(res)
			return makeHTTPResp(http.StatusOK, string(b)), nil
		}
		if _, ok := s.accepted[turnID]; ok {
			return makeHTTPResp(http.StatusAccepted, ""), nil
		}
		return makeHTTPResp(http.StatusNotFound, ""), nil

	case req.Method == http.MethodPost && strings.HasSuffix(req.URL.Path, "/cancel"):
		turnID := strings.TrimSuffix(strings.TrimPrefix(req.URL.Path, "/internal/v1/turns/"), "/cancel")
		s.record("sidecar:CANCEL:" + sprite + ":" + turnID)
		s.cancelled[turnID]++
		if s.acked[turnID] {
			return makeHTTPResp(http.StatusGone, ""), nil
		}
		if res, ok := s.results[turnID]; ok {
			b, _ := json.Marshal(res)
			return makeHTTPResp(http.StatusOK, string(b)), nil
		}
		if _, ok := s.accepted[turnID]; ok {
			return makeHTTPResp(http.StatusAccepted, ""), nil
		}
		return makeHTTPResp(http.StatusNotFound, ""), nil

	case req.Method == http.MethodDelete && strings.HasPrefix(req.URL.Path, "/internal/v1/turns/"):
		turnID := strings.TrimPrefix(req.URL.Path, "/internal/v1/turns/")
		s.record("sidecar:DELETE:" + sprite + ":" + turnID)
		s.deleteCallsByTurn[turnID]++
		if s.failNextDelete {
			s.failNextDelete = false
			return nil, errors.New("simulated crash before DELETE completed")
		}
		delete(s.results, turnID)
		delete(s.accepted, turnID)
		s.acked[turnID] = true
		return makeHTTPResp(http.StatusNoContent, ""), nil
	}

	return makeHTTPResp(http.StatusNotFound, ""), nil
}

func TestE2EConcurrencyAcrossReposPerTaskSerializationAndCapacityRelease(t *testing.T) {
	ctx := t.Context()
	start := time.Date(2026, time.December, 20, 10, 0, 0, 0, time.UTC)
	h := newE2EHarness(t, start)
	sched := h.NewScheduler(nil)

	taskA := h.CreateIssueTask(12, 44, "org/current", "trunk", 1)
	taskB := h.CreateIssueTask(12, 44, "org/current", "trunk", 2)
	taskC := h.CreateIssueTask(13, 45, "org/public-repo", "main", 1)

	turnA1 := h.QueueCodeTurn(taskA, "a1", start)
	turnA2 := h.QueueCodeTurn(taskA, "a2", start.Add(1*time.Millisecond))
	turnB1 := h.QueueCodeTurn(taskB, "b1", start.Add(2*time.Millisecond))
	turnC1 := h.QueueCodeTurn(taskC, "c1", start.Add(3*time.Millisecond))
	h.Advance(time.Second)

	// Pass 1: A1 and B1 occupy the 2 global slots; A2 cannot overlap A1; C1 waits!
	if err := sched.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if occ, err := h.store.OccupiedSlots(ctx); err != nil || occ != 2 {
		t.Fatalf("occupancy = %d, %v, want 2", occ, err)
	}
	if h.leases.Active() != 0 {
		t.Fatalf("router lease leaked: %d", h.leases.Active())
	}
	if !slices.Equal(h.spritesFake.forkCalls, []string{"wk-12-1-g1", "wk-12-2-g1"}) {
		t.Fatalf("forked = %v, want wk-12-1-g1 and wk-12-2-g1 only", h.spritesFake.forkCalls)
	}
	// Verify strict call ordering for wk-12-1-g1: billing -> verify orch & template -> inspect -> fork -> verify -> readyz -> dispatch.
	wantSeq := []string{
		"billing:GET",
		"sprites:GET:orchestrator",
		"sprites:GET:worker-template",
		"sprites:GET:wk-12-1-g1",
		"sprites:FORK:wk-12-1-g1",
		"sprites:GET:wk-12-1-g1",
		"sidecar:READY:wk-12-1-g1",
		"sidecar:DISPATCH:wk-12-1-g1:" + turnA1,
	}
	h.traceMu.Lock()
	gotPrefix := slices.Clone(h.trace)
	h.traceMu.Unlock()
	if len(gotPrefix) < len(wantSeq) || !slices.Equal(gotPrefix[:len(wantSeq)], wantSeq) {
		t.Fatalf("unexpected call ordering:\ngot:  %v\nwant prefix: %v", gotPrefix, wantSeq)
	}

	// Complete A1 -> slot released -> A2 runs on the SAME active wk-12-1-g1 (no new fork), C1 still waits!
	sha1 := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	h.sidecarFake.CompleteTurn(sidecar.TurnResult{
		TurnID: turnA1, Mode: "CODE", Status: "COMPLETED", Outcome: "PUSHED", PRNumber: 101, PushedSHA: sha1,
	})
	sched.NotifyTurn(turnA1)
	if err := sched.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if h.spritesFake.forkCount() != 2 {
		t.Fatalf("expected active worker reuse for A2 without forking, forks=%v", h.spritesFake.forkCalls)
	}
	ctA2, _ := h.store.TurnWithTask(ctx, turnA2)
	ctC1, _ := h.store.TurnWithTask(ctx, turnC1)
	if ctA2.Turn.Status != "RUNNING" || ctC1.Turn.Status != "QUEUED" {
		t.Fatalf("after A1 finished: A2=%s C1=%s, want RUNNING/QUEUED", ctA2.Turn.Status, ctC1.Turn.Status)
	}

	// Complete B1 -> slot released -> C1 (repo 13) forks wk-13-1-g1 and dispatches!
	h.sidecarFake.CompleteTurn(sidecar.TurnResult{
		TurnID: turnB1, Mode: "CODE", Status: "COMPLETED", Outcome: "NO_CHANGES",
	})
	sched.NotifyTurn(turnB1)
	if err := sched.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	ctC1, _ = h.store.TurnWithTask(ctx, turnC1)
	if ctC1.Turn.Status != "RUNNING" || ctC1.Task.SpriteName != "wk-13-1-g1" {
		t.Fatalf("C1 after B1 completion = %+v / %+v", ctC1.Turn, ctC1.Task)
	}
	if !slices.Equal(h.spritesFake.forkCalls, []string{"wk-12-1-g1", "wk-12-2-g1", "wk-13-1-g1"}) {
		t.Fatalf("fork calls = %v", h.spritesFake.forkCalls)
	}
}

func TestE2EBillingOutageThresholdCrossingAndRolloverNoSideEffects(t *testing.T) {
	ctx := t.Context()
	start := time.Date(2026, time.December, 31, 23, 55, 0, 0, time.UTC)
	h := newE2EHarness(t, start)
	sched := h.NewScheduler(nil)

	task := h.CreateIssueTask(12, 44, "org/current", "trunk", 5)
	turnID := h.QueueCodeTurn(task, "ci:deadbeef", start)

	// 1. Billing outage (HTTP 503).
	h.SetBilling(http.StatusServiceUnavailable, `{"error":"down"}`)
	if err := sched.Drain(ctx); err != nil {
		t.Fatal(err)
	}

	// 2. Threshold crossing (1800 cents with large credits ignored).
	h.SetBilling(http.StatusOK, `{"organization":"my-fly-org","credits_cents":99999,"net_usage_cents":0,"period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":1800}}`)
	if err := sched.Drain(ctx); err != nil {
		t.Fatal(err)
	}

	// 3. Past midnight rollover with stale December period.
	h.SetNow(time.Date(2027, time.January, 1, 0, 0, 0, 0, time.UTC))
	h.SetBilling(http.StatusOK, `{"organization":"my-fly-org","period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":10}}`)
	if err := sched.Drain(ctx); err != nil {
		t.Fatal(err)
	}

	// Prove ZERO side effects across all 3 blocked states!
	tkAfter, _ := h.store.TaskByID(ctx, task.ID)
	ciAttempts, _, _ := h.store.TaskCIState(ctx, task.ID)
	ct, _ := h.store.TurnWithTask(ctx, turnID)
	if tkAfter.Generation != 0 || tkAfter.SpriteName != "" || ciAttempts != 0 ||
		ct.Turn.Status != "QUEUED" || !ct.Turn.DeadlineAt.IsZero() ||
		h.spritesFake.forkCount() != 0 || h.sidecarFake.sidecarRequestCnt != 0 || h.leases.Active() != 0 {
		t.Fatalf("blocked work caused side effects: task=%+v ci=%d turn=%+v forks=%d sidecar=%d leases=%d",
			tkAfter, ciAttempts, ct.Turn, h.spritesFake.forkCount(), h.sidecarFake.sidecarRequestCnt, h.leases.Active())
	}

	// 4. Billing rolls over to January (0 cents) -> reserves, forks, dispatches, completes and charges CI once!
	h.SetBilling(http.StatusOK, `{"organization":"my-fly-org","period":{"start":"2027-01-01T00:00:00Z","end":"2027-02-01T00:00:00Z","usage_cents":0}}`)
	if err := sched.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	sha := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	h.sidecarFake.CompleteTurn(sidecar.TurnResult{
		TurnID: turnID, Mode: "CODE", Status: "COMPLETED", Outcome: "PUSHED", PRNumber: 77, PushedSHA: sha, CIRepairRan: true,
	})
	sched.NotifyTurn(turnID)
	if err := sched.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	ciAttempts, _, _ = h.store.TaskCIState(ctx, task.ID)
	if ciAttempts != 1 || !h.sidecarFake.acked[turnID] {
		t.Fatalf("after rollover completion: ciAttempts=%d acked=%v", ciAttempts, h.sidecarFake.acked[turnID])
	}
}

func TestE2EGitHubRevocationAndForkChangesAllowRetrievalCancelAndCleanup(t *testing.T) {
	ctx := t.Context()
	start := time.Date(2026, time.December, 20, 12, 0, 0, 0, time.UTC)
	h := newE2EHarness(t, start)
	sched := h.NewScheduler(func(c *config.Config) {
		c.MaxConcurrentWorkers = 4
	})

	// Admitted turns on public repo 13 (one will complete, one will expire and cancel).
	pub1 := h.CreateIssueTask(13, 45, "org/public-repo", "main", 1)
	pub2 := h.CreateIssueTask(13, 45, "org/public-repo", "main", 2)
	tComplete := h.QueueCodeTurn(pub1, "pub-1", start)
	tExpire := h.QueueCodeTurn(pub2, "pub-2", start)
	if err := sched.Drain(ctx); err != nil {
		t.Fatal(err)
	}

	// Now queue new work on public repo 13 AND private repo 12.
	pub3 := h.CreateIssueTask(13, 45, "org/public-repo", "main", 3)
	tBlockedPublic := h.QueueCodeTurn(pub3, "pub-3", start.Add(time.Second))
	priv := h.CreateIssueTask(12, 44, "org/current", "trunk", 1)
	tBlockedFork := h.QueueCodeTurn(priv, "priv-1", start.Add(time.Second))

	// 1. Revoke explicit grant on public repo 13 (while repositories/13 stays publicly readable!)
	h.gh.SetRoute("user/repos/1", `[]`)
	// 2. Change fork 44 visibility to public (upstream 12 is private).
	h.gh.SetRoute("repositories/44", `{"id":44,"name":"current","owner":{"login":"HELPER","id":99},"parent":{"id":12},"visibility":"public","permissions":{"push":true},"default_branch":"trunk"}`)

	// Advance past tExpire's 20-minute deadline and mark tComplete ready!
	h.Advance(25 * time.Minute)
	h.sidecarFake.CompleteTurn(sidecar.TurnResult{
		TurnID: tComplete, Mode: "CODE", Status: "COMPLETED", Outcome: "NO_CHANGES",
	})

	forksBefore := h.spritesFake.forkCount()
	if err := sched.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if h.spritesFake.forkCount() != forksBefore {
		t.Fatalf("blocked turns forked unexpected workers: %v", h.spritesFake.forkCalls)
	}

	// Blocked turns stayed QUEUED with exact deferral reasons.
	defPub, _ := h.store.TurnDeferral(ctx, tBlockedPublic)
	defFork, _ := h.store.TurnDeferral(ctx, tBlockedFork)
	if defPub.Reason != DeferralGitHubAccessDenied || defFork.Reason != DeferralGitHubForkDenied {
		t.Fatalf("deferrals = %q, %q", defPub.Reason, defFork.Reason)
	}

	// Meanwhile: tComplete WAS retrieved, committed & DELETEd; tExpire WAS cancelled!
	ctComp, _ := h.store.TurnWithTask(ctx, tComplete)
	if ctComp.Turn.Status != "COMPLETED" || !h.sidecarFake.acked[tComplete] {
		t.Fatalf("retrieval/ack blocked by GitHub revocation: turn=%+v acked=%v", ctComp.Turn, h.sidecarFake.acked[tComplete])
	}
	if h.sidecarFake.cancelled[tExpire] != 1 {
		t.Fatalf("expired turn not cancelled after GitHub revocation: cancels=%d", h.sidecarFake.cancelled[tExpire])
	}

	// 3. Also verify changed fork identity (wrong parent ID) still withholds admission.
	h.gh.SetRoute("repositories/44", `{"id":44,"name":"current","owner":{"login":"HELPER","id":99},"parent":{"id":999},"visibility":"private","permissions":{"push":true},"default_branch":"trunk"}`)
	if err := sched.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if h.spritesFake.forkCount() != forksBefore {
		t.Fatalf("changed fork parent was admitted: %v", h.spritesFake.forkCalls)
	}
}

func TestE2ERestartAfterReservationLostDispatchAndResultCommit(t *testing.T) {
	ctx := t.Context()
	start := time.Date(2026, time.December, 20, 14, 0, 0, 0, time.UTC)
	h := newE2EHarness(t, start)

	task := h.CreateIssueTask(12, 44, "org/current", "trunk", 7)
	turnID := h.QueueCodeTurn(task, "r-1", start)

	// Crash 1: Fail fork right after reservation is persisted!
	h.spritesFake.failNextFork = true
	sched1 := h.NewScheduler(nil)
	if err := sched1.Drain(ctx); err == nil {
		t.Fatal("expected fork failure after reservation")
	}
	tkMid, _ := h.store.TaskByID(ctx, task.ID)
	if tkMid.SpriteName != "wk-12-7-g1" || tkMid.Generation != 1 || tkMid.State != "PROVISIONING" {
		t.Fatalf("reservation not persisted before fork: %+v", tkMid)
	}

	// Restart 1 -> recovers unfinished fork (reuses wk-12-7-g1), then loses first dispatch response!
	h.RestartStore()
	h.Advance(time.Minute)
	h.sidecarFake.dropNextDispatch = true
	sched2 := h.NewScheduler(nil)
	if err := sched2.Drain(ctx); err == nil {
		t.Fatal("expected lost dispatch response error")
	}
	wantDeadline := h.Now().Add(20 * time.Minute)

	// Restart 2 with CHANGED TurnTimeout (60m) -> recovers uncertain dispatch (GET /result -> 404),
	// resends with same turn_id, same wk-12-7-g1, and UNCHANGED 20m deadline!
	h.RestartStore()
	h.Advance(2 * time.Minute)
	sched3 := h.NewScheduler(func(c *config.Config) {
		c.TurnTimeout = 60 * time.Minute
	})
	if err := sched3.Drain(ctx); err != nil {
		t.Fatalf("recovery after lost dispatch failed: %v", err)
	}
	if len(h.sidecarFake.dispatches) != 2 ||
		h.sidecarFake.dispatches[1].TurnID != turnID ||
		!h.sidecarFake.dispatches[1].DeadlineAt.Equal(wantDeadline) {
		t.Fatalf("dispatches = %+v, want unchanged deadline %v", h.sidecarFake.dispatches, wantDeadline)
	}

	// Crash 3: Worker completes, result commits, then DELETE fails!
	sha := "cccccccccccccccccccccccccccccccccccccccc"
	h.sidecarFake.CompleteTurn(sidecar.TurnResult{
		TurnID: turnID, Mode: "CODE", Status: "COMPLETED", Outcome: "PUSHED", PRNumber: 42, PushedSHA: sha, CIRepairRan: true,
	})
	h.sidecarFake.failNextDelete = true
	sched3.NotifyTurn(turnID)
	if err := sched3.Drain(ctx); err == nil {
		t.Fatal("expected DELETE failure after commit")
	}

	// Restart 3 -> drains pending_acks and sends DELETE WITHOUT reapplying result!
	h.RestartStore()
	sched4 := h.NewScheduler(nil)
	if err := sched4.Drain(ctx); err != nil {
		t.Fatalf("drain pending ack after restart failed: %v", err)
	}

	finalTask, _ := h.store.TaskByID(ctx, task.ID)
	ciAttempts, _, _ := h.store.TaskCIState(ctx, task.ID)
	if finalTask.SpriteName != "wk-12-7-g1" || finalTask.Generation != 1 ||
		finalTask.IssueNumber != 7 || finalTask.PRNumber != 42 ||
		finalTask.LastPushedSHA != sha || ciAttempts != 1 || !h.sidecarFake.acked[turnID] {
		t.Fatalf("final state mismatch: task=%+v ci=%d acked=%v", finalTask, ciAttempts, h.sidecarFake.acked[turnID])
	}
	if h.sidecarFake.deleteCallsByTurn[turnID] != 2 {
		t.Fatalf("DELETE attempts = %d, want 2 (1 failed + 1 succeeded)", h.sidecarFake.deleteCallsByTurn[turnID])
	}
}

func TestE2EClosureRacingDispatchAndPendingDeletionCapacity(t *testing.T) {
	ctx := t.Context()
	start := time.Date(2026, time.December, 20, 16, 0, 0, 0, time.UTC)
	h := newE2EHarness(t, start)

	h.destroyWorker = h.spritesFake.destroy
	h.spritesFake.destroyErr = errors.New("destroy unavailable")

	// Task 1 has PR #50 linked; PR closes mid-fork (racing dispatch)!
	task1 := h.CreateIssueTask(12, 44, "org/current", "trunk", 1)
	if err := h.store.WithTx(ctx, func(tx *store.Tx) error {
		return tx.LinkPR(ctx, task1.ID, 50, start)
	}); err != nil {
		t.Fatal(err)
	}
	turn1 := h.QueueCodeTurn(task1, "race-1", start)

	h.spritesFake.onFork = func(name string) {
		if name == "wk-12-1-g1" {
			_, _ = h.store.RecordDelivery(ctx, github.Event{
				DeliveryID: "close-race-50", EventType: "pull_request", Action: "closed",
				RepoID: 12, PRNumber: 50,
			}, start.Add(time.Second))
		}
	}

	sched := h.NewScheduler(nil)
	_ = sched.Drain(ctx) // EnsureReady returns ErrTaskDestroyed

	// Verify dispatch NEVER reached wk-12-1-g1!
	if len(h.sidecarFake.dispatches) != 0 {
		t.Fatalf("closed task reached sidecar dispatch: %+v", h.sidecarFake.dispatches)
	}

	// Recovery finalizes the undispatched closed turn, but failed deletion still holds a slot.
	if err := sched.Recover(ctx); !errors.Is(err, h.spritesFake.destroyErr) {
		t.Fatalf("failed deletion: %v", err)
	}
	ct1, _ := h.store.TurnWithTask(ctx, turn1)
	if ct1.Task.State != "DESTROYED" || ct1.Task.SpriteName != "wk-12-1-g1" || ct1.Turn.Status != "SUPERSEDED" {
		t.Fatalf("closed task state = %+v / %+v", ct1.Task, ct1.Turn)
	}
	if occ, _ := h.store.OccupiedSlots(ctx); occ != 1 {
		t.Fatalf("pending deletion occupancy = %d, want 1", occ)
	}

	// Queue Task 2 and Task 3: with max_concurrent_workers=2 and 1 pending deletion,
	// ONLY Task 2 can run; Task 3 must wait!
	task2 := h.CreateIssueTask(12, 44, "org/current", "trunk", 2)
	task3 := h.CreateIssueTask(12, 44, "org/current", "trunk", 3)
	turn2 := h.QueueCodeTurn(task2, "t2", start.Add(2*time.Second))
	turn3 := h.QueueCodeTurn(task3, "t3", start.Add(3*time.Second))
	h.Advance(5 * time.Second)

	if err := sched.Drain(ctx); !errors.Is(err, h.spritesFake.destroyErr) {
		t.Fatalf("failed deletion: %v", err)
	}
	ct2, _ := h.store.TurnWithTask(ctx, turn2)
	ct3, _ := h.store.TurnWithTask(ctx, turn3)
	if ct2.Turn.Status != "RUNNING" || ct3.Turn.Status != "QUEUED" {
		t.Fatalf("with pending deletion slot: t2=%s t3=%s, want RUNNING/QUEUED", ct2.Turn.Status, ct3.Turn.Status)
	}

	// Reopen DB: pending deletion slot STILL holds capacity!
	h.RestartStore()
	sched2 := h.NewScheduler(nil)
	if occ, _ := h.store.OccupiedSlots(ctx); occ != 2 {
		t.Fatalf("reopened occupancy = %d, want 2", occ)
	}

	// Successful retry frees a slot for Task 3 in the same pass.
	h.spritesFake.destroyErr = nil
	if err := sched2.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	ct3, _ = h.store.TurnWithTask(ctx, turn3)
	if ct3.Turn.Status != "RUNNING" || ct3.Task.SpriteName != "wk-12-3-g1" {
		t.Fatalf("Task 3 after pending deletion cleared = %+v / %+v", ct3.Turn, ct3.Task)
	}
}
