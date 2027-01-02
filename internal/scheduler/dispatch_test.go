//go:build integration

package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/lease"
	"github.com/dkh/mylca/internal/sidecar"
	"github.com/dkh/mylca/internal/store"
	"github.com/dkh/mylca/internal/testgithub"
)

type stubProvisioner struct {
	mu      sync.Mutex
	calls   []store.WorkerReservation
	onReady func(ctx context.Context, st *store.Store, res store.WorkerReservation) error
}

func (p *stubProvisioner) EnsureReady(ctx context.Context, st *store.Store, res store.WorkerReservation) error {
	p.mu.Lock()
	p.calls = append(p.calls, res)
	fn := p.onReady
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx, st, res)
	}
	if res.NeedsFork {
		return st.ActivateWorker(ctx, res.TaskID, res.SpriteName, res.Generation, time.Now().UTC())
	}
	return nil
}

type fakeDispatchTransport struct {
	t           *testing.T
	mu          sync.Mutex
	requests    []sidecar.DispatchRequest
	hosts       []string
	wokeWorkers map[string]int
	handler     func(host string, req sidecar.DispatchRequest, attempt int) (int, string, error)
}

func (f *fakeDispatchTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if req.Header.Get("Authorization") != "" || req.Header.Get("Cookie") != "" {
		f.t.Errorf("credentials sent to sidecar: %v", req.Header)
	}
	if f.wokeWorkers == nil {
		f.wokeWorkers = make(map[string]int)
	}
	f.wokeWorkers[req.URL.Host]++

	var payload sidecar.DispatchRequest
	if req.Method == http.MethodPost && req.URL.Path == "/internal/v1/turns" {
		if err := json.NewDecoder(req.Body).Decode(&payload); err != nil {
			f.t.Errorf("decode dispatch request: %v", err)
		}
		f.requests = append(f.requests, payload)
		f.hosts = append(f.hosts, req.URL.Host)
	}

	attempt := len(f.requests)
	status, body, err := http.StatusAccepted, "", error(nil)
	if f.handler != nil {
		status, body, err = f.handler(req.URL.Host, payload, attempt)
	}
	if err != nil {
		return nil, err
	}
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(bytes.NewBufferString(body)),
	}, nil
}

func TestDispatchDroppedResponseRestartPreservesDeadlineAndReleasesLease(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "state.db")
	st, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}

	gh := testgithub.New(t)
	now := time.Date(2026, time.December, 16, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	bill := &dynamicBilling{
		org: "my-org", threshold: 1800, now: nowFn,
		body: `{"organization":"my-org","period":{"start":"2026-12-01T00:00:00Z","end":"2027-01-01T00:00:00Z","usage_cents":100}}`,
	}
	leaseRunner := &fakeLeaseRunner{}
	leases, err := lease.New(lease.Options{TTL: 10 * time.Minute, RenewEvery: 3 * time.Minute, Runner: leaseRunner})
	if err != nil {
		t.Fatal(err)
	}

	var beforeDispatchChecked bool
	var turnID string
	tr := &fakeDispatchTransport{
		t: t,
		handler: func(host string, req sidecar.DispatchRequest, attempt int) (int, string, error) {
			if attempt == 1 {
				// Verify dispatched_at and deadline_at were persisted BEFORE first HTTP send!
				ct, err := st.TurnWithTask(ctx, req.TurnID)
				if err != nil {
					t.Errorf("read turn during first send: %v", err)
				}
				if !ct.Turn.DispatchedAt.Equal(now) || !ct.Turn.DeadlineAt.Equal(now.Add(20*time.Minute)) {
					t.Errorf("persisted timestamps = %v / %v, want %v / %v",
						ct.Turn.DispatchedAt, ct.Turn.DeadlineAt, now, now.Add(20*time.Minute))
				}
				beforeDispatchChecked = true
				return 0, "", errors.New("dropped TCP response")
			}
			// Second attempt wakes sleeping Worker and returns 202 Accepted.
			return http.StatusAccepted, "", nil
		},
	}

	// Queue one coding turn.
	if err := st.WithTx(ctx, func(tx *store.Tx) error {
		task, err := tx.CreateTask(ctx, github.Event{
			DeliveryID: "del-1", EventType: "issues", Action: "assigned",
			RepoID: 12, RepoFullName: "org/current", IssueNumber: 7, BaseRef: "trunk",
		}, 44, "configured", now)
		if err != nil {
			return err
		}
		turnID, _, err = tx.QueueTurn(ctx, task.ID, store.TurnRequest{
			Event: github.Event{
				DeliveryID: "del-1", EventType: "issues", Action: "assigned",
				RepoID: 12, RepoFullName: "org/current", IssueNumber: 7, BaseRef: "trunk",
			},
			Mode: "CODE", DedupKey: "del-1",
		}, now)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	sched1 := NewWithOptions(st, gh.Config, Options{
		Gateway:     connectors.Gateway{Transport: gh},
		Billing:     bill,
		Provisioner: &stubProvisioner{},
		Sidecar:     sidecar.NewClient(tr, 5*time.Second),
		Leases:      leases,
		Now:         nowFn,
	})

	// First pass admits and attempts dispatch, hitting dropped response.
	if err := sched1.Drain(ctx); err == nil {
		t.Fatal("expected dropped dispatch error")
	}
	if !beforeDispatchChecked {
		t.Fatal("expected dispatch to reach sidecar after persisting timestamps")
	}
	// Router releases local lease when idle even after an ambiguous send!
	if leases.Active() != 0 {
		t.Fatalf("local lease leaked after failed dispatch: active=%d", leases.Active())
	}
	// Slot remains occupied and turn stays RUNNING with original deadline.
	if occ, err := st.OccupiedSlots(ctx); err != nil || occ != 1 {
		t.Fatalf("occupancy after ambiguous dispatch = %d, %v, want 1", occ, err)
	}

	// Simulate router restart with a DIFFERENT TurnTimeout (45m instead of 20m) and 3m later!
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st, err = store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })

	later := now.Add(3 * time.Minute)
	cfg2 := gh.Config
	cfg2.TurnTimeout = 45 * time.Minute
	sched2 := NewWithOptions(st, cfg2, Options{
		Gateway:     connectors.Gateway{Transport: gh},
		Billing:     bill,
		Provisioner: &stubProvisioner{},
		Sidecar:     sidecar.NewClient(tr, 5*time.Second),
		Leases:      leases,
		Now:         func() time.Time { return later },
	})

	out, err := sched2.DispatchTurn(ctx, turnID)
	if err != nil || out.Status != sidecar.DispatchAccepted {
		t.Fatalf("retry dispatch after restart = %+v, %v, want DispatchAccepted", out, err)
	}
	if leases.Active() != 0 {
		t.Fatalf("local lease held while Worker runs: active=%d", leases.Active())
	}
	if len(tr.requests) != 2 {
		t.Fatalf("dispatch requests = %d, want 2", len(tr.requests))
	}
	req1, req2 := tr.requests[0], tr.requests[1]
	wantDeadline := now.Add(20 * time.Minute)
	if req1.TurnID != turnID || req2.TurnID != turnID ||
		!req1.DeadlineAt.Equal(wantDeadline) || !req2.DeadlineAt.Equal(wantDeadline) ||
		req1.Event.ForkRepoID != 44 || req2.Event.ForkRepoID != 44 ||
		req2.Model != "configured" || tr.hosts[1] != "sidecar--wk-12-7-g1.sprite.internal" {
		t.Fatalf("dispatches mismatch:\nreq1=%+v\nreq2=%+v\nhosts=%v", req1, req2, tr.hosts)
	}
}

func TestDispatchHandlesCompletedAckedAndCancelledTurns(t *testing.T) {
	ctx := t.Context()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })

	gh := testgithub.New(t)
	now := time.Date(2026, time.December, 16, 13, 0, 0, 0, time.UTC)

	// Create 3 tasks for 200 OK, 410 Gone, and PR_CLOSED-before-dispatch.
	mkTurn := func(issue int, key string) (store.Task, string) {
		var tk store.Task
		var tid string
		err := st.WithTx(ctx, func(tx *store.Tx) error {
			var err error
			tk, err = tx.CreateTask(ctx, github.Event{
				DeliveryID: key, EventType: "issues", Action: "assigned",
				RepoID: 12, RepoFullName: "org/current", IssueNumber: issue, BaseRef: "trunk",
			}, 44, "configured", now)
			if err != nil {
				return err
			}
			tid, _, err = tx.QueueTurn(ctx, tk.ID, store.TurnRequest{
				Event: github.Event{
					DeliveryID: key, EventType: "issues", Action: "assigned",
					RepoID: 12, RepoFullName: "org/current", IssueNumber: issue, BaseRef: "trunk", ForkRepoID: 44,
				},
				Mode: "CODE", DedupKey: key,
			}, now)
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.ClaimTurn(ctx, tid, tk, "", 10, now); err != nil {
			t.Fatal(err)
		}
		return tk, tid
	}

	_, t200 := mkTurn(1, "k200")
	_, t410 := mkTurn(2, "k410")
	tkClosed, tClosed := mkTurn(3, "kClosed")
	if err := st.WithTx(ctx, func(tx *store.Tx) error {
		return tx.LinkPR(ctx, tkClosed.ID, 88, now)
	}); err != nil {
		t.Fatal(err)
	}

	sha := "0123456789abcdef0123456789abcdef01234567"
	var gotCompleted, gotAcked string
	tr := &fakeDispatchTransport{
		t: t,
		handler: func(_ string, req sidecar.DispatchRequest, _ int) (int, string, error) {
			if req.TurnID == t200 {
				return http.StatusOK, `{"turn_id":"` + t200 + `","mode":"CODE","status":"COMPLETED","outcome":"PUSHED","pr_number":15,"pushed_sha":"` + sha + `"}`, nil
			}
			if req.TurnID == t410 {
				return http.StatusGone, "", nil
			}
			t.Errorf("unexpected dispatch for %q", req.TurnID)
			return http.StatusInternalServerError, "", nil
		},
	}

	sched := NewWithOptions(st, gh.Config, Options{
		Gateway:     connectors.Gateway{Transport: gh},
		Provisioner: &stubProvisioner{},
		Sidecar:     sidecar.NewClient(tr, 5*time.Second),
		Now:         func() time.Time { return now },
	})
	sched.onCompletedResult = func(_ context.Context, turnID, _ string, res sidecar.TurnResult) error {
		gotCompleted = turnID + ":" + res.PushedSHA
		return nil
	}
	sched.onAlreadyAcked = func(_ context.Context, turnID, _ string) error {
		gotAcked = turnID
		return nil
	}

	// 1. 200 OK already stored result.
	out, err := sched.DispatchTurn(ctx, t200)
	if err != nil || out.Status != sidecar.DispatchCompleted || gotCompleted != t200+":"+sha {
		t.Fatalf("200 dispatch = %+v, %v, gotCompleted=%q", out, err, gotCompleted)
	}

	// 2. 410 Gone already acknowledged.
	out, err = sched.DispatchTurn(ctx, t410)
	if err != nil || out.Status != sidecar.DispatchAcknowledged || gotAcked != t410 {
		t.Fatalf("410 dispatch = %+v, %v, gotAcked=%q", out, err, gotAcked)
	}

	// 3. PR closed before dispatch: never reaches sidecar!
	if _, err := st.RecordDelivery(ctx, github.Event{
		DeliveryID: "close-88", EventType: "pull_request", Action: "closed",
		RepoID: 12, PRNumber: 88,
	}, now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := sched.DispatchTurn(ctx, tClosed); !errors.Is(err, store.ErrTaskDestroyed) && !errors.Is(err, store.ErrDispatchCancelled) {
		t.Fatalf("closed turn dispatch err = %v, want destroyed/cancelled", err)
	}
	if len(tr.requests) != 2 {
		t.Fatalf("closed turn reached sidecar: requests=%d", len(tr.requests))
	}
}
