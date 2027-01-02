//go:build integration

package scheduler

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/sidecar"
	"github.com/dkh/mylca/internal/store"
	"github.com/dkh/mylca/internal/testgithub"
)

type fakeRecoverySidecar struct {
	t *testing.T

	mu          sync.Mutex
	unreachable bool
	getStatus   int
	getBody     string
	cancelState int
	cancelBody  string

	calls      []string
	dispatches []sidecar.DispatchRequest
}

func (f *fakeRecoverySidecar) RoundTrip(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if req.Header.Get("Authorization") != "" || req.Header.Get("Cookie") != "" {
		f.t.Errorf("credentials sent to sidecar")
	}
	f.calls = append(f.calls, req.Method+" "+req.URL.Path)

	if f.unreachable {
		return nil, errors.New("worker unreachable")
	}

	switch {
	case req.Method == http.MethodGet && strings.HasSuffix(req.URL.Path, "/result"):
		return makeHTTPResp(f.getStatus, f.getBody), nil
	case req.Method == http.MethodPost && strings.HasSuffix(req.URL.Path, "/cancel"):
		return makeHTTPResp(f.cancelState, f.cancelBody), nil
	case req.Method == http.MethodPost && req.URL.Path == "/internal/v1/turns":
		var dr sidecar.DispatchRequest
		if err := json.NewDecoder(req.Body).Decode(&dr); err != nil {
			f.t.Errorf("decode dispatch: %v", err)
		}
		f.dispatches = append(f.dispatches, dr)
		return makeHTTPResp(http.StatusAccepted, ""), nil
	case req.Method == http.MethodDelete && strings.HasPrefix(req.URL.Path, "/internal/v1/turns/"):
		return makeHTTPResp(http.StatusNoContent, ""), nil
	default:
		return makeHTTPResp(http.StatusNotFound, ""), nil
	}
}

func makeHTTPResp(status int, body string) *http.Response {
	if status == 0 {
		status = http.StatusOK
	}
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(bytes.NewBufferString(body)),
	}
}

func TestRecoverUnreachableAcrossDeadlineDelayedTerminationAndRestartAfterCancel(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "state.db")
	st, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}

	gh := testgithub.New(t)
	// Revoke GitHub access AND fail billing to prove retrieval and cancellation still work!
	gh.SetRoute("repositories/12", "missing")
	now := time.Date(2026, time.December, 18, 10, 0, 0, 0, time.UTC)
	_, turnID, _ := setupRunningTurn(t, st, 7, "d1", now)

	billOutage := &dynamicBilling{
		org: "my-org", threshold: 1800, now: func() time.Time { return now },
		err: errors.New("billing down"),
	}
	sc := &fakeRecoverySidecar{t: t, unreachable: true}

	// Advance past the 20-minute deadline while Worker is unreachable.
	now = now.Add(25 * time.Minute)
	sched1 := NewWithOptions(st, gh.Config, Options{
		Gateway: connectors.Gateway{Transport: gh},
		Billing: billOutage,
		Sidecar: sidecar.NewClient(sc, 5*time.Second),
		Now:     func() time.Time { return now },
	})

	if err := sched1.Recover(ctx); err == nil {
		t.Fatal("expected unreachable error")
	}
	// Slot MUST stay occupied while Worker is unreachable past deadline!
	if occ, err := st.OccupiedSlots(ctx); err != nil || occ != 1 {
		t.Fatalf("slot released while Worker unreachable past deadline: occ=%d err=%v", occ, err)
	}

	// Worker becomes reachable, still running (202 on GET /result), cancel accepted (202) -> delayed termination!
	sc.mu.Lock()
	sc.unreachable = false
	sc.getStatus = http.StatusAccepted
	sc.cancelState = http.StatusAccepted
	sc.mu.Unlock()

	if err := sched1.Recover(ctx); err != nil {
		t.Fatalf("recover cancel request failed: %v", err)
	}
	// Termination is not yet confirmed -> slot STILL occupied!
	if occ, err := st.OccupiedSlots(ctx); err != nil || occ != 1 {
		t.Fatalf("slot released before termination confirmed: occ=%d err=%v", occ, err)
	}

	// Simulate router restart after cancellation request.
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st, err = store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })

	// Worker now confirms termination and publishes TIMED_OUT result on GET /result!
	sc.mu.Lock()
	sc.getStatus = http.StatusOK
	sc.getBody = `{"turn_id":"` + turnID + `","mode":"CODE","status":"TIMED_OUT","error":"turn deadline exceeded"}`
	sc.mu.Unlock()

	sched2 := NewWithOptions(st, gh.Config, Options{
		Gateway: connectors.Gateway{Transport: gh},
		Billing: billOutage,
		Sidecar: sidecar.NewClient(sc, 5*time.Second),
		Now:     func() time.Time { return now.Add(time.Minute) },
	})
	if err := sched2.Recover(ctx); err != nil {
		t.Fatalf("recover after restart failed: %v", err)
	}
	// Now termination is confirmed: turn FAILED, DELETE sent, slot released, zero resends!
	if occ, err := st.OccupiedSlots(ctx); err != nil || occ != 0 {
		t.Fatalf("slot not released after confirmed termination: occ=%d err=%v", occ, err)
	}
	ct, err := st.TurnWithTask(ctx, turnID)
	if err != nil || ct.Turn.Status != "FAILED" {
		t.Fatalf("turn after confirmed timeout = %+v, %v", ct.Turn, err)
	}
	if len(sc.dispatches) != 0 {
		t.Fatalf("expired/cancelled turn was re-dispatched: %+v", sc.dispatches)
	}
}

func TestRecoverLostCallbackAndUncertainDispatchRetry(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, time.December, 18, 12, 0, 0, 0, time.UTC)

	t.Run("completed work with lost callback retrieved before resend even with billing down and GitHub revoked", func(t *testing.T) {
		st, err := store.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { st.Close() })

		gh := testgithub.New(t)
		gh.SetRoute("repositories/12", "missing") // revoked!
		task, turnID, _ := setupRunningTurn(t, st, 8, "lost-cb", now)
		sha := "2222222222222222222222222222222222222222"

		sc := &fakeRecoverySidecar{
			t:         t,
			getStatus: http.StatusOK,
			getBody:   `{"turn_id":"` + turnID + `","mode":"CODE","status":"COMPLETED","outcome":"PUSHED","pr_number":33,"pushed_sha":"` + sha + `"}`,
		}
		sched := NewWithOptions(st, gh.Config, Options{
			Gateway: connectors.Gateway{Transport: gh},
			Billing: &dynamicBilling{org: "my-org", err: errors.New("down"), now: func() time.Time { return now }},
			Sidecar: sidecar.NewClient(sc, 5*time.Second),
			Now:     func() time.Time { return now.Add(2 * time.Minute) },
		})

		if err := sched.Recover(ctx); err != nil {
			t.Fatalf("Recover lost callback failed: %v", err)
		}
		if len(sc.dispatches) != 0 {
			t.Fatalf("completed turn was resent: %+v", sc.dispatches)
		}
		updated, err := st.TaskByID(ctx, task.ID)
		if err != nil || updated.PRNumber != 33 || updated.LastPushedSHA != sha {
			t.Fatalf("lost callback outcome not committed: %+v", updated)
		}
		if occ, err := st.OccupiedSlots(ctx); err != nil || occ != 0 {
			t.Fatalf("slot not freed: occ=%d err=%v", occ, err)
		}
	})

	t.Run("uncertain dispatch 404 checks live GitHub before retrying with original ID and deadline", func(t *testing.T) {
		st, err := store.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { st.Close() })

		gh := testgithub.New(t)
		_, turnID, _ := setupRunningTurn(t, st, 9, "uncertain", now)

		sc := &fakeRecoverySidecar{t: t, getStatus: http.StatusNotFound}
		cfg := gh.Config
		cfg.TurnTimeout = 90 * time.Minute // changed config must NOT alter frozen deadline!
		sched := NewWithOptions(st, cfg, Options{
			Gateway: connectors.Gateway{Transport: gh},
			Sidecar: sidecar.NewClient(sc, 5*time.Second),
			Now:     func() time.Time { return now.Add(5 * time.Minute) },
		})

		// First: revoke fork visibility -> recovery must NOT resend!
		gh.SetRoute("repositories/44", `{"id":44,"name":"current","owner":{"id":99,"login":"helper"},"parent":{"id":12},"visibility":"public","permissions":{"push":true},"default_branch":"trunk"}`)
		if err := sched.Recover(ctx); err != nil {
			t.Fatal(err)
		}
		if len(sc.dispatches) != 0 {
			t.Fatalf("resent turn despite revoked fork visibility: %+v", sc.dispatches)
		}

		// Restore fork visibility -> recovery resends with original turn_id and original 20m deadline!
		gh.SetRoute("repositories/44", testgithub.Fork)
		if err := sched.Recover(ctx); err != nil {
			t.Fatal(err)
		}
		if len(sc.dispatches) != 1 || sc.dispatches[0].TurnID != turnID || !sc.dispatches[0].DeadlineAt.Equal(now.Add(20*time.Minute)) {
			t.Fatalf("unexpected retry dispatch: %+v", sc.dispatches)
		}
	})

	t.Run("unfinished fork before first dispatch resumes with same reserved generation", func(t *testing.T) {
		st, err := store.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { st.Close() })

		gh := testgithub.New(t)
		var tk store.Task
		var tid string
		if err := st.WithTx(ctx, func(tx *store.Tx) error {
			var err error
			tk, err = tx.CreateTask(ctx, github.Event{
				DeliveryID: "pre-fork", EventType: "issues", Action: "assigned",
				RepoID: 12, RepoFullName: "org/current", IssueNumber: 12, BaseRef: "trunk",
			}, 44, "configured", now)
			if err != nil {
				return err
			}
			tid, _, err = tx.QueueTurn(ctx, tk.ID, store.TurnRequest{
				Event: github.Event{
					DeliveryID: "pre-fork", EventType: "issues", Action: "assigned",
					RepoID: 12, RepoFullName: "org/current", IssueNumber: 12, BaseRef: "trunk", ForkRepoID: 44,
				},
				Mode: "CODE", DedupKey: "pre-fork",
			}, now)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := st.ClaimTurn(ctx, tid, tk, "", 2, now); err != nil {
			t.Fatal(err)
		}
		// Reserve wk-12-12-g1, then simulate crash before fork/activation/dispatch.
		res, err := st.ReserveWorker(ctx, tk.ID, now)
		if err != nil || res.SpriteName != "wk-12-12-g1" {
			t.Fatalf("reserve = %+v, %v", res, err)
		}

		prov := &stubProvisioner{}
		sc := &fakeRecoverySidecar{t: t}
		sched := NewWithOptions(st, gh.Config, Options{
			Gateway:     connectors.Gateway{Transport: gh},
			Provisioner: prov,
			Sidecar:     sidecar.NewClient(sc, 5*time.Second),
			Now:         func() time.Time { return now.Add(time.Minute) },
		})

		if err := sched.Recover(ctx); err != nil {
			t.Fatalf("Recover unfinished fork failed: %v", err)
		}
		if len(prov.calls) != 1 || prov.calls[0].SpriteName != "wk-12-12-g1" || prov.calls[0].Generation != 1 {
			t.Fatalf("provisioner calls = %+v, want wk-12-12-g1 gen=1", prov.calls)
		}
		if len(sc.dispatches) != 1 || sc.dispatches[0].TurnID != tid {
			t.Fatalf("dispatches = %+v, want 1 dispatch for %q", sc.dispatches, tid)
		}
	})
}
