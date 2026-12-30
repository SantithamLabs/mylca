package sprites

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

	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/sidecar"
	"github.com/dkh/mylca/internal/store"
)

type fakeSpriteRecord struct {
	Name         string   `json:"name"`
	Organization string   `json:"organization"`
	Backend      string   `json:"backend"`
	Labels       []string `json:"labels"`
	Status       string   `json:"status"`
}

type fakeControlPlane struct {
	t *testing.T

	mu            sync.Mutex
	sprites       map[string]fakeSpriteRecord
	expectedToken string
	forkCount     int
	dropForkResp  bool
	onFork        func(template, checkpointID, newName string)
	calls         []string
}

func newFakeControlPlane(t *testing.T) *fakeControlPlane {
	t.Helper()
	return &fakeControlPlane{
		t:             t,
		expectedToken: "scoped-sprites-token",
		sprites: map[string]fakeSpriteRecord{
			"orchestrator": {
				Name: "orchestrator", Organization: "my-org", Backend: "sprites_2",
				Labels: []string{"role=orchestrator"}, Status: "running",
			},
			"worker-template": {
				Name: "worker-template", Organization: "my-org", Backend: "sprites_2",
				Labels: []string{"role=worker"}, Status: "cold",
			},
		},
	}
}

func (f *fakeControlPlane) RoundTrip(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if req.URL.Scheme != "https" || req.URL.Host != "api.sprites.dev" || !strings.HasPrefix(req.URL.Path, "/v1/") {
		f.t.Errorf("request outside api.sprites.dev/v1: %s", req.URL)
	}
	if got := req.Header.Get("Sprites-Api-Version"); got != "2026-12-01" {
		f.t.Errorf("Sprites-Api-Version = %q, want 2026-12-01", got)
	}
	path := strings.TrimPrefix(req.URL.Path, "/v1/sprites/")
	wantToken := f.expectedToken
	if req.Method == http.MethodGet && strings.HasPrefix(path, "wk-") {
		wantToken = "worker-read-token"
	}
	if req.Header.Get("Authorization") != "Bearer "+wantToken {
		return jsonResp(http.StatusForbidden, `{"error":"wrong token for Sprite operation"}`), nil
	}
	f.calls = append(f.calls, req.Method+" "+req.URL.Path)
	if req.Method == http.MethodGet && !strings.Contains(path, "/") {
		rec, ok := f.sprites[path]
		if !ok {
			return jsonResp(http.StatusNotFound, `{"error":"not found"}`), nil
		}
		b, _ := json.Marshal(rec)
		return jsonResp(http.StatusOK, string(b)), nil
	}

	if req.Method == http.MethodPost && strings.HasSuffix(path, "/fork") {
		tmpl := strings.TrimSuffix(path, "/fork")
		var params struct {
			ID            string `json:"id"`
			NewSpriteName string `json:"new_sprite_name"`
		}
		if err := json.NewDecoder(req.Body).Decode(&params); err != nil {
			return jsonResp(http.StatusBadRequest, `{"error":"bad json"}`), nil
		}
		f.forkCount++
		if f.onFork != nil {
			f.onFork(tmpl, params.ID, params.NewSpriteName)
		}
		created := fakeSpriteRecord{
			Name:         params.NewSpriteName,
			Organization: "my-org",
			Backend:      "sprites_2",
			Labels:       []string{"role=worker"},
			Status:       "cold",
		}
		f.sprites[params.NewSpriteName] = created
		if f.dropForkResp {
			return nil, errors.New("connection reset after server created fork")
		}
		ev := `{"type":"fork","sprite_name":"` + params.NewSpriteName + `"}` + "\n"
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"application/x-ndjson"}},
			Body:       io.NopCloser(strings.NewReader(ev)),
		}, nil
	}

	return jsonResp(http.StatusNotFound, `{"error":"unknown route"}`), nil
}

func jsonResp(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(bytes.NewBufferString(body)),
	}
}

type fakeSidecarTransport struct {
	t      *testing.T
	mu     sync.Mutex
	status int
	calls  []string
	onCall func(req *http.Request)
}

func (f *fakeSidecarTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if req.Header.Get("Authorization") != "" || req.Header.Get("Cookie") != "" {
		f.t.Errorf("credentials sent to sidecar: %v", req.Header)
	}
	f.calls = append(f.calls, req.Method+" "+req.URL.String())
	if f.onCall != nil {
		f.onCall(req)
	}
	code := f.status
	if code == 0 {
		code = http.StatusNoContent
	}
	return &http.Response{
		StatusCode: code,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader("")),
	}, nil
}

func (f *fakeSidecarTransport) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func newTestTaskAndReservation(t *testing.T, st *store.Store, issue int, now time.Time) (store.Task, store.WorkerReservation) {
	t.Helper()
	var task store.Task
	err := st.WithTx(t.Context(), func(tx *store.Tx) error {
		var err error
		task, err = tx.CreateTask(t.Context(), github.Event{
			DeliveryID: "d", EventType: "issues", Action: "assigned",
			RepoID: 12, RepoFullName: "org/repo", IssueNumber: issue, BaseRef: "main",
		}, 44, "gemini-flash-lite", now)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err := st.ReserveWorker(t.Context(), task.ID, now)
	if err != nil {
		t.Fatal(err)
	}
	return task, res
}

func TestProvisionerForkAndLostResponseRecovery(t *testing.T) {
	ctx := t.Context()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })

	now := time.Date(2026, time.December, 14, 9, 0, 0, 0, time.UTC)
	task, res := newTestTaskAndReservation(t, st, 7, now)

	cp := newFakeControlPlane(t)
	cp.dropForkResp = true
	var gotCheckpoint string
	cp.onFork = func(_ string, checkpointID, _ string) {
		gotCheckpoint = checkpointID
	}
	sc := &fakeSidecarTransport{t: t}

	prov, err := NewProvisioner(Options{
		APIToken:              "scoped-sprites-token",
		WorkerReadToken:       "worker-read-token",
		Organization:          "my-org",
		CheckpointID:          "ckpt-actual-v1",
		ControlPlaneTransport: cp,
		Sidecar:               sidecar.NewClient(sc, 5*time.Second),
		Now:                   func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// Fork drops its HTTP response AFTER creating the Sprite; Provisioner inspects
	// the reserved name, verifies sprites_2 + role=worker, checks /readyz, and activates!
	if err := prov.EnsureReady(ctx, st, res); err != nil {
		t.Fatalf("EnsureReady with lost fork response failed: %v", err)
	}
	if gotCheckpoint != "ckpt-actual-v1" {
		t.Fatalf("checkpoint ID = %q, want ckpt-actual-v1", gotCheckpoint)
	}
	if cp.forkCount != 1 {
		t.Fatalf("fork count = %d, want 1", cp.forkCount)
	}
	if sc.callCount() != 1 || sc.calls[0] != "GET http://sidecar--wk-12-7-g1.sprite.internal/readyz" {
		t.Fatalf("sidecar calls = %v", sc.calls)
	}
	updated, err := st.TaskByID(ctx, task.ID)
	if err != nil || updated.State != "ACTIVE" {
		t.Fatalf("task state = %q, err=%v, want ACTIVE", updated.State, err)
	}

	// Retry/follow-up on already existing Sprite never forks again.
	resReuse, err := st.ReserveWorker(ctx, task.ID, now.Add(time.Second))
	if err != nil || resReuse.NeedsFork {
		t.Fatalf("reuse reservation = %+v, %v", resReuse, err)
	}
	if err := prov.EnsureReady(ctx, st, resReuse); err != nil {
		t.Fatalf("EnsureReady on active reuse failed: %v", err)
	}
	if cp.forkCount != 1 {
		t.Fatalf("unexpected second fork: count=%d", cp.forkCount)
	}
}

func TestProvisionerRejectsWrongBackendAndUnexpectedIdentityWithoutContactingSidecar(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, time.December, 14, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		name    string
		mutate  func(cp *fakeControlPlane)
		wantErr error
	}{
		{
			name: "orchestrator on sprites_1",
			mutate: func(cp *fakeControlPlane) {
				r := cp.sprites["orchestrator"]
				r.Backend = "sprites_1"
				cp.sprites["orchestrator"] = r
			},
			wantErr: ErrWrongBackend,
		},
		{
			name: "template on sprites_1",
			mutate: func(cp *fakeControlPlane) {
				r := cp.sprites["worker-template"]
				r.Backend = "sprites_1"
				cp.sprites["worker-template"] = r
			},
			wantErr: ErrWrongBackend,
		},
		{
			name: "worker on sprites_1",
			mutate: func(cp *fakeControlPlane) {
				cp.sprites["wk-12-8-g1"] = fakeSpriteRecord{
					Name: "wk-12-8-g1", Organization: "my-org", Backend: "sprites_1",
					Labels: []string{"role=worker"}, Status: "cold",
				}
			},
			wantErr: ErrWrongBackend,
		},
		{
			name: "worker missing role=worker label",
			mutate: func(cp *fakeControlPlane) {
				cp.sprites["wk-12-8-g1"] = fakeSpriteRecord{
					Name: "wk-12-8-g1", Organization: "my-org", Backend: "sprites_2",
					Labels: []string{"role=other"}, Status: "cold",
				}
			},
			wantErr: ErrUnexpectedIdentity,
		},
		{
			name: "worker mismatched name in response",
			mutate: func(cp *fakeControlPlane) {
				cp.sprites["wk-12-8-g1"] = fakeSpriteRecord{
					Name: "wk-99-99-g1", Organization: "my-org", Backend: "sprites_2",
					Labels: []string{"role=worker"}, Status: "cold",
				}
			},
			wantErr: ErrUnexpectedIdentity,
		},
		{
			name: "worker mismatched organization",
			mutate: func(cp *fakeControlPlane) {
				cp.sprites["wk-12-8-g1"] = fakeSpriteRecord{
					Name: "wk-12-8-g1", Organization: "wrong-org", Backend: "sprites_2",
					Labels: []string{"role=worker"}, Status: "cold",
				}
			},
			wantErr: ErrUnexpectedIdentity,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st, err := store.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { st.Close() })
			task, res := newTestTaskAndReservation(t, st, 8, now)

			cp := newFakeControlPlane(t)
			tc.mutate(cp)
			sc := &fakeSidecarTransport{t: t}

			prov, err := NewProvisioner(Options{
				APIToken:              "scoped-sprites-token",
				WorkerReadToken:       "worker-read-token",
				Organization:          "my-org",
				CheckpointID:          "ckpt-v1",
				ControlPlaneTransport: cp,
				Sidecar:               sidecar.NewClient(sc, 5*time.Second),
				Now:                   func() time.Time { return now },
			})
			if err != nil {
				t.Fatal(err)
			}

			err = prov.EnsureReady(ctx, st, res)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("EnsureReady err = %v, want %v", err, tc.wantErr)
			}
			if sc.callCount() != 0 {
				t.Fatalf("unverified destination contacted: %v", sc.calls)
			}
			updated, err := st.TaskByID(ctx, task.ID)
			if err != nil || updated.State != "PROVISIONING" {
				t.Fatalf("task state = %q, want PROVISIONING", updated.State)
			}
		})
	}
}

func TestProvisionerClosureDuringProvisioningAndFailedReadiness(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, time.December, 14, 11, 0, 0, 0, time.UTC)

	t.Run("closure during fork prevents sidecar call and activation", func(t *testing.T) {
		st, err := store.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { st.Close() })
		task, res := newTestTaskAndReservation(t, st, 9, now)
		if err := st.WithTx(ctx, func(tx *store.Tx) error {
			return tx.LinkPR(ctx, task.ID, 55, now)
		}); err != nil {
			t.Fatal(err)
		}

		cp := newFakeControlPlane(t)
		cp.onFork = func(_, _, _ string) {
			// PR closes right while Fork is in flight.
			_, _ = st.RecordDelivery(ctx, github.Event{
				DeliveryID: "close-55", EventType: "pull_request", Action: "closed",
				RepoID: 12, PRNumber: 55,
			}, now.Add(time.Second))
		}
		sc := &fakeSidecarTransport{t: t}
		prov, err := NewProvisioner(Options{
			APIToken:              "scoped-sprites-token",
			WorkerReadToken:       "worker-read-token",
			Organization:          "my-org",
			CheckpointID:          "ckpt-v1",
			ControlPlaneTransport: cp,
			Sidecar:               sidecar.NewClient(sc, 5*time.Second),
			Now:                   func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}

		if err := prov.EnsureReady(ctx, st, res); !errors.Is(err, store.ErrTaskDestroyed) {
			t.Fatalf("EnsureReady err = %v, want ErrTaskDestroyed", err)
		}
		if sc.callCount() != 0 {
			t.Fatalf("sidecar called after closure during fork: %v", sc.calls)
		}
		updated, err := st.TaskByID(ctx, task.ID)
		if err != nil || updated.State != "DESTROYED" {
			t.Fatalf("task state = %q, want DESTROYED", updated.State)
		}
	})

	t.Run("failed readiness check keeps task PROVISIONING", func(t *testing.T) {
		st, err := store.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { st.Close() })
		task, res := newTestTaskAndReservation(t, st, 10, now)

		cp := newFakeControlPlane(t)
		sc := &fakeSidecarTransport{t: t, status: http.StatusServiceUnavailable}
		prov, err := NewProvisioner(Options{
			APIToken:              "scoped-sprites-token",
			WorkerReadToken:       "worker-read-token",
			Organization:          "my-org",
			CheckpointID:          "ckpt-v1",
			ControlPlaneTransport: cp,
			Sidecar:               sidecar.NewClient(sc, 5*time.Second),
			Now:                   func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}

		if err := prov.EnsureReady(ctx, st, res); err == nil {
			t.Fatal("expected readiness failure error")
		}
		updated, err := st.TaskByID(ctx, task.ID)
		if err != nil || updated.State != "PROVISIONING" {
			t.Fatalf("task state = %q, want PROVISIONING", updated.State)
		}
	})
}
