//go:build integration

package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/lease"
)

type fakeAgent struct {
	mu           sync.Mutex
	inspectFn    func(ctx context.Context, turn dispatch, progress turnProgress) (PromptInspection, error)
	submitFn     func(ctx context.Context, turn dispatch, progress turnProgress) (PromptInspection, error)
	waitFn       func(ctx context.Context, turn dispatch, progress turnProgress) (json.RawMessage, error)
	inspectCalls int
	submitCalls  int
	waitCalls    int
	seenTurns    []dispatch
}

func (a *fakeAgent) InspectPrompt(ctx context.Context, turn dispatch, progress turnProgress) (PromptInspection, error) {
	a.mu.Lock()
	a.inspectCalls++
	fn := a.inspectFn
	a.mu.Unlock()
	if fn != nil {
		return fn(ctx, turn, progress)
	}
	return PromptInspection{Status: PromptAbsent}, nil
}

func (a *fakeAgent) SubmitPrompt(ctx context.Context, turn dispatch, progress turnProgress) (PromptInspection, error) {
	a.mu.Lock()
	a.submitCalls++
	a.seenTurns = append(a.seenTurns, turn)
	fn := a.submitFn
	a.mu.Unlock()
	if fn != nil {
		return fn(ctx, turn, progress)
	}
	return PromptInspection{Status: PromptRunning, ConversationID: "conv-1", RunID: "run-1"}, nil
}

func (a *fakeAgent) WaitRun(ctx context.Context, turn dispatch, progress turnProgress) (json.RawMessage, error) {
	a.mu.Lock()
	a.waitCalls++
	fn := a.waitFn
	a.mu.Unlock()
	if fn != nil {
		return fn(ctx, turn, progress)
	}
	return json.RawMessage(`{"summary":"implemented"}`), nil
}

func (a *fakeAgent) counts() (inspect, submit, wait int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.inspectCalls, a.submitCalls, a.waitCalls
}

type fakePublisher struct {
	mu             sync.Mutex
	reconcileFn    func(ctx context.Context, turn dispatch, access *github.WorkerAccess, progress turnProgress) (PublishReconciliation, error)
	publishFn      func(ctx context.Context, turn dispatch, access *github.WorkerAccess, progress turnProgress) (json.RawMessage, error)
	reconcileCalls int
	publishCalls   int
}

func (p *fakePublisher) Reconcile(ctx context.Context, turn dispatch, access *github.WorkerAccess, progress turnProgress) (PublishReconciliation, error) {
	p.mu.Lock()
	p.reconcileCalls++
	fn := p.reconcileFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx, turn, access, progress)
	}
	return PublishReconciliation{Status: PublishMissing}, nil
}

func (p *fakePublisher) Publish(ctx context.Context, turn dispatch, access *github.WorkerAccess, progress turnProgress) (json.RawMessage, error) {
	p.mu.Lock()
	p.publishCalls++
	fn := p.publishFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx, turn, access, progress)
	}
	res := turnResult{
		TurnID:   turn.TurnID,
		Mode:     turn.Mode,
		Status:   resultStatusCompleted,
		PRNumber: 7,
	}
	switch turn.Mode {
	case "CODE":
		res.Outcome = "PUSHED"
		res.PushedSHA = "deadbeefdeadbeefdeadbeefdeadbeefdeadbeef"
	case "REVIEW":
		res.Outcome = "COMMENT"
	case "REPLY":
		res.Outcome = "REPLIED"
	case "NOTICE":
		res.Outcome = "NOTIFIED"
	}
	b, _ := json.Marshal(res)
	return b, nil
}

func (p *fakePublisher) counts() (reconcile, publish int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.reconcileCalls, p.publishCalls
}

type fakeDeliverer struct {
	mu      sync.Mutex
	deliver chan string
	results map[string]string
	calls   int
}

func newFakeDeliverer() *fakeDeliverer {
	return &fakeDeliverer{
		deliver: make(chan string, 8),
		results: make(map[string]string),
	}
}

func (d *fakeDeliverer) Deliver(_ context.Context, turnID string, resultJSON []byte) error {
	d.mu.Lock()
	d.calls++
	d.results[turnID] = string(resultJSON)
	d.mu.Unlock()
	d.deliver <- turnID
	return nil
}

func (d *fakeDeliverer) wait(t *testing.T) string {
	t.Helper()
	select {
	case id := <-d.deliver:
		return id
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for result delivery")
		return ""
	}
}

type fakeTerminator struct {
	mu      sync.Mutex
	fn      func(ctx context.Context, turn dispatch, progress turnProgress, reason string) error
	calls   []string
	doneCh  chan string
}

func newFakeTerminator() *fakeTerminator {
	return &fakeTerminator{doneCh: make(chan string, 4)}
}

func (ft *fakeTerminator) Terminate(ctx context.Context, turn dispatch, progress turnProgress, reason string) error {
	ft.mu.Lock()
	ft.calls = append(ft.calls, turn.TurnID+":"+reason)
	fn := ft.fn
	ft.mu.Unlock()
	var err error
	if fn != nil {
		err = fn(ctx, turn, progress, reason)
	}
	ft.doneCh <- turn.TurnID + ":" + reason
	return err
}

func (ft *fakeTerminator) wait(t *testing.T) string {
	t.Helper()
	select {
	case v := <-ft.doneCh:
		return v
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for termination handler")
		return ""
	}
}

func newRecoverySidecar(
	t *testing.T,
	workspace string,
	fg *fakeGateway,
	lr lease.Runner,
	nowFn func() time.Time,
	agent AgentClient,
	pub Publisher,
	del ResultDeliverer,
	term Terminator,
) *sidecar {
	t.Helper()
	cfg := testWorkerConfig(workspace)
	if lr == nil {
		lr = &noopLeaseRunner{}
	}
	leases, err := lease.New(lease.Options{
		TTL:        cfg.LeaseTTL,
		RenewEvery: cfg.LeaseRenewEvery,
		Runner:     lr,
	})
	if err != nil {
		t.Fatal(err)
	}
	if nowFn == nil {
		nowFn = func() time.Time { return fixedTestNow }
	}
	sc, err := newSidecar(sidecarOptions{
		Config:            cfg,
		Gateway:           connectors.Gateway{Transport: fg},
		Leases:            leases,
		Now:               nowFn,
		Agent:             agent,
		Publisher:         pub,
		Deliverer:         del,
		Terminator:        term,
		ReconcileInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sc.Shutdown)
	return sc
}

func seedTurnOnDisk(t *testing.T, workspace string, d dispatch, progress *turnProgress, outcome string) string {
	t.Helper()
	dir := filepath.Join(workspace, ".turns", d.TurnID)
	canonical, err := canonicalDispatchBytes(d)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeFileAtomic(filepath.Join(dir, dispatchFileName), canonical); err != nil {
		t.Fatal(err)
	}
	if progress != nil {
		if err := writeProgress(filepath.Join(dir, progressFileName), *progress); err != nil {
			t.Fatal(err)
		}
	}
	if outcome != "" {
		if err := writeFileAtomic(filepath.Join(dir, outcomeFileName), []byte(outcome)); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestRecoverRestartBeforePromptSubmission(t *testing.T) {
	workspace := t.TempDir()
	deadline := fixedTestNow.Add(15 * time.Minute)
	turn := sampleDispatch("turn-before-prompt", "CODE", deadline)
	dir := seedTurnOnDisk(t, workspace, turn, &turnProgress{Phase: phaseAccepted}, "")

	fg := newFakeGateway(t)
	lr := &noopLeaseRunner{}
	agent := &fakeAgent{}
	pub := &fakePublisher{}
	del := newFakeDeliverer()

	sc := newRecoverySidecar(t, workspace, fg, lr, nil, agent, pub, del, nil)
	if err := sc.Recover(t.Context()); err != nil {
		t.Fatalf("Recover failed: %v", err)
	}

	if got := del.wait(t); got != turn.TurnID {
		t.Fatalf("delivered = %q, want %q", got, turn.TurnID)
	}
	sc.Shutdown()

	inspect, submit, wait := agent.counts()
	if inspect != 0 || submit != 1 || wait != 1 {
		t.Fatalf("agent counts = inspect:%d submit:%d wait:%d, want 0/1/1", inspect, submit, wait)
	}
	if !agent.seenTurns[0].DeadlineAt.Equal(deadline) || agent.seenTurns[0].Event.ForkRepoID != 44 {
		t.Fatalf("recovered inputs lost: %+v", agent.seenTurns[0])
	}
	recCalls, pubCalls := pub.counts()
	if recCalls != 0 || pubCalls != 1 {
		t.Fatalf("publisher counts = reconcile:%d publish:%d, want 0/1", recCalls, pubCalls)
	}
	if got := lr.snapshotCalls(); !slices.Equal(got, []string{
		"sprite-env keep-awake --for 10m",
		"sprite-env keep-awake --release",
	}) {
		t.Fatalf("lease calls = %v", got)
	}
	if _, err := os.Stat(filepath.Join(dir, resultFileName)); err != nil {
		t.Fatalf("result.json not published: %v", err)
	}
}

func TestRecoverAfterPromptSubmissionWithLostResponse(t *testing.T) {
	deadline := fixedTestNow.Add(15 * time.Minute)

	t.Run("prompt absent in conversation submits once", func(t *testing.T) {
		workspace := t.TempDir()
		turn := sampleDispatch("turn-lost-absent", "CODE", deadline)
		seedTurnOnDisk(t, workspace, turn, &turnProgress{Phase: phasePromptSubmitting, ConversationID: "conv-7"}, "")

		agent := &fakeAgent{
			inspectFn: func(context.Context, dispatch, turnProgress) (PromptInspection, error) {
				return PromptInspection{Status: PromptAbsent, ConversationID: "conv-7"}, nil
			},
		}
		pub := &fakePublisher{}
		del := newFakeDeliverer()
		sc := newRecoverySidecar(t, workspace, newFakeGateway(t), nil, nil, agent, pub, del, nil)
		if err := sc.Recover(t.Context()); err != nil {
			t.Fatal(err)
		}
		del.wait(t)
		sc.Shutdown()

		inspect, submit, wait := agent.counts()
		if inspect != 1 || submit != 1 || wait != 1 {
			t.Fatalf("counts = %d/%d/%d, want 1/1/1", inspect, submit, wait)
		}
	})

	t.Run("prompt already running resumes without repeating prompt", func(t *testing.T) {
		workspace := t.TempDir()
		turn := sampleDispatch("turn-lost-running", "CODE", deadline)
		seedTurnOnDisk(t, workspace, turn, &turnProgress{Phase: phasePromptSubmitting, ConversationID: "conv-7"}, "")

		agent := &fakeAgent{
			inspectFn: func(context.Context, dispatch, turnProgress) (PromptInspection, error) {
				return PromptInspection{Status: PromptRunning, ConversationID: "conv-7", RunID: "run-9"}, nil
			},
		}
		pub := &fakePublisher{}
		del := newFakeDeliverer()
		sc := newRecoverySidecar(t, workspace, newFakeGateway(t), nil, nil, agent, pub, del, nil)
		if err := sc.Recover(t.Context()); err != nil {
			t.Fatal(err)
		}
		del.wait(t)
		sc.Shutdown()

		inspect, submit, wait := agent.counts()
		if inspect != 1 || submit != 0 || wait != 1 {
			t.Fatalf("counts = %d/%d/%d, want 1/0/1 (must not resubmit prompt)", inspect, submit, wait)
		}
	})

	t.Run("prompt already completed skips directly to publish", func(t *testing.T) {
		workspace := t.TempDir()
		turn := sampleDispatch("turn-lost-done", "REVIEW", deadline)
		seedTurnOnDisk(t, workspace, turn, &turnProgress{Phase: phasePromptSubmitting, ConversationID: "conv-7"}, "")

		agent := &fakeAgent{
			inspectFn: func(context.Context, dispatch, turnProgress) (PromptInspection, error) {
				return PromptInspection{
					Status:         PromptCompleted,
					ConversationID: "conv-7",
					Output:         json.RawMessage(`{"verdict":"COMMENT"}`),
				}, nil
			},
		}
		pub := &fakePublisher{}
		del := newFakeDeliverer()
		sc := newRecoverySidecar(t, workspace, newFakeGateway(t), nil, nil, agent, pub, del, nil)
		if err := sc.Recover(t.Context()); err != nil {
			t.Fatal(err)
		}
		del.wait(t)
		sc.Shutdown()

		inspect, submit, wait := agent.counts()
		if inspect != 1 || submit != 0 || wait != 0 {
			t.Fatalf("counts = %d/%d/%d, want 1/0/0", inspect, submit, wait)
		}
		if _, pubCalls := pub.counts(); pubCalls != 1 {
			t.Fatalf("publish calls = %d, want 1", pubCalls)
		}
	})

	t.Run("uncertain status keeps turn pending until reconciled without duplicating prompt", func(t *testing.T) {
		workspace := t.TempDir()
		turn := sampleDispatch("turn-uncertain", "CODE", deadline)
		dir := seedTurnOnDisk(t, workspace, turn, &turnProgress{Phase: phasePromptSubmitting}, "")

		var allowReconcile atomic.Bool
		sawUncertain := make(chan struct{}, 1)
		agent := &fakeAgent{
			inspectFn: func(context.Context, dispatch, turnProgress) (PromptInspection, error) {
				if !allowReconcile.Load() {
					select {
					case sawUncertain <- struct{}{}:
					default:
					}
					return PromptInspection{Status: PromptUncertain}, nil
				}
				return PromptInspection{Status: PromptRunning, ConversationID: "conv-7", RunID: "run-1"}, nil
			},
		}
		pub := &fakePublisher{}
		del := newFakeDeliverer()
		sc := newRecoverySidecar(t, workspace, newFakeGateway(t), nil, nil, agent, pub, del, nil)
		if err := sc.Recover(t.Context()); err != nil {
			t.Fatal(err)
		}

		<-sawUncertain
		// While uncertain: duplicate POST returns 202, different ID returns 409,
		// no prompt was resubmitted, and no result.json exists.
		if rec := postTurn(t, sc.Handler(), mustJSON(t, turn)); rec.Code != http.StatusAccepted {
			t.Fatalf("duplicate POST while uncertain = %d, want 202", rec.Code)
		}
		other := sampleDispatch("turn-other", "CODE", deadline)
		if rec := postTurn(t, sc.Handler(), mustJSON(t, other)); rec.Code != http.StatusConflict {
			t.Fatalf("different turn while uncertain = %d, want 409", rec.Code)
		}
		if _, submit, _ := agent.counts(); submit != 0 {
			t.Fatalf("resubmitted prompt while status was uncertain: %d", submit)
		}
		if _, err := os.Stat(filepath.Join(dir, resultFileName)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("result.json appeared while uncertain: %v", err)
		}

		// Now allow reconciliation to observe the existing run.
		allowReconcile.Store(true)
		del.wait(t)
		sc.Shutdown()

		_, submit, wait := agent.counts()
		if submit != 0 || wait != 1 {
			t.Fatalf("after reconciliation: submit=%d wait=%d, want 0/1", submit, wait)
		}
	})

	t.Run("live SubmitPrompt error reconciles before resubmitting", func(t *testing.T) {
		workspace := t.TempDir()
		turn := sampleDispatch("turn-live-ambiguous", "CODE", deadline)

		agent := &fakeAgent{
			submitFn: func(context.Context, dispatch, turnProgress) (PromptInspection, error) {
				return PromptInspection{}, errors.New("connection reset after write")
			},
			inspectFn: func(context.Context, dispatch, turnProgress) (PromptInspection, error) {
				return PromptInspection{Status: PromptRunning, ConversationID: "conv-live", RunID: "run-live"}, nil
			},
		}
		pub := &fakePublisher{}
		del := newFakeDeliverer()
		sc := newRecoverySidecar(t, workspace, newFakeGateway(t), nil, nil, agent, pub, del, nil)

		if rec := postTurn(t, sc.Handler(), mustJSON(t, turn)); rec.Code != http.StatusAccepted {
			t.Fatalf("POST status = %d, want 202", rec.Code)
		}
		del.wait(t)
		sc.Shutdown()

		inspect, submit, wait := agent.counts()
		if submit != 1 || inspect != 1 || wait != 1 {
			t.Fatalf("live ambiguous counts = inspect:%d submit:%d wait:%d, want 1/1/1", inspect, submit, wait)
		}
	})
}

func TestRecoverDuringGitHubPublication(t *testing.T) {
	deadline := fixedTestNow.Add(15 * time.Minute)

	t.Run("reconcile confirms existing write without rerunning agent or publishing again", func(t *testing.T) {
		workspace := t.TempDir()
		turn := sampleDispatch("turn-pub-confirmed", "CODE", deadline)
		dir := seedTurnOnDisk(t, workspace, turn, &turnProgress{
			Phase:          phasePublishing,
			ConversationID: "conv-1",
			AgentOutput:    json.RawMessage(`{"branch":"mylca/issue-7"}`),
		}, "")

		confirmedOutcome := `{"turn_id":"turn-pub-confirmed","mode":"CODE","status":"COMPLETED","outcome":"PUSHED","pr_number":19,"pushed_sha":"1122334455667788990011223344556677889900"}`
		agent := &fakeAgent{}
		pub := &fakePublisher{
			reconcileFn: func(_ context.Context, _ dispatch, access *github.WorkerAccess, _ turnProgress) (PublishReconciliation, error) {
				if access == nil || access.API == nil || access.GitBaseURL == "" {
					t.Error("expected freshly discovered GitHub OAuth and Git access on recovery")
				}
				return PublishReconciliation{Status: PublishConfirmed, Outcome: json.RawMessage(confirmedOutcome)}, nil
			},
		}
		del := newFakeDeliverer()
		sc := newRecoverySidecar(t, workspace, newFakeGateway(t), nil, nil, agent, pub, del, nil)
		if err := sc.Recover(t.Context()); err != nil {
			t.Fatal(err)
		}
		del.wait(t)
		sc.Shutdown()

		inspect, submit, wait := agent.counts()
		if inspect != 0 || submit != 0 || wait != 0 {
			t.Fatalf("agent ran during publication recovery: %d/%d/%d", inspect, submit, wait)
		}
		recCalls, pubCalls := pub.counts()
		if recCalls != 1 || pubCalls != 0 {
			t.Fatalf("publisher counts = reconcile:%d publish:%d, want 1/0", recCalls, pubCalls)
		}
		raw, err := os.ReadFile(filepath.Join(dir, resultFileName))
		if err != nil || string(raw) != confirmedOutcome {
			t.Fatalf("result.json = %q, %v; want %q", raw, err, confirmedOutcome)
		}
	})

	t.Run("reconcile finds missing write then publishes once without rerunning agent", func(t *testing.T) {
		workspace := t.TempDir()
		turn := sampleDispatch("turn-pub-missing", "CODE", deadline)
		seedTurnOnDisk(t, workspace, turn, &turnProgress{Phase: phasePublishing}, "")

		agent := &fakeAgent{}
		var attempts atomic.Int32
		pub := &fakePublisher{
			reconcileFn: func(context.Context, dispatch, *github.WorkerAccess, turnProgress) (PublishReconciliation, error) {
				if attempts.Add(1) == 1 {
					return PublishReconciliation{Status: PublishUncertain}, nil
				}
				return PublishReconciliation{Status: PublishMissing}, nil
			},
		}
		del := newFakeDeliverer()
		sc := newRecoverySidecar(t, workspace, newFakeGateway(t), nil, nil, agent, pub, del, nil)
		if err := sc.Recover(t.Context()); err != nil {
			t.Fatal(err)
		}
		del.wait(t)
		sc.Shutdown()

		inspect, submit, wait := agent.counts()
		if inspect != 0 || submit != 0 || wait != 0 {
			t.Fatalf("agent ran during publication recovery: %d/%d/%d", inspect, submit, wait)
		}
		recCalls, pubCalls := pub.counts()
		if recCalls != 2 || pubCalls != 1 {
			t.Fatalf("publisher counts = reconcile:%d publish:%d, want 2/1", recCalls, pubCalls)
		}
	})

	t.Run("NOTICE publication recovery skips agent and Git connector", func(t *testing.T) {
		workspace := t.TempDir()
		turn := sampleDispatch("turn-notice-pub", "NOTICE", deadline)
		turn.Model = ""
		seedTurnOnDisk(t, workspace, turn, &turnProgress{Phase: phasePublishing}, "")

		fg := newFakeGateway(t)
		fg.listBody = `{"connections":[{"id":"oauth-bot","provider":"github","connection_type":"oauth","gateway_base_url":"http://sprite.internal/v1/gateway/oauth-v1"}]}`

		agent := &fakeAgent{}
		pub := &fakePublisher{
			reconcileFn: func(_ context.Context, _ dispatch, access *github.WorkerAccess, _ turnProgress) (PublishReconciliation, error) {
				if access == nil || access.API == nil || access.GitBaseURL != "" {
					t.Errorf("NOTICE should use OAuth only, got %+v", access)
				}
				return PublishReconciliation{
					Status:  PublishConfirmed,
					Outcome: json.RawMessage(`{"turn_id":"turn-notice-pub","mode":"NOTICE","status":"COMPLETED","outcome":"NOTIFIED","pr_number":7}`),
				}, nil
			},
		}
		del := newFakeDeliverer()
		sc := newRecoverySidecar(t, workspace, fg, nil, nil, agent, pub, del, nil)
		if err := sc.Recover(t.Context()); err != nil {
			t.Fatal(err)
		}
		del.wait(t)
		sc.Shutdown()

		inspect, submit, wait := agent.counts()
		if inspect != 0 || submit != 0 || wait != 0 {
			t.Fatalf("NOTICE invoked agent: %d/%d/%d", inspect, submit, wait)
		}
	})
}

func TestRecoverAfterOutcomePersistence(t *testing.T) {
	workspace := t.TempDir()
	deadline := fixedTestNow.Add(15 * time.Minute)
	turn := sampleDispatch("turn-outcome-durable", "CODE", deadline)
	durableOutcome := `{"turn_id":"turn-outcome-durable","mode":"CODE","status":"COMPLETED","outcome":"PUSHED","pr_number":12,"pushed_sha":"cafe01cafe01cafe01cafe01cafe01cafe01cafe"}`
	dir := seedTurnOnDisk(t, workspace, turn, &turnProgress{Phase: phaseOutcomeStored}, durableOutcome)

	// Gateway is down to prove resuming result delivery needs no GitHub/agent calls.
	fg := newFakeGateway(t)
	fg.listErr = errors.New("connector outage")
	agent := &fakeAgent{}
	pub := &fakePublisher{}
	del := newFakeDeliverer()

	sc := newRecoverySidecar(t, workspace, fg, nil, nil, agent, pub, del, nil)
	if err := sc.Recover(t.Context()); err != nil {
		t.Fatalf("Recover failed: %v", err)
	}
	if got := del.wait(t); got != turn.TurnID {
		t.Fatalf("delivered = %q, want %q", got, turn.TurnID)
	}
	sc.Shutdown()

	if inspect, submit, wait := agent.counts(); inspect != 0 || submit != 0 || wait != 0 {
		t.Fatalf("agent ran despite durable outcome: %d/%d/%d", inspect, submit, wait)
	}
	if recCalls, pubCalls := pub.counts(); recCalls != 0 || pubCalls != 0 {
		t.Fatalf("publisher ran despite durable outcome: %d/%d", recCalls, pubCalls)
	}
	if len(fg.snapshotCalls()) != 0 {
		t.Fatalf("durable outcome recovery called gateway: %v", fg.snapshotCalls())
	}
	resultRaw, err := os.ReadFile(filepath.Join(dir, resultFileName))
	if err != nil || string(resultRaw) != durableOutcome {
		t.Fatalf("result.json = %q, %v; want %q", resultRaw, err, durableOutcome)
	}
	// Duplicate POST now returns 200 with the published result.
	rec := postTurn(t, sc.Handler(), mustJSON(t, turn))
	if rec.Code != http.StatusOK || rec.Body.String() != durableOutcome {
		t.Fatalf("duplicate POST after outcome recovery = %d (%q)", rec.Code, rec.Body.String())
	}
}

func TestRecoverExpiredAndCancellingTurnsRouteToTermination(t *testing.T) {
	t.Run("expired turn routes to termination without lease acquisition", func(t *testing.T) {
		workspace := t.TempDir()
		turn := sampleDispatch("turn-expired", "CODE", fixedTestNow.Add(-time.Minute))
		seedTurnOnDisk(t, workspace, turn, &turnProgress{Phase: phasePromptRunning, ConversationID: "conv-exp"}, "")

		lr := &noopLeaseRunner{}
		agent := &fakeAgent{}
		pub := &fakePublisher{}
		term := newFakeTerminator()
		releaseTerm := make(chan struct{})
		term.fn = func(context.Context, dispatch, turnProgress, string) error {
			<-releaseTerm
			return nil
		}

		sc := newRecoverySidecar(t, workspace, newFakeGateway(t), lr, nil, agent, pub, nil, term)
		if err := sc.Recover(t.Context()); err != nil {
			t.Fatal(err)
		}

		// While termination is running, new work is blocked with 409.
		other := sampleDispatch("turn-new", "CODE", fixedTestNow.Add(10*time.Minute))
		if rec := postTurn(t, sc.Handler(), mustJSON(t, other)); rec.Code != http.StatusConflict {
			t.Fatalf("new turn during termination = %d, want 409", rec.Code)
		}

		close(releaseTerm)
		if got := term.wait(t); got != "turn-expired:EXPIRED" {
			t.Fatalf("termination = %q, want turn-expired:EXPIRED", got)
		}
		sc.Shutdown()

		if len(lr.snapshotCalls()) != 0 {
			t.Fatalf("expired turn acquired keep-awake lease: %v", lr.snapshotCalls())
		}
		if inspect, submit, wait := agent.counts(); inspect != 0 || submit != 0 || wait != 0 {
			t.Fatalf("expired turn ran agent: %d/%d/%d", inspect, submit, wait)
		}
		if recCalls, pubCalls := pub.counts(); recCalls != 0 || pubCalls != 0 {
			t.Fatalf("expired turn ran publisher: %d/%d", recCalls, pubCalls)
		}
	})

	t.Run("cancelling turn within deadline routes to termination and blocks reuse if uncertain", func(t *testing.T) {
		workspace := t.TempDir()
		turn := sampleDispatch("turn-cancelling", "CODE", fixedTestNow.Add(10*time.Minute))
		seedTurnOnDisk(t, workspace, turn, &turnProgress{Phase: phaseCancelling, CancelReason: "CANCELLED"}, "")

		lr := &noopLeaseRunner{}
		term := newFakeTerminator()
		term.fn = func(context.Context, dispatch, turnProgress, string) error {
			return errors.New("tool process still alive")
		}

		sc := newRecoverySidecar(t, workspace, newFakeGateway(t), lr, nil, &fakeAgent{}, &fakePublisher{}, nil, term)
		if err := sc.Recover(t.Context()); err != nil {
			t.Fatal(err)
		}
		if got := term.wait(t); got != "turn-cancelling:CANCELLED" {
			t.Fatalf("termination = %q, want turn-cancelling:CANCELLED", got)
		}

		// Uncertain termination must keep workspace blocked against new turns.
		other := sampleDispatch("turn-after-uncertain", "CODE", fixedTestNow.Add(10*time.Minute))
		if rec := postTurn(t, sc.Handler(), mustJSON(t, other)); rec.Code != http.StatusConflict {
			t.Fatalf("new turn after uncertain termination = %d, want 409", rec.Code)
		}
		if len(lr.snapshotCalls()) != 0 {
			t.Fatalf("cancelling turn acquired lease: %v", lr.snapshotCalls())
		}
	})
}

func TestRecoverLeavesCompletedAndAcknowledgedTurnsFinished(t *testing.T) {
	workspace := t.TempDir()
	past := fixedTestNow.Add(-10 * time.Minute)

	// Completed turn
	comp := sampleDispatch("turn-finished-comp", "CODE", past)
	compDir := seedTurnOnDisk(t, workspace, comp, &turnProgress{Phase: phaseOutcomeStored}, "")
	compResult := `{"turn_id":"turn-finished-comp","mode":"CODE","status":"COMPLETED","outcome":"NO_CHANGES"}`
	if err := writeFileAtomic(filepath.Join(compDir, resultFileName), []byte(compResult)); err != nil {
		t.Fatal(err)
	}

	// Acknowledged turn
	acked := sampleDispatch("turn-finished-ack", "REVIEW", past)
	ackedDir := seedTurnOnDisk(t, workspace, acked, &turnProgress{Phase: phaseOutcomeStored}, "")
	if err := writeFileAtomic(filepath.Join(ackedDir, ackFileName), []byte(`{"turn_id":"turn-finished-ack","acknowledged_at":"2026-12-28T17:55:00Z"}`)); err != nil {
		t.Fatal(err)
	}

	lr := &noopLeaseRunner{}
	agent := &fakeAgent{}
	pub := &fakePublisher{}
	del := newFakeDeliverer()
	term := newFakeTerminator()

	sc := newRecoverySidecar(t, workspace, newFakeGateway(t), lr, nil, agent, pub, del, term)
	if err := sc.Recover(t.Context()); err != nil {
		t.Fatalf("Recover failed: %v", err)
	}

	// Neither finished turn triggered recovery work.
	if len(lr.snapshotCalls()) != 0 {
		t.Fatalf("finished turns acquired lease: %v", lr.snapshotCalls())
	}
	if inspect, submit, wait := agent.counts(); inspect != 0 || submit != 0 || wait != 0 {
		t.Fatalf("finished turns ran agent: %d/%d/%d", inspect, submit, wait)
	}
	if recCalls, pubCalls := pub.counts(); recCalls != 0 || pubCalls != 0 {
		t.Fatalf("finished turns ran publisher: %d/%d", recCalls, pubCalls)
	}

	// Duplicate POSTs return 200 and 410 respectively.
	if rec := postTurn(t, sc.Handler(), mustJSON(t, comp)); rec.Code != http.StatusOK || rec.Body.String() != compResult {
		t.Fatalf("completed duplicate = %d (%q)", rec.Code, rec.Body.String())
	}
	if rec := postTurn(t, sc.Handler(), mustJSON(t, acked)); rec.Code != http.StatusGone {
		t.Fatalf("acked duplicate = %d, want 410", rec.Code)
	}

	// New turn is accepted cleanly because no unfinished turn is blocking the workspace.
	fresh := sampleDispatch("turn-fresh", "CODE", fixedTestNow.Add(15*time.Minute))
	if rec := postTurn(t, sc.Handler(), mustJSON(t, fresh)); rec.Code != http.StatusAccepted {
		t.Fatalf("fresh turn status = %d, want 202", rec.Code)
	}
	if got := del.wait(t); got != fresh.TurnID {
		t.Fatalf("fresh turn delivered = %q", got)
	}
}
