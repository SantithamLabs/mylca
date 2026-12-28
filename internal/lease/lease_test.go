package lease

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeClock struct {
	mu      sync.Mutex
	now     time.Time
	timers  []*fakeTimer
	changed chan struct{}
}

func newFakeClock() *fakeClock {
	return &fakeClock{
		now:     time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC),
		changed: make(chan struct{}, 16),
	}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) NewTimer(d time.Duration) Timer {
	c.mu.Lock()
	t := &fakeTimer{
		clock:    c,
		deadline: c.now.Add(d),
		duration: d,
		ch:       make(chan time.Time, 1),
		active:   true,
	}
	c.timers = append(c.timers, t)
	c.mu.Unlock()
	c.signal()
	return t
}

func (c *fakeClock) signal() {
	select {
	case c.changed <- struct{}{}:
	default:
	}
}

func (c *fakeClock) ActiveTimers() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, t := range c.timers {
		if t.active {
			n++
		}
	}
	return n
}

func (c *fakeClock) WaitForTimers(t *testing.T, want int) {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		if c.ActiveTimers() == want {
			return
		}
		select {
		case <-c.changed:
		case <-deadline:
			t.Fatalf("timed out waiting for %d active timers (have %d)", want, c.ActiveTimers())
		}
	}
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	now := c.now
	var due []*fakeTimer
	for _, t := range c.timers {
		if t.active && !t.deadline.After(now) {
			t.active = false
			due = append(due, t)
		}
	}
	c.mu.Unlock()
	for _, t := range due {
		t.ch <- now
	}
	if len(due) > 0 {
		c.signal()
	}
}

type fakeTimer struct {
	clock    *fakeClock
	deadline time.Time
	duration time.Duration
	ch       chan time.Time
	active   bool
}

func (t *fakeTimer) C() <-chan time.Time { return t.ch }

func (t *fakeTimer) Stop() bool {
	t.clock.mu.Lock()
	was := t.active
	t.active = false
	t.clock.mu.Unlock()
	if was {
		t.clock.signal()
	}
	return was
}

type fakeRunner struct {
	mu      sync.Mutex
	calls   []string
	hook    func(ctx context.Context, cmd string) error
	ranCh   chan string
}

func newFakeRunner() *fakeRunner {
	return &fakeRunner{ranCh: make(chan string, 32)}
}

func (r *fakeRunner) Run(ctx context.Context, name string, args ...string) error {
	cmd := name + " " + strings.Join(args, " ")
	r.mu.Lock()
	r.calls = append(r.calls, cmd)
	hook := r.hook
	r.mu.Unlock()

	var err error
	if hook != nil {
		err = hook(ctx, cmd)
	}
	select {
	case r.ranCh <- cmd:
	default:
	}
	return err
}

func (r *fakeRunner) SetHook(fn func(ctx context.Context, cmd string) error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.hook = fn
}

func (r *fakeRunner) Calls() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls)
}

func (r *fakeRunner) WaitCall(t *testing.T) string {
	t.Helper()
	select {
	case cmd := <-r.ranCh:
		return cmd
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for runner call")
		return ""
	}
}

func TestNewValidationAndDefaults(t *testing.T) {
	mgr, err := New(Options{})
	if err != nil {
		t.Fatalf("New(defaults) failed: %v", err)
	}
	if mgr.ttl != 10*time.Minute || mgr.renewEvery != 3*time.Minute || mgr.ttlArg != "10m" {
		t.Fatalf("defaults = ttl:%v renew:%v arg:%q", mgr.ttl, mgr.renewEvery, mgr.ttlArg)
	}

	for _, tc := range []struct {
		name string
		opts Options
	}{
		{"negative TTL", Options{TTL: -time.Minute}},
		{"negative renew", Options{RenewEvery: -time.Second}},
		{"renew equals TTL", Options{TTL: 5 * time.Minute, RenewEvery: 5 * time.Minute}},
		{"renew exceeds TTL", Options{TTL: 2 * time.Minute, RenewEvery: 3 * time.Minute}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New(tc.opts); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}

	for _, tc := range []struct {
		d    time.Duration
		want string
	}{
		{10 * time.Minute, "10m"},
		{time.Hour, "1h"},
		{90 * time.Minute, "1h30m"},
		{90 * time.Second, "1m30s"},
		{30 * time.Second, "30s"},
	} {
		if got := formatDuration(tc.d); got != tc.want {
			t.Errorf("formatDuration(%v) = %q, want %q", tc.d, got, tc.want)
		}
	}
}

func TestOverlappingHoldersRenewalCadenceAndReacquireAfterIdle(t *testing.T) {
	clock := newFakeClock()
	runner := newFakeRunner()
	mgr, err := New(Options{Runner: runner, Clock: clock})
	if err != nil {
		t.Fatal(err)
	}

	// First holder acquires the local lease with default 10m TTL and 3m renewal.
	h1, err := mgr.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got := runner.WaitCall(t); got != "sprite-env keep-awake --for 10m" {
		t.Fatalf("first call = %q", got)
	}
	if mgr.Active() != 1 || mgr.Renewing() != 1 || clock.ActiveTimers() != 1 {
		t.Fatalf("state after h1 = active:%d renewing:%d timers:%d", mgr.Active(), mgr.Renewing(), clock.ActiveTimers())
	}

	// Overlapping holder shares the active lease and renewal loop without re-acquiring.
	h2, err := mgr.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if mgr.Active() != 2 || mgr.Renewing() != 2 || clock.ActiveTimers() != 1 {
		t.Fatalf("state after h2 = active:%d renewing:%d timers:%d", mgr.Active(), mgr.Renewing(), clock.ActiveTimers())
	}
	if len(runner.Calls()) != 1 {
		t.Fatalf("overlapping Acquire ran extra commands: %v", runner.Calls())
	}

	// Just before 3m, no renewal fires.
	clock.Advance(2*time.Minute + 59*time.Second)
	if len(runner.Calls()) != 1 {
		t.Fatalf("renewed early: %v", runner.Calls())
	}

	// At 3m, exactly one shared renewal runs.
	clock.Advance(time.Second)
	if got := runner.WaitCall(t); got != "sprite-env keep-awake --for 10m" {
		t.Fatalf("first renewal = %q", got)
	}
	clock.WaitForTimers(t, 1)

	// Releasing h1 twice cannot release the lease or affect h2's count.
	if err := h1.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := h1.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
	if mgr.Active() != 1 || mgr.Renewing() != 1 {
		t.Fatalf("double release corrupted count: active=%d renewing=%d", mgr.Active(), mgr.Renewing())
	}

	// Second renewal runs at 6m for h2.
	clock.Advance(3 * time.Minute)
	if got := runner.WaitCall(t); got != "sprite-env keep-awake --for 10m" {
		t.Fatalf("second renewal = %q", got)
	}
	clock.WaitForTimers(t, 1)

	// Releasing final holder stops renewal and releases the lease.
	if err := h2.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := runner.WaitCall(t); got != "sprite-env keep-awake --release" {
		t.Fatalf("release call = %q", got)
	}
	if mgr.Active() != 0 || mgr.Renewing() != 0 || clock.ActiveTimers() != 0 {
		t.Fatalf("not idle after final release: active=%d renewing=%d timers=%d", mgr.Active(), mgr.Renewing(), clock.ActiveTimers())
	}

	// Advancing clock while idle must not trigger any commands.
	callsBeforeIdle := len(runner.Calls())
	clock.Advance(15 * time.Minute)
	if len(runner.Calls()) != callsBeforeIdle {
		t.Fatalf("commands ran while idle: %v", runner.Calls()[callsBeforeIdle:])
	}

	// Re-acquire a new lease after idle.
	h3, err := mgr.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got := runner.WaitCall(t); got != "sprite-env keep-awake --for 10m" {
		t.Fatalf("re-acquire call = %q", got)
	}

	// Stale handles from the previous epoch cannot stop renewal or release h3.
	h1.StopRenewal()
	h2.StopRenewal()
	if err := h1.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := h2.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
	if mgr.Active() != 1 || mgr.Renewing() != 1 || clock.ActiveTimers() != 1 {
		t.Fatalf("stale handles affected h3: active=%d renewing=%d timers=%d", mgr.Active(), mgr.Renewing(), clock.ActiveTimers())
	}

	clock.Advance(3 * time.Minute)
	if got := runner.WaitCall(t); got != "sprite-env keep-awake --for 10m" {
		t.Fatalf("h3 renewal = %q", got)
	}
	clock.WaitForTimers(t, 1)

	if err := h3.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := runner.WaitCall(t); got != "sprite-env keep-awake --release" {
		t.Fatalf("h3 release = %q", got)
	}
	if clock.ActiveTimers() != 0 {
		t.Fatalf("leaked timers after h3 release: %d", clock.ActiveTimers())
	}
}

func TestStopRenewalAtDeadlineAndPauseResume(t *testing.T) {
	clock := newFakeClock()
	runner := newFakeRunner()
	mgr, err := New(Options{TTL: 5 * time.Minute, RenewEvery: time.Minute, Runner: runner, Clock: clock})
	if err != nil {
		t.Fatal(err)
	}

	// Single holder hits deadline: StopRenewal halts renewals without releasing yet.
	h1, err := mgr.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	runner.WaitCall(t)

	h1.StopRenewal()
	h1.StopRenewal() // idempotent
	if mgr.Active() != 1 || mgr.Renewing() != 0 || clock.ActiveTimers() != 0 {
		t.Fatalf("after StopRenewal: active=%d renewing=%d timers=%d", mgr.Active(), mgr.Renewing(), clock.ActiveTimers())
	}
	if got := runner.Calls(); !slices.Equal(got, []string{"sprite-env keep-awake --for 5m"}) {
		t.Fatalf("StopRenewal unexpectedly ran command: %v", got)
	}

	// Advancing clock while verifying termination runs no renewals.
	clock.Advance(4 * time.Minute)
	if len(runner.Calls()) != 1 {
		t.Fatalf("renewed after StopRenewal: %v", runner.Calls())
	}

	// A new holder arriving while h1 is still held but non-renewing refreshes the lease and resumes renewal.
	h2, err := mgr.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got := runner.WaitCall(t); got != "sprite-env keep-awake --for 5m" {
		t.Fatalf("resume acquire = %q", got)
	}
	if mgr.Active() != 2 || mgr.Renewing() != 1 || clock.ActiveTimers() != 1 {
		t.Fatalf("after h2 resume: active=%d renewing=%d timers=%d", mgr.Active(), mgr.Renewing(), clock.ActiveTimers())
	}

	// Releasing h1 (already non-renewing) keeps h2's renewal loop alive.
	if err := h1.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
	if mgr.Active() != 1 || mgr.Renewing() != 1 || clock.ActiveTimers() != 1 {
		t.Fatalf("releasing paused h1 affected h2: active=%d renewing=%d timers=%d", mgr.Active(), mgr.Renewing(), clock.ActiveTimers())
	}

	// Releasing h2 stops renewal and releases the lease.
	if err := h2.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := runner.WaitCall(t); got != "sprite-env keep-awake --release" {
		t.Fatalf("final release = %q", got)
	}
	if mgr.Active() != 0 || mgr.Renewing() != 0 || clock.ActiveTimers() != 0 {
		t.Fatalf("not idle after h2 release: active=%d renewing=%d timers=%d", mgr.Active(), mgr.Renewing(), clock.ActiveTimers())
	}
}

func TestStopRenewalWithOverlappingHolder(t *testing.T) {
	clock := newFakeClock()
	runner := newFakeRunner()
	mgr, err := New(Options{TTL: 10 * time.Minute, RenewEvery: 3 * time.Minute, Runner: runner, Clock: clock})
	if err != nil {
		t.Fatal(err)
	}

	h1, err := mgr.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	runner.WaitCall(t)
	h2, err := mgr.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	// h1 stops renewal, but h2 still requires it.
	h1.StopRenewal()
	if mgr.Active() != 2 || mgr.Renewing() != 1 || clock.ActiveTimers() != 1 {
		t.Fatalf("state = active:%d renewing:%d timers:%d", mgr.Active(), mgr.Renewing(), clock.ActiveTimers())
	}
	clock.Advance(3 * time.Minute)
	if got := runner.WaitCall(t); got != "sprite-env keep-awake --for 10m" {
		t.Fatalf("h2 renewal = %q", got)
	}
	clock.WaitForTimers(t, 1)

	// Releasing h2 drops renewing to 0 while h1 is still active: loop stops, no --release yet.
	if err := h2.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
	if mgr.Active() != 1 || mgr.Renewing() != 0 || clock.ActiveTimers() != 0 {
		t.Fatalf("after h2 release = active:%d renewing:%d timers:%d", mgr.Active(), mgr.Renewing(), clock.ActiveTimers())
	}
	if len(runner.Calls()) != 2 {
		t.Fatalf("released prematurely while h1 still held: %v", runner.Calls())
	}

	// Final h1 release executes --release.
	if err := h1.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := runner.WaitCall(t); got != "sprite-env keep-awake --release" {
		t.Fatalf("final release = %q", got)
	}
}

func TestAcquisitionRenewalAndReleaseFailures(t *testing.T) {
	t.Run("failed acquisition leaves no holder or loop", func(t *testing.T) {
		clock := newFakeClock()
		runner := newFakeRunner()
		acquireErr := errors.New("sprite-env unavailable")
		runner.SetHook(func(context.Context, string) error { return acquireErr })

		mgr, err := New(Options{Runner: runner, Clock: clock})
		if err != nil {
			t.Fatal(err)
		}
		h, err := mgr.Acquire(t.Context())
		if !errors.Is(err, acquireErr) || h != nil {
			t.Fatalf("Acquire = (%v, %v), want (nil, %v)", h, err, acquireErr)
		}
		runner.WaitCall(t)
		if mgr.Active() != 0 || mgr.Renewing() != 0 || clock.ActiveTimers() != 0 {
			t.Fatalf("failed Acquire leaked state: active=%d renewing=%d timers=%d", mgr.Active(), mgr.Renewing(), clock.ActiveTimers())
		}
		clock.Advance(10 * time.Minute)
		if len(runner.Calls()) != 1 {
			t.Fatalf("background commands ran after failed Acquire: %v", runner.Calls())
		}

		// Recovery on next Acquire works cleanly.
		runner.SetHook(nil)
		h, err = mgr.Acquire(t.Context())
		if err != nil {
			t.Fatalf("retry Acquire failed: %v", err)
		}
		runner.WaitCall(t)
		if err := h.Release(t.Context()); err != nil {
			t.Fatal(err)
		}
		runner.WaitCall(t)
	})

	t.Run("renewal failure surfaces and recovers", func(t *testing.T) {
		clock := newFakeClock()
		runner := newFakeRunner()
		renewErr := errors.New("renewal failed")
		errCh := make(chan error, 4)

		mgr, err := New(Options{
			Runner:       runner,
			Clock:        clock,
			OnRenewError: func(err error) { errCh <- err },
		})
		if err != nil {
			t.Fatal(err)
		}
		h, err := mgr.Acquire(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		runner.WaitCall(t)

		// Next renewal fails and surfaces via both callback and handle.Err().
		runner.SetHook(func(context.Context, string) error { return renewErr })
		clock.Advance(3 * time.Minute)
		runner.WaitCall(t)
		select {
		case got := <-errCh:
			if !errors.Is(got, renewErr) {
				t.Fatalf("OnRenewError = %v, want %v", got, renewErr)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for OnRenewError")
		}
		clock.WaitForTimers(t, 1)
		if !errors.Is(h.Err(), renewErr) {
			t.Fatalf("h.Err() = %v, want %v", h.Err(), renewErr)
		}

		// Next renewal succeeds and clears handle.Err().
		runner.SetHook(nil)
		clock.Advance(3 * time.Minute)
		runner.WaitCall(t)
		clock.WaitForTimers(t, 1)
		if h.Err() != nil {
			t.Fatalf("h.Err() after recovery = %v, want nil", h.Err())
		}

		// Release failure is surfaced to caller while still cleaning up local state.
		releaseErr := errors.New("release failed")
		runner.SetHook(func(context.Context, string) error { return releaseErr })
		if err := h.Release(t.Context()); !errors.Is(err, releaseErr) {
			t.Fatalf("Release error = %v, want %v", err, releaseErr)
		}
		if mgr.Active() != 0 || mgr.Renewing() != 0 || clock.ActiveTimers() != 0 {
			t.Fatalf("state after failed release = active:%d renewing:%d timers:%d", mgr.Active(), mgr.Renewing(), clock.ActiveTimers())
		}
	})

	t.Run("OnRenewError callback can release handle without deadlock", func(t *testing.T) {
		clock := newFakeClock()
		runner := newFakeRunner()
		released := make(chan error, 1)

		var h *Handle
		mgr, err := New(Options{
			Runner: runner,
			Clock:  clock,
			OnRenewError: func(error) {
				released <- h.Release(context.Background())
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		h, err = mgr.Acquire(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		runner.WaitCall(t)

		runner.SetHook(func(_ context.Context, cmd string) error {
			if strings.Contains(cmd, "--for") {
				return errors.New("transient renew error")
			}
			return nil
		})
		clock.Advance(3 * time.Minute)
		select {
		case err := <-released:
			if err != nil {
				t.Fatalf("Release from callback failed: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("deadlock releasing handle from OnRenewError")
		}
		if mgr.Active() != 0 || clock.ActiveTimers() != 0 {
			t.Fatalf("not idle after callback release: active=%d timers=%d", mgr.Active(), clock.ActiveTimers())
		}
	})
}

func TestReleaseCancelsInFlightRenewalBeforeReleasing(t *testing.T) {
	clock := newFakeClock()
	runner := newFakeRunner()
	renewStarted := make(chan struct{})
	renewCanceled := make(chan struct{})
	var renewErrReported bool
	var mu sync.Mutex

	mgr, err := New(Options{
		Runner: runner,
		Clock:  clock,
		OnRenewError: func(error) {
			mu.Lock()
			renewErrReported = true
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	h, err := mgr.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	runner.WaitCall(t)

	runner.SetHook(func(ctx context.Context, cmd string) error {
		if strings.Contains(cmd, "--for") {
			close(renewStarted)
			<-ctx.Done()
			close(renewCanceled)
			return ctx.Err()
		}
		return nil
	})

	clock.Advance(3 * time.Minute)
	<-renewStarted

	if err := h.Release(t.Context()); err != nil {
		t.Fatalf("Release failed: %v", err)
	}
	<-renewCanceled

	want := []string{
		"sprite-env keep-awake --for 10m",
		"sprite-env keep-awake --for 10m",
		"sprite-env keep-awake --release",
	}
	if got := runner.Calls(); !slices.Equal(got, want) {
		t.Fatalf("call ordering = %v, want %v", got, want)
	}
	mu.Lock()
	reported := renewErrReported
	mu.Unlock()
	if reported {
		t.Fatal("intentional renewal cancellation during Release fired OnRenewError")
	}
}

func TestConcurrentHoldersRaceSafety(t *testing.T) {
	clock := newFakeClock()
	runner := newFakeRunner()
	mgr, err := New(Options{Runner: runner, Clock: clock})
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			h, err := mgr.Acquire(t.Context())
			if err != nil {
				t.Errorf("Acquire failed: %v", err)
				return
			}
			h.StopRenewal()
			if err := h.Release(t.Context()); err != nil {
				t.Errorf("first Release failed: %v", err)
			}
			if err := h.Release(t.Context()); err != nil {
				t.Errorf("second Release failed: %v", err)
			}
		}()
	}
	wg.Wait()

	if mgr.Active() != 0 || mgr.Renewing() != 0 || clock.ActiveTimers() != 0 {
		t.Fatalf("leaked state after concurrent workers: active=%d renewing=%d timers=%d", mgr.Active(), mgr.Renewing(), clock.ActiveTimers())
	}
	// Verify nil handle safety.
	var nilHandle *Handle
	nilHandle.StopRenewal()
	if err := nilHandle.Release(t.Context()); err != nil || nilHandle.Err() != nil {
		t.Fatalf("nil handle misbehaved: %v, %v", err, nilHandle.Err())
	}
}
