// Package lease manages a reference-counted local sprite-env keep-awake lease.
package lease

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/dkh/mylca/internal/config"
)

const (
	DefaultTTL        = config.DefaultLeaseTTL
	DefaultRenewEvery = config.DefaultLeaseRenewEvery

	spriteEnvBin = "sprite-env"
)

// Runner executes a local sprite-env command.
type Runner interface {
	Run(ctx context.Context, name string, args ...string) error
}

// RunnerFunc adapts a function to Runner.
type RunnerFunc func(ctx context.Context, name string, args ...string) error

func (f RunnerFunc) Run(ctx context.Context, name string, args ...string) error {
	return f(ctx, name, args...)
}

// Timer is a single-shot timer created by Clock.
type Timer interface {
	C() <-chan time.Time
	Stop() bool
}

// Clock abstracts time for deterministic renewal scheduling in tests.
type Clock interface {
	Now() time.Time
	NewTimer(d time.Duration) Timer
}

// Options configures a Manager. Zero TTL and RenewEvery default to 10m and 3m.
type Options struct {
	TTL          time.Duration
	RenewEvery   time.Duration
	Runner       Runner
	Clock        Clock
	OnRenewError func(error)
}

type execRunner struct{}

func (execRunner) Run(ctx context.Context, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		msg := strings.TrimSpace(string(out))
		if msg != "" {
			return fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, msg)
		}
		return fmt.Errorf("%s %s: %w", name, strings.Join(args, " "), err)
	}
	return nil
}

type realClock struct{}

func (realClock) Now() time.Time                  { return time.Now() }
func (realClock) NewTimer(d time.Duration) Timer  { return realTimer{time.NewTimer(d)} }

type realTimer struct{ *time.Timer }

func (t realTimer) C() <-chan time.Time { return t.Timer.C }

type holder struct {
	renewing bool
	renewErr error
}

// Manager coordinates a single local keep-awake lease across concurrent holders.
type Manager struct {
	ttl          time.Duration
	ttlArg       string
	renewEvery   time.Duration
	runner       Runner
	clock        Clock
	onRenewError func(error)

	mu         sync.Mutex
	busy       chan struct{}
	nextID     uint64
	epoch      uint64
	holders    map[uint64]*holder
	renewing   int
	loopCancel context.CancelFunc
	loopDone   chan struct{}
}

// Handle represents one caller's reference to the shared keep-awake lease.
// Calling StopRenewal or Release more than once or on a stale handle is a no-op.
type Handle struct {
	mgr   *Manager
	id    uint64
	epoch uint64
}

// New validates options and returns an idle lease manager.
func New(opts Options) (*Manager, error) {
	if opts.TTL == 0 {
		opts.TTL = DefaultTTL
	}
	if opts.RenewEvery == 0 {
		opts.RenewEvery = DefaultRenewEvery
	}
	if opts.TTL <= 0 {
		return nil, errors.New("lease TTL must be positive")
	}
	if opts.RenewEvery <= 0 {
		return nil, errors.New("lease renewal interval must be positive")
	}
	if opts.RenewEvery >= opts.TTL {
		return nil, errors.New("lease renewal interval must be shorter than TTL")
	}
	if opts.Runner == nil {
		opts.Runner = execRunner{}
	}
	if opts.Clock == nil {
		opts.Clock = realClock{}
	}
	return &Manager{
		ttl:          opts.TTL,
		ttlArg:       formatDuration(opts.TTL),
		renewEvery:   opts.RenewEvery,
		runner:       opts.Runner,
		clock:        opts.Clock,
		onRenewError: opts.OnRenewError,
		holders:      make(map[uint64]*holder),
	}, nil
}

// Acquire obtains a handle on the local keep-awake lease, running
// sprite-env keep-awake when transitioning from idle or paused renewal.
// A failed acquisition leaves no active holder or background renewal loop.
func (m *Manager) Acquire(ctx context.Context) (*Handle, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := m.lockOp(ctx); err != nil {
		return nil, err
	}
	defer m.unlockOp()

	m.mu.Lock()
	if len(m.holders) > 0 && m.renewing > 0 {
		h := m.addHolderLocked()
		m.mu.Unlock()
		return h, nil
	}
	m.mu.Unlock()

	if err := m.runner.Run(ctx, spriteEnvBin, "keep-awake", "--for", m.ttlArg); err != nil {
		return nil, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.holders) == 0 {
		m.epoch++
	}
	h := m.addHolderLocked()
	if m.loopCancel == nil {
		m.startLoopLocked()
	}
	return h, nil
}

// Active returns the number of currently held lease handles.
func (m *Manager) Active() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.holders)
}

// Renewing returns the number of active handles that still require renewal.
func (m *Manager) Renewing() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.renewing
}

// StopRenewal ends renewal for this handle without releasing the lease, so
// termination can be verified after a deadline. If no other handle requires
// renewal, the background renewal loop stops immediately.
func (h *Handle) StopRenewal() {
	if h == nil || h.mgr == nil {
		return
	}
	m := h.mgr
	m.mu.Lock()
	state, ok := m.lookupLocked(h)
	if !ok || !state.renewing {
		m.mu.Unlock()
		return
	}
	state.renewing = false
	m.renewing--
	var done chan struct{}
	if m.renewing == 0 {
		done = m.stopLoopLocked()
	}
	m.mu.Unlock()
	if done != nil {
		<-done
	}
}

// Release relinquishes this handle. Releasing twice or releasing a stale handle
// is a no-op and never affects other holders. When the last holder releases,
// the renewal loop stops before sprite-env keep-awake --release runs.
func (h *Handle) Release(ctx context.Context) error {
	if h == nil || h.mgr == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	m := h.mgr
	m.mu.Lock()
	state, ok := m.lookupLocked(h)
	if !ok {
		m.mu.Unlock()
		return nil
	}
	delete(m.holders, h.id)
	if state.renewing {
		m.renewing--
	}
	var done chan struct{}
	if m.renewing == 0 {
		done = m.stopLoopLocked()
	}
	maybeLast := len(m.holders) == 0
	m.mu.Unlock()

	if done != nil {
		<-done
	}
	if !maybeLast {
		return nil
	}
	if err := m.lockOp(ctx); err != nil {
		return err
	}
	defer m.unlockOp()

	m.mu.Lock()
	stillEmpty := len(m.holders) == 0
	m.mu.Unlock()
	if !stillEmpty {
		// Another holder acquired a fresh lease while we waited; do not release it.
		return nil
	}
	return m.runner.Run(ctx, spriteEnvBin, "keep-awake", "--release")
}

// Err returns the most recent background renewal error observed while this
// handle was actively renewing, or nil if no failure is active.
func (h *Handle) Err() error {
	if h == nil || h.mgr == nil {
		return nil
	}
	m := h.mgr
	m.mu.Lock()
	defer m.mu.Unlock()
	state, ok := m.lookupLocked(h)
	if !ok {
		return nil
	}
	return state.renewErr
}

func (m *Manager) lookupLocked(h *Handle) (*holder, bool) {
	if h.epoch != m.epoch {
		return nil, false
	}
	state, ok := m.holders[h.id]
	return state, ok
}

func (m *Manager) addHolderLocked() *Handle {
	m.nextID++
	id := m.nextID
	m.holders[id] = &holder{renewing: true}
	m.renewing++
	return &Handle{mgr: m, id: id, epoch: m.epoch}
}

func (m *Manager) startLoopLocked() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	timer := m.clock.NewTimer(m.renewEvery)
	m.loopCancel = cancel
	m.loopDone = done
	go m.renewLoop(ctx, m.epoch, timer, done)
}

func (m *Manager) stopLoopLocked() chan struct{} {
	if m.loopCancel == nil {
		return nil
	}
	cancel, done := m.loopCancel, m.loopDone
	m.loopCancel = nil
	m.loopDone = nil
	cancel()
	return done
}

func (m *Manager) renewLoop(ctx context.Context, epoch uint64, timer Timer, done chan struct{}) {
	defer close(done)
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C():
		}

		if err := m.lockOp(ctx); err != nil {
			return
		}
		m.mu.Lock()
		active := ctx.Err() == nil && m.epoch == epoch && m.renewing > 0
		m.mu.Unlock()
		if !active {
			m.unlockOp()
			return
		}

		err := m.runner.Run(ctx, spriteEnvBin, "keep-awake", "--for", m.ttlArg)
		if ctx.Err() != nil {
			m.unlockOp()
			return
		}

		m.mu.Lock()
		if m.epoch == epoch {
			for _, state := range m.holders {
				if state.renewing {
					state.renewErr = err
				}
			}
		}
		next := ctx.Err() == nil && m.epoch == epoch && m.renewing > 0
		if next {
			timer = m.clock.NewTimer(m.renewEvery)
		} else {
			timer = nil
		}
		cb := m.onRenewError
		m.mu.Unlock()
		m.unlockOp()

		if err != nil && cb != nil {
			// Dispatch outside the renewal loop so callbacks may safely call
			// StopRenewal or Release without waiting on this goroutine.
			go cb(err)
		}
		if !next {
			return
		}
	}
}

func (m *Manager) lockOp(ctx context.Context) error {
	for {
		m.mu.Lock()
		if m.busy == nil {
			m.busy = make(chan struct{})
			m.mu.Unlock()
			return nil
		}
		wait := m.busy
		m.mu.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (m *Manager) unlockOp() {
	m.mu.Lock()
	close(m.busy)
	m.busy = nil
	m.mu.Unlock()
}

func formatDuration(d time.Duration) string {
	s := d.String()
	if strings.HasSuffix(s, "m0s") {
		s = strings.TrimSuffix(s, "0s")
	}
	if strings.HasSuffix(s, "h0m") {
		s = strings.TrimSuffix(s, "0m")
	}
	return s
}
