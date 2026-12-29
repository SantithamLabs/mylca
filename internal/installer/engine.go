package installer

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// StepStatus describes the execution state of one provisioning step.
type StepStatus string

const (
	StepPending   StepStatus = "pending"
	StepRunning   StepStatus = "running"
	StepSucceeded StepStatus = "succeeded"
	StepFailed    StepStatus = "failed"
	StepSkipped   StepStatus = "skipped"
)

// RunStatus describes the overall state of a provisioning run.
type RunStatus string

const (
	RunPending   RunStatus = "pending"
	RunRunning   RunStatus = "running"
	RunSucceeded RunStatus = "succeeded"
	RunFailed    RunStatus = "failed"
	RunCanceled  RunStatus = "canceled"
)

// Redactor scrubs registered secret strings (and their Base64 encodings) from
// log lines and error messages before they are buffered or streamed.
type Redactor struct {
	mu      sync.RWMutex
	secrets []string
}

// NewRedactor creates a Redactor preloaded with the given secrets.
func NewRedactor(secrets ...string) *Redactor {
	r := &Redactor{}
	r.Add(secrets...)
	return r
}

// Add registers additional non-empty secret strings for redaction.
func (r *Redactor) Add(secrets ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	seen := make(map[string]bool, len(r.secrets))
	for _, s := range r.secrets {
		seen[s] = true
	}
	for _, raw := range secrets {
		s := strings.TrimSpace(raw)
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		r.secrets = append(r.secrets, s)
	}
	// Replace longer secrets first so substrings do not leave partial fragments.
	sort.Slice(r.secrets, func(i, j int) bool {
		return len(r.secrets[i]) > len(r.secrets[j])
	})
}

// AddBasicCredential registers a username:password pair and its single-line Base64
// encoding so HTTP Basic credentials never appear in logs.
func (r *Redactor) AddBasicCredential(username, password string) {
	if strings.TrimSpace(password) == "" {
		return
	}
	combined := username + ":" + password
	encoded := base64.StdEncoding.EncodeToString([]byte(combined))
	r.Add(password, combined, encoded)
}

// Scrub replaces every registered secret in text with [REDACTED].
func (r *Redactor) Scrub(text string) string {
	if r == nil || text == "" {
		return text
	}
	r.mu.RLock()
	secrets := make([]string, len(r.secrets))
	copy(secrets, r.secrets)
	r.mu.RUnlock()

	out := text
	for _, s := range secrets {
		if s != "" && strings.Contains(out, s) {
			out = strings.ReplaceAll(out, s, "[REDACTED]")
		}
	}
	return out
}

// LogEntry is one structured, redacted log line emitted during a step.
type LogEntry struct {
	Timestamp time.Time `json:"timestamp"`
	StepID    string    `json:"step_id"`
	Level     string    `json:"level"`
	Message   string    `json:"message"`
}

// StepSnapshot is the JSON-serializable state of one step in a run.
type StepSnapshot struct {
	ID          string     `json:"id"`
	Title       string     `json:"title"`
	Description string     `json:"description"`
	DependsOn   []string   `json:"depends_on"`
	Status      StepStatus `json:"status"`
	StartedAt   *time.Time `json:"started_at,omitempty"`
	FinishedAt  *time.Time `json:"finished_at,omitempty"`
	DurationMS  int64      `json:"duration_ms"`
	Error       string     `json:"error,omitempty"`
	Logs        []LogEntry `json:"logs"`
}

// RunSnapshot is the complete point-in-time state of a provisioning run.
type RunSnapshot struct {
	ID              string         `json:"id"`
	Status          RunStatus      `json:"status"`
	ProgressPercent int            `json:"progress_percent"`
	StartedAt       time.Time      `json:"started_at"`
	FinishedAt      *time.Time     `json:"finished_at,omitempty"`
	Error           string         `json:"error,omitempty"`
	Steps           []StepSnapshot `json:"steps"`
	Artifacts       RunArtifacts   `json:"artifacts"`
}

// RunArtifacts stores non-secret outputs produced during provisioning.
type RunArtifacts struct {
	FlyOrg               string            `json:"fly_org,omitempty"`
	OrchestratorName     string            `json:"orchestrator_name,omitempty"`
	OrchestratorURL      string            `json:"orchestrator_url,omitempty"`
	WebhookURL           string            `json:"webhook_url,omitempty"`
	WorkerTemplateName   string            `json:"worker_template_name,omitempty"`
	CheckpointID         string            `json:"checkpoint_id,omitempty"`
	GitHubAPIConnectorID string            `json:"github_api_connector_id,omitempty"`
	GitHubGitConnectorID string            `json:"github_git_connector_id,omitempty"`
	ModelConnectorIDs    map[string]string `json:"model_connector_ids,omitempty"`
	Grants               []string          `json:"grants,omitempty"`
	SweeperAutomation    string            `json:"sweeper_automation,omitempty"`
	VerificationPassed   bool              `json:"verification_passed,omitempty"`
	VerificationChecks   []string          `json:"verification_checks,omitempty"`
}

// ProgressEvent is streamed over SSE to connected browser clients.
type ProgressEvent struct {
	Type     string        `json:"type"` // "snapshot", "step", "log", "run"
	RunID    string        `json:"run_id"`
	Snapshot *RunSnapshot  `json:"snapshot,omitempty"`
	Step     *StepSnapshot `json:"step,omitempty"`
	Log      *LogEntry     `json:"log,omitempty"`
}

// StepSpec defines one idempotent step in the provisioning DAG.
type StepSpec struct {
	ID          string
	Title       string
	Description string
	DependsOn   []string
	Run         func(ctx context.Context, rs *RunState) error
}

// RunState is passed to step handlers so they can read validated config, call
// Fly APIs, record non-secret artifacts, and emit redacted logs.
type RunState struct {
	Config   ValidatedConfig
	Fly      *FlyClient
	Redactor *Redactor

	mu        sync.RWMutex
	artifacts RunArtifacts
	emitLog   func(stepID, level, msg string)
	stepID    string

	// Internal runtime-only credentials (never serialized to RunArtifacts or logs).
	scopedSpritesToken string
}

// Logf emits a redacted info log line for the currently executing step.
func (rs *RunState) Logf(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	if rs.Redactor != nil {
		msg = rs.Redactor.Scrub(msg)
	}
	rs.mu.RLock()
	emit := rs.emitLog
	stepID := rs.stepID
	rs.mu.RUnlock()
	if emit != nil {
		emit(stepID, "info", msg)
	}
}

// Warnf emits a redacted warning log line for the currently executing step.
func (rs *RunState) Warnf(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	if rs.Redactor != nil {
		msg = rs.Redactor.Scrub(msg)
	}
	rs.mu.RLock()
	emit := rs.emitLog
	stepID := rs.stepID
	rs.mu.RUnlock()
	if emit != nil {
		emit(stepID, "warn", msg)
	}
}

// UpdateArtifacts safely mutates the non-secret RunArtifacts under lock.
func (rs *RunState) UpdateArtifacts(fn func(a *RunArtifacts)) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	fn(&rs.artifacts)
}

// Artifacts returns a copy of the current non-secret RunArtifacts.
func (rs *RunState) Artifacts() RunArtifacts {
	rs.mu.RLock()
	defer rs.mu.RUnlock()
	cp := rs.artifacts
	if rs.artifacts.ModelConnectorIDs != nil {
		cp.ModelConnectorIDs = make(map[string]string, len(rs.artifacts.ModelConnectorIDs))
		for k, v := range rs.artifacts.ModelConnectorIDs {
			cp.ModelConnectorIDs[k] = v
		}
	}
	if rs.artifacts.Grants != nil {
		cp.Grants = append([]string(nil), rs.artifacts.Grants...)
	}
	if rs.artifacts.VerificationChecks != nil {
		cp.VerificationChecks = append([]string(nil), rs.artifacts.VerificationChecks...)
	}
	return cp
}

// SetScopedSpritesToken stores the short-lived orchestrator Sprites token in
// memory only (and registers it with the redactor).
func (rs *RunState) SetScopedSpritesToken(token string) {
	rs.mu.Lock()
	rs.scopedSpritesToken = token
	rs.mu.Unlock()
	if rs.Redactor != nil {
		rs.Redactor.Add(token)
	}
}

// ScopedSpritesToken retrieves the in-memory scoped Sprites token.
func (rs *RunState) ScopedSpritesToken() string {
	rs.mu.RLock()
	defer rs.mu.RUnlock()
	return rs.scopedSpritesToken
}

type managedRun struct {
	mu          sync.Mutex
	id          string
	status      RunStatus
	startedAt   time.Time
	finishedAt  *time.Time
	errMsg      string
	specs       []StepSpec
	steps       []*StepSnapshot
	stepIndex   map[string]int
	state       *RunState
	cancelFn    context.CancelFunc
	subscribers map[chan ProgressEvent]struct{}
}

// Engine coordinates single-concurrency stepped provisioning runs, SSE event
// delivery, cancellation, and retry-from-failed-step recovery.
type Engine struct {
	mu        sync.Mutex
	lifecycle *Lifecycle
	stepSpecs func(cfg ValidatedConfig) []StepSpec
	runs      map[string]*managedRun
	activeID  string
	now       func() time.Time
}

// NewEngine creates a provisioning Engine tied to the server's Lifecycle.
func NewEngine(lifecycle *Lifecycle, stepSpecs func(cfg ValidatedConfig) []StepSpec) *Engine {
	if lifecycle == nil {
		lifecycle = &Lifecycle{}
	}
	return &Engine{
		lifecycle: lifecycle,
		stepSpecs: stepSpecs,
		runs:      make(map[string]*managedRun),
		now:       time.Now,
	}
}

// Start creates and launches a new provisioning run. Only one run may be active
// at a time.
func (e *Engine) Start(cfg ValidatedConfig, fly *FlyClient, extraSecrets ...string) (RunSnapshot, error) {
	specs := e.stepSpecs(cfg)
	ordered, err := orderSteps(specs)
	if err != nil {
		return RunSnapshot{}, err
	}
	if len(ordered) == 0 {
		return RunSnapshot{}, errors.New("provisioning pipeline has no steps")
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if e.activeID != "" {
		return RunSnapshot{}, ErrRunActive
	}
	if err := e.lifecycle.StartRun(ordered[0].ID); err != nil {
		return RunSnapshot{}, err
	}

	redactor := NewRedactor(cfg.Secrets()...)
	redactor.Add(extraSecrets...)
	redactor.AddBasicCredential(cfg.Raw.GitHubBotLogin, cfg.Raw.GitHubPAT)

	rs := &RunState{
		Config:   cfg,
		Fly:      fly,
		Redactor: redactor,
		artifacts: RunArtifacts{
			FlyOrg:             cfg.Raw.FlyOrg,
			OrchestratorName:   cfg.Raw.OrchestratorSpriteName,
			WorkerTemplateName: cfg.Raw.WorkerTemplateName,
			ModelConnectorIDs:  make(map[string]string),
		},
	}

	runID := uuid.NewString()
	now := e.now().UTC()
	mr := &managedRun{
		id:          runID,
		status:      RunRunning,
		startedAt:   now,
		specs:       ordered,
		steps:       make([]*StepSnapshot, len(ordered)),
		stepIndex:   make(map[string]int, len(ordered)),
		state:       rs,
		subscribers: make(map[chan ProgressEvent]struct{}),
	}
	for i, sp := range ordered {
		deps := append([]string(nil), sp.DependsOn...)
		if deps == nil {
			deps = []string{}
		}
		mr.steps[i] = &StepSnapshot{
			ID:          sp.ID,
			Title:       sp.Title,
			Description: sp.Description,
			DependsOn:   deps,
			Status:      StepPending,
			Logs:        []LogEntry{},
		}
		mr.stepIndex[sp.ID] = i
	}

	rs.emitLog = func(stepID, level, msg string) {
		mr.appendLog(e.now().UTC(), stepID, level, msg)
	}

	ctx, cancel := context.WithCancel(context.Background())
	mr.cancelFn = cancel
	e.runs[runID] = mr
	e.activeID = runID

	snap := mr.snapshotLocked(e.now().UTC())
	go e.executeRun(ctx, mr)
	return snap, nil
}

// Get returns a snapshot of a known run.
func (e *Engine) Get(runID string) (RunSnapshot, bool) {
	e.mu.Lock()
	mr := e.runs[runID]
	e.mu.Unlock()
	if mr == nil {
		return RunSnapshot{}, false
	}
	mr.mu.Lock()
	defer mr.mu.Unlock()
	return mr.snapshotLocked(e.now().UTC()), true
}

func (e *Engine) handoffConfig(runID string) (ValidatedConfig, string, bool) {
	e.mu.Lock()
	mr := e.runs[runID]
	e.mu.Unlock()
	if mr == nil {
		return ValidatedConfig{}, "", false
	}
	mr.mu.Lock()
	defer mr.mu.Unlock()
	if mr.status != RunSucceeded {
		return ValidatedConfig{}, "", false
	}
	url := mr.state.Artifacts().WebhookURL
	return mr.state.Config, url, url != ""
}

// Cancel cancels an active provisioning run.
func (e *Engine) Cancel(runID string) error {
	e.mu.Lock()
	mr := e.runs[runID]
	e.mu.Unlock()
	if mr == nil {
		return errors.New("run not found")
	}
	mr.mu.Lock()
	cancel := mr.cancelFn
	status := mr.status
	mr.mu.Unlock()
	if status != RunRunning {
		return fmt.Errorf("run %s is not running (status: %s)", runID, status)
	}
	if cancel != nil {
		cancel()
	}
	return nil
}

// Retry resumes a failed or canceled run from the first non-succeeded step
// without re-running steps that already succeeded.
func (e *Engine) Retry(runID string) (RunSnapshot, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	mr := e.runs[runID]
	if mr == nil {
		return RunSnapshot{}, errors.New("run not found")
	}
	if e.activeID != "" {
		return RunSnapshot{}, ErrRunActive
	}

	mr.mu.Lock()
	if mr.status != RunFailed && mr.status != RunCanceled {
		st := mr.status
		mr.mu.Unlock()
		return RunSnapshot{}, fmt.Errorf("run %s cannot be retried from status %s", runID, st)
	}
	firstStep := ""
	for _, s := range mr.steps {
		if s.Status != StepSucceeded {
			if firstStep == "" {
				firstStep = s.ID
			}
			s.Status = StepPending
			s.Error = ""
			s.StartedAt = nil
			s.FinishedAt = nil
			s.DurationMS = 0
		}
	}
	if firstStep == "" {
		snap := mr.snapshotLocked(e.now().UTC())
		mr.mu.Unlock()
		return snap, nil
	}
	if err := e.lifecycle.StartRun(firstStep); err != nil {
		mr.mu.Unlock()
		return RunSnapshot{}, err
	}

	mr.status = RunRunning
	mr.errMsg = ""
	mr.finishedAt = nil
	ctx, cancel := context.WithCancel(context.Background())
	mr.cancelFn = cancel
	e.activeID = runID

	snap := mr.snapshotLocked(e.now().UTC())
	mr.broadcastLocked(ProgressEvent{Type: "snapshot", RunID: mr.id, Snapshot: &snap})
	mr.mu.Unlock()

	go e.executeRun(ctx, mr)
	return snap, nil
}

// Subscribe returns an initial RunSnapshot, a buffered channel of subsequent
// ProgressEvents, and an unsubscribe function.
func (e *Engine) Subscribe(runID string) (RunSnapshot, <-chan ProgressEvent, func(), bool) {
	e.mu.Lock()
	mr := e.runs[runID]
	e.mu.Unlock()
	if mr == nil {
		return RunSnapshot{}, nil, nil, false
	}

	ch := make(chan ProgressEvent, 128)
	mr.mu.Lock()
	mr.subscribers[ch] = struct{}{}
	snap := mr.snapshotLocked(e.now().UTC())
	mr.mu.Unlock()

	unsub := func() {
		mr.mu.Lock()
		if _, ok := mr.subscribers[ch]; ok {
			delete(mr.subscribers, ch)
			close(ch)
		}
		mr.mu.Unlock()
	}
	return snap, ch, unsub, true
}

func (e *Engine) executeRun(ctx context.Context, mr *managedRun) {
	defer func() {
		e.mu.Lock()
		if e.activeID == mr.id {
			e.activeID = ""
		}
		e.mu.Unlock()
		e.lifecycle.FinishRun()
	}()

	var runErr string
	canceled := false

	for i, spec := range mr.specs {
		mr.mu.Lock()
		step := mr.steps[i]
		if step.Status == StepSucceeded {
			mr.mu.Unlock()
			continue
		}

		// Dependency gating: skip if any prerequisite failed or was skipped.
		depBlocked := false
		for _, depID := range spec.DependsOn {
			depIdx := mr.stepIndex[depID]
			depStatus := mr.steps[depIdx].Status
			if depStatus != StepSucceeded {
				depBlocked = true
				break
			}
		}
		if depBlocked || ctx.Err() != nil {
			step.Status = StepSkipped
			if ctx.Err() != nil {
				canceled = true
			}
			cp := cloneStepSnapshot(step, e.now().UTC())
			mr.broadcastLocked(ProgressEvent{Type: "step", RunID: mr.id, Step: &cp})
			mr.mu.Unlock()
			continue
		}

		start := e.now().UTC()
		step.Status = StepRunning
		step.StartedAt = &start
		step.FinishedAt = nil
		step.Error = ""
		cp := cloneStepSnapshot(step, start)
		mr.broadcastLocked(ProgressEvent{Type: "step", RunID: mr.id, Step: &cp})
		mr.mu.Unlock()

		e.lifecycle.SetActiveStep(spec.ID)
		mr.state.mu.Lock()
		mr.state.stepID = spec.ID
		mr.state.mu.Unlock()

		err := spec.Run(ctx, mr.state)
		finish := e.now().UTC()

		mr.mu.Lock()
		step.FinishedAt = &finish
		step.DurationMS = finish.Sub(start).Milliseconds()
		if err != nil {
			scrubbed := mr.state.Redactor.Scrub(err.Error())
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				canceled = true
				step.Status = StepFailed
				step.Error = "canceled by operator"
				runErr = "canceled by operator"
			} else {
				step.Status = StepFailed
				step.Error = scrubbed
				runErr = scrubbed
			}
			mr.appendLogLocked(finish, spec.ID, "error", step.Error)
		} else {
			step.Status = StepSucceeded
		}
		cpAfter := cloneStepSnapshot(step, finish)
		mr.broadcastLocked(ProgressEvent{Type: "step", RunID: mr.id, Step: &cpAfter})
		mr.mu.Unlock()
	}

	end := e.now().UTC()
	mr.mu.Lock()
	mr.finishedAt = &end
	if canceled {
		mr.status = RunCanceled
		if mr.errMsg == "" {
			mr.errMsg = "installation canceled"
		}
	} else if runErr != "" {
		mr.status = RunFailed
		mr.errMsg = runErr
	} else {
		mr.status = RunSucceeded
	}
	snap := mr.snapshotLocked(end)
	mr.broadcastLocked(ProgressEvent{Type: "run", RunID: mr.id, Snapshot: &snap})
	mr.mu.Unlock()
}

func (mr *managedRun) appendLog(ts time.Time, stepID, level, msg string) {
	mr.mu.Lock()
	defer mr.mu.Unlock()
	mr.appendLogLocked(ts, stepID, level, msg)
}

func (mr *managedRun) appendLogLocked(ts time.Time, stepID, level, msg string) {
	entry := LogEntry{
		Timestamp: ts,
		StepID:    stepID,
		Level:     level,
		Message:   msg,
	}
	if idx, ok := mr.stepIndex[stepID]; ok {
		mr.steps[idx].Logs = append(mr.steps[idx].Logs, entry)
	}
	cp := entry
	mr.broadcastLocked(ProgressEvent{Type: "log", RunID: mr.id, Log: &cp})
}

func (mr *managedRun) broadcastLocked(ev ProgressEvent) {
	for ch := range mr.subscribers {
		select {
		case ch <- ev:
		default:
			// Slow subscriber; drop oldest or skip to avoid blocking provisioning.
		}
	}
}

func (mr *managedRun) snapshotLocked(now time.Time) RunSnapshot {
	steps := make([]StepSnapshot, len(mr.steps))
	completed := 0
	for i, s := range mr.steps {
		steps[i] = cloneStepSnapshot(s, now)
		if s.Status == StepSucceeded || s.Status == StepFailed || s.Status == StepSkipped {
			completed++
		}
	}
	pct := 0
	if len(mr.steps) > 0 {
		pct = (completed * 100) / len(mr.steps)
	}
	var fin *time.Time
	if mr.finishedAt != nil {
		t := *mr.finishedAt
		fin = &t
	}
	return RunSnapshot{
		ID:              mr.id,
		Status:          mr.status,
		ProgressPercent: pct,
		StartedAt:       mr.startedAt,
		FinishedAt:      fin,
		Error:           mr.errMsg,
		Steps:           steps,
		Artifacts:       mr.state.Artifacts(),
	}
}

func cloneStepSnapshot(s *StepSnapshot, now time.Time) StepSnapshot {
	cp := *s
	cp.DependsOn = append([]string(nil), s.DependsOn...)
	cp.Logs = append([]LogEntry(nil), s.Logs...)
	if s.StartedAt != nil {
		t := *s.StartedAt
		cp.StartedAt = &t
		if s.FinishedAt == nil && s.Status == StepRunning {
			cp.DurationMS = now.Sub(t).Milliseconds()
		}
	}
	if s.FinishedAt != nil {
		t := *s.FinishedAt
		cp.FinishedAt = &t
	}
	return cp
}

// orderSteps validates step IDs and dependency edges and returns steps in
// deterministic topological order.
func orderSteps(specs []StepSpec) ([]StepSpec, error) {
	byID := make(map[string]StepSpec, len(specs))
	inDegree := make(map[string]int, len(specs))
	dependents := make(map[string][]string, len(specs))
	orderHint := make(map[string]int, len(specs))

	for i, sp := range specs {
		if strings.TrimSpace(sp.ID) == "" {
			return nil, errors.New("step ID is required")
		}
		if _, exists := byID[sp.ID]; exists {
			return nil, fmt.Errorf("duplicate step ID %q", sp.ID)
		}
		byID[sp.ID] = sp
		inDegree[sp.ID] = 0
		orderHint[sp.ID] = i
	}
	for _, sp := range specs {
		for _, dep := range sp.DependsOn {
			if _, ok := byID[dep]; !ok {
				return nil, fmt.Errorf("step %q depends on unknown step %q", sp.ID, dep)
			}
			inDegree[sp.ID]++
			dependents[dep] = append(dependents[dep], sp.ID)
		}
	}

	var ready []string
	for _, sp := range specs {
		if inDegree[sp.ID] == 0 {
			ready = append(ready, sp.ID)
		}
	}

	var ordered []StepSpec
	for len(ready) > 0 {
		sort.Slice(ready, func(i, j int) bool {
			return orderHint[ready[i]] < orderHint[ready[j]]
		})
		curr := ready[0]
		ready = ready[1:]
		ordered = append(ordered, byID[curr])
		for _, next := range dependents[curr] {
			inDegree[next]--
			if inDegree[next] == 0 {
				ready = append(ready, next)
			}
		}
	}
	if len(ordered) != len(specs) {
		return nil, errors.New("provisioning step graph contains a cycle")
	}
	return ordered, nil
}
