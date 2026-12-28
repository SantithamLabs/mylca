package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/lease"
)

const (
	turnsDirName     = ".turns"
	dispatchFileName = "dispatch.json"
	resultFileName   = "result.json"
	ackFileName      = "ack.json"
)

var (
	turnIDPattern   = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`)
	modelPattern    = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._/-]{0,127}$`)
	repoPartPattern = regexp.MustCompile(`^[a-zA-Z0-9._-]+$`)
)

// Only normalized metadata crosses the service boundary. In particular,
// Connector selection comes from the Worker template, never the caller.
type dispatch struct {
	TurnID     string       `json:"turn_id"`
	Mode       string       `json:"mode"`
	Model      string       `json:"model"`
	Event      github.Event `json:"event"`
	DeadlineAt time.Time    `json:"deadline_at"`
}

// ackRecord is the small durable record retained after result acknowledgement
// so duplicate dispatches continue returning 410 Gone without reopening the turn.
type ackRecord struct {
	TurnID         string    `json:"turn_id"`
	AcknowledgedAt time.Time `json:"acknowledged_at"`
	DispatchSHA256 string    `json:"dispatch_sha256,omitempty"`
}

// turnExecution holds the runtime context passed to the turn executor.
type turnExecution struct {
	Dispatch dispatch
	Access   *github.WorkerAccess
	Lease    *lease.Handle
	TurnDir  string
	Progress turnProgress
}

type turnRunner func(ctx context.Context, exec turnExecution)

type sidecarOptions struct {
	Config            config.Worker
	Gateway           connectors.Gateway
	Leases            *lease.Manager
	Clock             lease.Clock
	Now               func() time.Time
	RunTurn           turnRunner
	Agent             AgentClient
	Publisher         Publisher
	Deliverer         ResultDeliverer
	Terminator        Terminator
	Interrupter       ConversationInterrupter
	Processes         ProcessManager
	AgentServer       AgentServerController
	ReconcileInterval time.Duration
	AckGracePeriod    time.Duration
}

type sidecar struct {
	project           *workspaceManager
	cfg               config.Worker
	gateway           connectors.Gateway
	leases            *lease.Manager
	clock             lease.Clock
	workspaceDir      string
	turnsDir          string
	now               func() time.Time
	runTurn           turnRunner
	agent             AgentClient
	publisher         Publisher
	deliverer         ResultDeliverer
	terminator        Terminator
	interrupter       ConversationInterrupter
	processes         ProcessManager
	agentServer       AgentServerController
	reconcileInterval time.Duration
	ackGracePeriod    time.Duration

	submitMu sync.Mutex // serializes POST /internal/v1/turns and cancel lookups

	mu         sync.Mutex
	active     *activeRun
	graceHolds map[string]*graceHold

	baseCtx    context.Context
	baseCancel context.CancelFunc
	wg         sync.WaitGroup
}

type acceptOutcome struct {
	status int
	body   []byte
	errMsg string
}

func newSidecar(opts sidecarOptions) (*sidecar, error) {
	workspace := opts.Config.WorkspaceDir
	if strings.TrimSpace(workspace) == "" {
		workspace = config.DefaultWorkspaceDir
	}
	leases := opts.Leases
	if leases == nil {
		var err error
		leases, err = lease.New(lease.Options{
			TTL:        opts.Config.LeaseTTL,
			RenewEvery: opts.Config.LeaseRenewEvery,
		})
		if err != nil {
			return nil, err
		}
	}
	clk := opts.Clock
	now := opts.Now
	if clk == nil {
		if now != nil {
			clk = customNowClock{now: now}
		} else {
			clk = realSidecarClock{}
		}
	}
	if now == nil {
		now = clk.Now
	}
	reconcileInterval := opts.ReconcileInterval
	if reconcileInterval <= 0 {
		reconcileInterval = defaultReconcileRetryInterval
	}
	ackGracePeriod := opts.AckGracePeriod
	if ackGracePeriod <= 0 {
		ackGracePeriod = defaultAckGracePeriod
	}
	baseCtx, baseCancel := context.WithCancel(context.Background())
	var project *workspaceManager
	if opts.Publisher == nil && opts.Agent != nil {
		opts.Publisher = githubPublisher{root: workspace}
	}
	if _, ok := opts.Publisher.(githubPublisher); ok {
		project = &workspaceManager{root: workspace, processes: opts.Processes}
	}
	return &sidecar{
		project:           project,
		cfg:               opts.Config,
		gateway:           opts.Gateway,
		leases:            leases,
		clock:             clk,
		workspaceDir:      workspace,
		turnsDir:          filepath.Join(workspace, turnsDirName),
		now:               now,
		runTurn:           opts.RunTurn,
		agent:             opts.Agent,
		publisher:         opts.Publisher,
		deliverer:         opts.Deliverer,
		terminator:        opts.Terminator,
		interrupter:       opts.Interrupter,
		processes:         opts.Processes,
		agentServer:       opts.AgentServer,
		reconcileInterval: reconcileInterval,
		ackGracePeriod:    ackGracePeriod,
		graceHolds:        make(map[string]*graceHold),
		baseCtx:           baseCtx,
		baseCancel:        baseCancel,
	}, nil
}

// Shutdown cancels running turn executions and waits for background work to exit.
func (s *sidecar) Shutdown() {
	s.baseCancel()
	s.wg.Wait()
}

func (s *sidecar) turnDir(turnID string) string {
	return filepath.Join(s.turnsDir, turnID)
}

func validTurnID(id string) bool {
	return turnIDPattern.MatchString(id)
}

func validRepoFullName(full string) bool {
	owner, name, ok := strings.Cut(full, "/")
	if !ok || strings.Contains(name, "/") {
		return false
	}
	return validRepoPart(owner) && validRepoPart(name)
}

func validRepoPart(part string) bool {
	return part != "" && part != "." && part != ".." && repoPartPattern.MatchString(part)
}

func normalizeAndValidateDispatch(d *dispatch) (needsGit bool, err error) {
	if !validTurnID(d.TurnID) {
		return false, errors.New("invalid turn_id")
	}
	switch d.Mode {
	case "CODE", "REVIEW", "REPLY":
		needsGit = true
	case "NOTICE":
	default:
		return false, errors.New("invalid turn mode")
	}
	if d.Mode != "NOTICE" || d.Model != "" {
		if !modelPattern.MatchString(d.Model) {
			return false, errors.New("invalid model alias")
		}
	}
	if d.DeadlineAt.IsZero() {
		return false, errors.New("deadline_at is required")
	}
	d.DeadlineAt = d.DeadlineAt.UTC()
	if len(d.Event.ReviewCommentIDs) == 0 {
		d.Event.ReviewCommentIDs = nil
	}

	e := d.Event
	if strings.TrimSpace(e.DeliveryID) == "" || strings.TrimSpace(e.EventType) == "" || strings.TrimSpace(e.Action) == "" {
		return false, errors.New("event metadata is required")
	}
	if e.RepoID <= 0 || !validRepoFullName(e.RepoFullName) {
		return false, errors.New("invalid repository target")
	}
	if e.IssueNumber < 0 || e.PRNumber < 0 || e.ForkRepoID < 0 {
		return false, errors.New("invalid negative target identifier")
	}
	switch d.Mode {
	case "CODE":
		if e.ForkRepoID <= 0 || (e.IssueNumber <= 0 && e.PRNumber <= 0) {
			return false, errors.New("coding turn requires fork_repo_id and issue or PR number")
		}
	case "REVIEW", "REPLY":
		if e.PRNumber <= 0 || e.IssueNumber != 0 || e.ForkRepoID != 0 {
			return false, errors.New("review and reply turns require a PR target without a fork")
		}
	case "NOTICE":
		if e.PRNumber <= 0 {
			return false, errors.New("notice turn requires a PR target")
		}
	}
	return needsGit, nil
}

func canonicalDispatchBytes(d dispatch) ([]byte, error) {
	d.DeadlineAt = d.DeadlineAt.UTC()
	if len(d.Event.ReviewCommentIDs) == 0 {
		d.Event.ReviewCommentIDs = nil
	}
	return json.Marshal(d)
}

func digestHex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (s *sidecar) acceptTurn(ctx context.Context, turn dispatch, needsGit bool) acceptOutcome {
	canonical, err := canonicalDispatchBytes(turn)
	if err != nil {
		return acceptOutcome{status: http.StatusBadRequest, errMsg: "invalid turn payload"}
	}

	s.submitMu.Lock()
	defer s.submitMu.Unlock()

	dir := s.turnDir(turn.TurnID)
	dispatchPath := filepath.Join(dir, dispatchFileName)
	resultPath := filepath.Join(dir, resultFileName)
	ackPath := filepath.Join(dir, ackFileName)

	// Check stored dispatch metadata if this turn ID already exists on disk.
	storedBytes, dispatchExists, err := readOptionalFile(dispatchPath)
	if err != nil {
		return acceptOutcome{status: http.StatusInternalServerError, errMsg: "cannot read turn state"}
	}
	if dispatchExists {
		if !storedDispatchMatches(storedBytes, canonical) {
			return acceptOutcome{status: http.StatusConflict, errMsg: "conflicting dispatch for existing turn_id"}
		}
	}

	// 1. Acknowledged turns stay permanently finished (410 Gone).
	ackBytes, ackExists, err := readOptionalFile(ackPath)
	if err != nil {
		return acceptOutcome{status: http.StatusInternalServerError, errMsg: "cannot read acknowledgement state"}
	}
	if ackExists {
		if !dispatchExists && !ackMatchesDispatch(ackBytes, canonical) {
			return acceptOutcome{status: http.StatusConflict, errMsg: "conflicting dispatch for acknowledged turn_id"}
		}
		return acceptOutcome{status: http.StatusGone, errMsg: "turn already acknowledged"}
	}

	// 2. Completed turns return 200 OK with the stored result without reopening.
	resultBytes, resultExists, err := readOptionalFile(resultPath)
	if err != nil {
		return acceptOutcome{status: http.StatusInternalServerError, errMsg: "cannot read stored result"}
	}
	if resultExists {
		if !json.Valid(resultBytes) {
			return acceptOutcome{status: http.StatusInternalServerError, errMsg: "corrupt stored result"}
		}
		return acceptOutcome{status: http.StatusOK, body: resultBytes}
	}

	// 3. Matching duplicate while already running returns 202 without duplicate work.
	s.mu.Lock()
	var active string
	if s.active != nil {
		active = s.active.turnID
	}
	s.mu.Unlock()
	if active == turn.TurnID {
		return acceptOutcome{status: http.StatusAccepted}
	}

	// 4. Reject overlapping execution for a different turn ID.
	if active != "" {
		return acceptOutcome{status: http.StatusConflict, errMsg: "another turn is already running"}
	}

	// 5. Reject expired new work.
	if !dispatchExists && !turn.DeadlineAt.After(s.now().UTC()) {
		return acceptOutcome{status: http.StatusBadRequest, errMsg: "turn deadline has expired"}
	}

	// 6. Resolve GitHub OAuth (and Git Custom API when needed) before accepting work.
	access, err := github.ConnectWorker(ctx, s.gateway, s.cfg, needsGit)
	if err != nil {
		return acceptOutcome{status: http.StatusServiceUnavailable, errMsg: err.Error()}
	}

	// 7. Persist accepted metadata atomically BEFORE acquiring lease or returning 202.
	createdDir := !dispatchExists
	progress := turnProgress{Phase: phaseAccepted, UpdatedAt: s.now().UTC()}
	if !dispatchExists {
		if err := writeFileAtomic(dispatchPath, canonical); err != nil {
			return acceptOutcome{status: http.StatusServiceUnavailable, errMsg: "cannot persist turn metadata"}
		}
		if err := writeProgress(filepath.Join(dir, progressFileName), progress); err != nil {
			_ = os.RemoveAll(dir)
			return acceptOutcome{status: http.StatusServiceUnavailable, errMsg: "cannot persist turn progress"}
		}
	} else {
		var err error
		progress, err = readProgress(filepath.Join(dir, progressFileName))
		if err != nil {
			return acceptOutcome{status: http.StatusInternalServerError, errMsg: "cannot read turn progress"}
		}
	}

	// 8. Acquire local keep-awake lease BEFORE returning 202 or starting execution.
	handle, err := s.leases.Acquire(ctx)
	if err != nil {
		if createdDir {
			_ = os.RemoveAll(dir)
		}
		return acceptOutcome{status: http.StatusServiceUnavailable, errMsg: "cannot acquire keep-awake lease"}
	}

	// 9. Start execution once and record active turn before releasing submitMu.
	turnCtx, turnCancel := context.WithCancel(s.baseCtx)
	run := &activeRun{
		turnID:   turn.TurnID,
		turn:     turn,
		dir:      dir,
		lease:    handle,
		cancel:   turnCancel,
		progress: progress,
	}
	s.mu.Lock()
	s.active = run
	s.mu.Unlock()

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer turnCancel()
		s.runWorkflow(turnCtx, run, needsGit, progress, access, !createdDir)
	}()

	return acceptOutcome{status: http.StatusAccepted}
}

func storedDispatchMatches(storedBytes, wantCanonical []byte) bool {
	var stored dispatch
	dec := json.NewDecoder(bytes.NewReader(storedBytes))
	dec.DisallowUnknownFields()
	if dec.Decode(&stored) != nil {
		return false
	}
	gotCanonical, err := canonicalDispatchBytes(stored)
	if err != nil {
		return false
	}
	return bytes.Equal(gotCanonical, wantCanonical)
}

func ackMatchesDispatch(ackBytes, wantCanonical []byte) bool {
	var rec ackRecord
	if json.Unmarshal(ackBytes, &rec) != nil {
		return false
	}
	if rec.DispatchSHA256 == "" {
		return true
	}
	return rec.DispatchSHA256 == digestHex(wantCanonical)
}

func readOptionalFile(path string) ([]byte, bool, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return data, true, nil
}

func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}
