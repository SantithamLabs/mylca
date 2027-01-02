//go:build integration

package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/github"
	"github.com/dkh/mylca/internal/gitwork"
	"github.com/dkh/mylca/internal/lease"
	sidecarapi "github.com/dkh/mylca/internal/sidecar"
	"github.com/dkh/mylca/internal/testgit"
	"github.com/dkh/mylca/internal/testgithub"
)

// Only this gateway knows the simulated upstream credentials. The guest
// sees discovery metadata, OAuth responses and Git protocol bytes.
type workerFixture struct {
	t                                 *testing.T
	git                               *testgit.Server
	root, token, basic                string
	public, withdraw, closed, moved   bool
	dropPush, reject, revokeAfterPush atomic.Bool
	pushes                            atomic.Int32
	writes                            int
	prBody, prBase                    string
	reviews, inline, general          []map[string]any
	botPRReviews                      []map[string]any
	reviewRequests                    []string
	reviewDenials                     int
	reviewerPending, denyReview       bool
}

func (f *workerFixture) clean(b []byte) {
	if bytes.Contains(b, []byte(f.token)) || bytes.Contains(b, []byte(f.basic)) {
		f.t.Error("credential in guest data")
	}
}

func newWorkerFixture(t *testing.T, format string) *workerFixture {
	f := &workerFixture{t: t, root: t.TempDir(), token: "ghp_syntheticGatewayOnly012345", prBase: "main"}
	f.basic = base64.StdEncoding.EncodeToString([]byte("bot:" + f.token))
	// Record the arguments seen by Git itself, including subprocesses.
	bin := t.TempDir()
	realGit, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	log := filepath.Join(f.root, "git-arguments")
	wrapper := fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' \"$@\" >> %q\nexec %q \"$@\"\n", log, realGit)
	if err := os.WriteFile(filepath.Join(bin, "git"), []byte(wrapper), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	f.git = testgit.New(t, format, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "" {
				t.Error("guest Git authorization")
			}
			f.clean([]byte(r.RequestURI))
			path := strings.TrimPrefix(r.URL.Path, "/gateway/git/")
			if !strings.HasPrefix(path, "org/") && !strings.HasPrefix(path, "bot/") {
				http.Error(w, f.token, 403)
				return
			}
			service := r.URL.Query().Get("service")
			if r.Method == "GET" && (service != "git-upload-pack" && service != "git-receive-pack") {
				t.Error("lost service query")
			}
			if strings.Contains(r.RequestURI, "receive-pack") && !strings.HasPrefix(path, "bot/fork.git/") {
				t.Error("upstream receive-pack")
			}
			if strings.HasSuffix(path, "/git-receive-pack") {
				f.pushes.Add(1)
				if f.reject.Load() {
					http.Error(w, f.basic, 413)
					return
				}
				if f.dropPush.Swap(false) {
					rr := httptest.NewRecorder()
					next.ServeHTTP(rr, r)
					http.Error(w, f.token, 502)
					return
				}
			}
			next.ServeHTTP(w, r)
		})
	})
	f.inline = []map[string]any{{"id": 11, "body": "root"}, {"id": 12, "in_reply_to_id": 11, "body": "mention"}}
	f.general = []map[string]any{{"id": 13, "body": "question"}}
	return f
}

const botJSON = `{"id":99,"login":"bot"}`
const issueAuthorJSON = `{"id":21,"login":"issue-author","type":"User"}`
const forkRef = "refs/heads/mylca/issue-7"

func (f *workerFixture) head() string { return testgit.Git(f.t, f.git.Fork, "rev-parse", forkRef) }

func (f *workerFixture) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Host != "sprite.internal" || r.Header.Get("Authorization") != "" {
		f.t.Error("guest bypassed OAuth gateway")
	}
	rr := httptest.NewRecorder()
	rr.Header().Set("Content-Type", "application/json")
	if r.URL.Path == "/v1/gateway/list" {
		fmt.Fprint(rr, `{"connections":[{"id":"api","provider":"github","gateway_base_url":"http://sprite.internal/gw/oauth"},{"id":"git","provider":"custom_api","gateway_base_url":"http://sprite.internal/gateway/git"}]}`)
		return rr.Result(), nil
	}
	const prefix = "/gw/oauth/"
	if !strings.HasPrefix(r.URL.Path, prefix) {
		f.t.Error("lost OAuth gateway prefix")
	}
	path := strings.TrimPrefix(r.URL.Path, prefix)
	const repo = "repos/org/renamed/"
	path = strings.TrimPrefix(path, repo)
	visibility := "private"
	if f.public {
		visibility = "public"
	}
	switch path {
	case "graphql":
		reply := testgithub.Checks(f.head(), "", testgithub.JobCheck("build", "FAILURE", true, 31))
		fmt.Fprint(rr, strings.NewReplacer("helper", "bot", "issue-1", "issue-7", "current", "renamed", "trunk", "main", `"databaseId":12`, `"databaseId":1`, `"databaseId":44`, `"databaseId":2`).Replace(reply))
		return rr.Result(), nil
	case "rules/branches/main":
		fmt.Fprint(rr, testgithub.BuildRule)
		return rr.Result(), nil
	case "actions/runs/20":
		fmt.Fprintf(rr, `{"id":20,"run_attempt":1,"repository":{"id":1},"head_repository":{"id":2},"head_sha":%q,"head_branch":"mylca/issue-7","event":"pull_request","status":"completed"}`, f.head())
		return rr.Result(), nil
	case "actions/runs/20/attempts/1/jobs":
		fmt.Fprintf(rr, `{"jobs":[{"name":"build","id":31,"run_id":20,"run_attempt":1,"head_sha":%q,"status":"completed","conclusion":"failure","steps":[{"number":2,"conclusion":"failure"}]}]}`, f.head())
		return rr.Result(), nil
	case "actions/jobs/31/steps/2/logs":
		fmt.Fprint(rr, "failed assertion\nTOKEN=sensitive")
		return rr.Result(), nil
	}
	if r.Method == "POST" && path == "pulls/9/requested_reviewers" {
		var body struct{ Reviewers []string }
		if json.NewDecoder(r.Body).Decode(&body) != nil || len(body.Reviewers) != 1 || body.Reviewers[0] != "issue-author" {
			f.t.Error("review should be requested from the issue author")
		}
		if f.denyReview {
			f.reviewDenials++
			rr.WriteHeader(http.StatusForbidden)
			fmt.Fprint(rr, `{"message":"Forbidden"}`)
		} else {
			if f.reviewerPending {
				f.t.Error("duplicated a pending request")
			}
			f.reviewRequests = append(f.reviewRequests, f.head())
			f.reviewerPending = true
			rr.WriteHeader(http.StatusCreated)
			fmt.Fprint(rr, `{}`)
		}
		return rr.Result(), nil
	}
	if r.Method != "GET" {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		f.clean(raw)
		var b struct {
			Head, Base, Body, Event string
			Commit                  string `json:"commit_id"`
			Root                    int    `json:"in_reply_to"`
		}
		if json.Unmarshal(raw, &b) != nil || !strings.Contains(b.Body, "<!-- mylca-turn:") {
			f.t.Error("invalid API body")
		}
		f.writes++
		obj := map[string]any{"id": 100 + f.writes, "user": json.RawMessage(botJSON), "body": b.Body}
		switch r.Method + " " + path {
		case "POST pulls":
			if b.Head != "bot:mylca/issue-7" || b.Base != "main" || f.prBody != "" {
				f.t.Error("invalid PR creation")
			}
			f.prBody = b.Body
		case "PATCH pulls/9":
			if f.prBody == "" || !strings.Contains(b.Body, f.prBody) {
				f.t.Error("lost PR body")
			}
			f.prBody = b.Body
		case "POST pulls/8/reviews":
			if b.Commit != f.git.Human || b.Event != "REQUEST_CHANGES" {
				f.t.Error("unpinned review")
			}
			obj["commit_id"] = b.Commit
			obj["state"] = "CHANGES_REQUESTED"
			f.reviews = append(f.reviews, obj)
			f.withdraw = true
		case "POST pulls/8/comments":
			if b.Root != 11 {
				f.t.Error("incorrect thread root")
			}
			obj["in_reply_to_id"] = b.Root
			f.inline = append(f.inline, obj)
		case "POST issues/8/comments", "POST issues/9/comments", "POST issues/7/comments":
			f.general = append(f.general, obj)
		default:
			f.t.Errorf("unexpected write %s", path)
		}
		// The server has committed the operation but the client lost the response.
		return nil, errors.New("lost response")
	}
	switch path {
	case "user":
		fmt.Fprint(rr, botJSON)
	case "user/repos":
		fmt.Fprint(rr, `[{"id":1}]`)
	case "repositories/1":
		fmt.Fprintf(rr, `{"id":1,"name":"renamed","owner":{"id":42,"type":"Organization","login":"org"},"visibility":%q,"permissions":{"pull":true,"push":false}}`, visibility)
	case "repositories/2":
		fmt.Fprintf(rr, `{"id":2,"name":"fork","owner":%s,"visibility":%q,"permissions":{"push":true},"fork":true,"parent":{"id":1}}`, botJSON, visibility)
	case "issues/7":
		assigned := botJSON
		if f.withdraw || f.revokeAfterPush.Load() && f.pushes.Load() > 0 {
			assigned = ""
		}
		fmt.Fprintf(rr, `{"number":7,"state":"open","title":"Change","user":%s,"assignees":[%s]}`, issueAuthorJSON, assigned)
	case "pulls/9/reviews":
		reviews := f.botPRReviews
		if reviews == nil {
			reviews = []map[string]any{}
		}
		json.NewEncoder(rr).Encode(reviews)
	case "pulls/9/reviews/31":
		fmt.Fprint(rr, `{"id":31,"state":"CHANGES_REQUESTED","user":{"login":"another-reviewer","id":22}}`)
	case "pulls/9/reviews/31/comments":
		fmt.Fprint(rr, `[]`)
	case "pulls/9", "pulls":
		state := "open"
		if f.closed {
			state = "closed"
		}
		body, _ := json.Marshal(f.prBody)
		requested := ""
		if f.reviewerPending {
			requested = issueAuthorJSON
		}
		pr := fmt.Sprintf(`{"number":9,"state":%q,"user":%s,"base":{"ref":%q,"repo":{"id":1}},"head":{"ref":"mylca/issue-7","repo":{"id":2},"sha":%q},"body":%s,"requested_reviewers":[%s]}`, state, botJSON, f.prBase, f.head(), body, requested)
		if path == "pulls" {
			pr = "[" + pr + "]"
		}
		fmt.Fprint(rr, pr)
	case "pulls/8":
		requested := botJSON
		if f.withdraw {
			requested = ""
		}
		id := f.git.Human
		if f.moved {
			id = f.git.Main
		}
		fmt.Fprintf(rr, `{"number":8,"state":"open","user":{"login":"person","id":10},"base":{"ref":"main","repo":{"id":1}},"head":{"sha":%q},"requested_reviewers":[%s]}`, id, requested)
	case "pulls/8/reviews":
		json.NewEncoder(rr).Encode(f.reviews)
	case "pulls/8/comments":
		json.NewEncoder(rr).Encode(f.inline)
	case "issues/8/comments", "issues/9/comments", "issues/7/comments":
		json.NewEncoder(rr).Encode(f.general)
	default:
		f.t.Errorf("unexpected API read %s", path)
		rr.WriteHeader(404)
	}
	return rr.Result(), nil
}

func (f *workerFixture) config() config.Worker {
	cfg := testWorkerConfig(f.root)
	cfg.GitHubBotLogin = "bot"
	cfg.GitHubAPIConnectorID = "api"
	cfg.GitHubGitConnectorID = "git"
	return cfg
}

// Restart the real sidecar with no in-memory agent, outcome or connection.
func (f *workerFixture) restart(turn dispatch) json.RawMessage {
	t := f.t
	cfg := f.config()
	leases, err := lease.New(lease.Options{TTL: cfg.LeaseTTL, RenewEvery: cfg.LeaseRenewEvery, Runner: &noopLeaseRunner{}})
	if err != nil {
		t.Fatal(err)
	}
	deliver := newFakeDeliverer()
	sc, err := newSidecar(sidecarOptions{Config: cfg, Gateway: connectors.Gateway{Transport: f}, Leases: leases,
		Publisher: githubPublisher{f.root}, Processes: &fakeProcessManager{exited: true}, Deliverer: deliver})
	if err != nil {
		t.Fatal(err)
	}
	defer sc.Shutdown()
	if err = sc.Recover(t.Context()); err != nil {
		t.Fatal(err)
	}
	if deliver.wait(t) != turn.TurnID {
		t.Fatal("wrong delivery")
	}
	result, err := os.ReadFile(filepath.Join(sc.turnDir(turn.TurnID), resultFileName))
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func (f *workerFixture) access() *github.WorkerAccess {
	a, err := github.ConnectWorker(f.t.Context(), connectors.Gateway{Transport: f}, f.config(), true)
	if err != nil {
		f.t.Fatal(err)
	}
	// Git runs out of process. Map only the internal origin to loopback.
	a.GitBaseURL = strings.Replace(a.GitBaseURL, "http://sprite.internal", strings.TrimSuffix(f.git.URL, "/gateway/git/"), 1)
	return a
}

func (f *workerFixture) run(id, mode, outcome string, e github.Event, change func()) turnResult {
	t := f.t
	t.Helper()
	ctx := t.Context()
	e.RepoID = 1
	e.BaseRef = "main"
	e.DeliveryID = id
	e.RepoFullName = "org/renamed"
	if e.EventType == "" {
		e.EventType = "issues"
	}
	if e.Action == "" {
		e.Action = "created"
	}
	turn := dispatch{TurnID: id, Mode: mode, Event: e, Model: "fake", DeadlineAt: time.Now().Add(time.Minute)}
	stored, err := canonicalDispatchBytes(turn)
	if err != nil {
		t.Fatal(err)
	}
	if err = writeFileAtomic(filepath.Join(f.root, turnsDirName, id, dispatchFileName), stored); err != nil {
		t.Fatal(err)
	}
	a := f.access()
	w := workspaceManager{f.root, &fakeProcessManager{exited: true}}
	progress := turnProgress{Phase: phaseAccepted}
	if err := w.prepare(ctx, turn, a, &progress); err != nil {
		t.Fatal(err)
	}
	project := filepath.Join(f.root, "project")
	if mode == "REVIEW" {
		prompt, err := buildPrompt(f.root, "../../deploy/prompts", turn, progress)
		if err != nil || !strings.Contains(prompt, f.git.Human) || !strings.Contains(prompt, "+human") || strings.Contains(progress.ReviewDiff, "upstream") {
			t.Fatalf("invalid review prompt: %v", err)
		}
	}
	if mode != "CODE" && progress.InputHeadSHA != f.git.Human {
		t.Fatal("wrong PR checkout")
	}
	if err := os.WriteFile(filepath.Join(project, "binary"), []byte{0, 1, 255, byte(len(id))}, 0600); err != nil {
		t.Fatal(err)
	}
	if outcome == "PUSHED" {
		testgit.Git(t, project, "add", "binary")
		commit := exec.CommandContext(ctx, "git", "commit", "--allow-empty", "-m", id, "-m", "Co-authored-by: openhands <openhands@all-hands.dev>")
		commit.Dir = project
		commit.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + f.root, "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null"}
		if out, err := commit.CombinedOutput(); err != nil {
			t.Fatalf("agent commit: %v: %s", err, out)
		}
	}
	if change != nil {
		change()
	}
	progress.Phase = phasePublishing
	answer := proposal{Outcome: outcome, Summary: "finished", Reason: "blocked"}
	if len(e.CIFailures) > 0 {
		prompt, err := buildPrompt(f.root, "../../deploy/prompts", turn, progress)
		if err != nil || !strings.Contains(prompt, "failed assertion") || strings.Contains(prompt, "sensitive") || !strings.Contains(prompt, "Repair the required CI") {
			t.Fatalf("invalid repair prompt: %v", err)
		}
		passed := true
		answer.Checks = []checkResult{{Command: "go test ./...", Passed: &passed}}
	}
	progress.AgentOutput, _ = json.Marshal(answer)
	dir := filepath.Join(f.root, turnsDirName, id)
	path := filepath.Join(dir, progressFileName)
	if err := writeProgress(path, progress); err != nil {
		t.Fatal(err)
	}
	if err := w.finish(ctx, turn); err != nil {
		t.Fatal(err)
	}
	if mode != "CODE" {
		if _, err := os.Stat(project); !os.IsNotExist(err) {
			t.Fatal("review edits survived")
		}
	}
	before := f.writes
	raw, err := (githubPublisher{f.root}).Publish(ctx, turn, a, progress)
	for tries := 0; err != nil && tries < 3; tries++ {
		f.clean([]byte(err.Error()))
		t.Logf("recovering %s after %v", id, err)
		if f.writes > before {
			raw, err = f.restart(turn), nil
			break
		}
		saved, readErr := readProgress(path)
		if readErr != nil {
			t.Fatal(readErr)
		}
		pub := githubPublisher{f.root}
		a = f.access()
		rec, recErr := pub.Reconcile(ctx, turn, a, saved)
		if recErr != nil {
			t.Fatal(recErr)
		}
		switch rec.Status {
		case PublishConfirmed:
			raw, err = rec.Outcome, nil
		case PublishMissing:
			raw, err = pub.Publish(ctx, turn, a, saved)
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	result, err := validateAndMarshalResult(turn, raw)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sidecarapi.DecodeAndValidateResult(turn.TurnID, mode, result); err != nil {
		t.Fatalf("orchestrator rejected Worker result: %v", err)
	}
	if f.writes == before {
		if err = writeFileAtomic(filepath.Join(dir, resultFileName), result); err != nil {
			t.Fatal(err)
		}
	}
	var res turnResult
	if err = json.Unmarshal(result, &res); err != nil {
		t.Fatal(err)
	}
	expected := 1
	if res.Status == resultStatusFailed {
		expected = 0
	}
	if f.writes-before != expected {
		t.Fatal("duplicate or missing write")
	}
	if err := filepath.Walk(f.root, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return err
		}
		b, err := os.ReadFile(path)
		f.clean(b)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return res
}

func TestFreshWorkerHydratesRetargetedPR(t *testing.T) {
	f := newWorkerFixture(t, "sha1")
	f.prBase = "release"
	testgit.Git(t, f.git.Up, "update-ref", "refs/heads/release", f.git.Main)
	testgit.Git(t, f.git.Fork, "update-ref", forkRef, f.git.Main)
	turn := dispatch{TurnID: "reactivated", Mode: "CODE", Event: github.Event{
		RepoID: 1, ForkRepoID: 2, IssueNumber: 7, PRNumber: 9, BaseRef: "main",
	}}
	w := workspaceManager{f.root, &fakeProcessManager{exited: true}}
	var progress turnProgress
	if err := w.prepare(t.Context(), turn, f.access(), &progress); err != nil {
		t.Fatal(err)
	}
	if progress.Target.Base != "release" || progress.InputHeadSHA != f.git.Main {
		t.Fatalf("prepared stale target or head: %+v", progress)
	}
	if head := testgit.Git(t, filepath.Join(f.root, "project"), "rev-parse", "HEAD"); head != f.git.Main {
		t.Fatalf("fresh checkout head = %s", head)
	}
}

func TestWorkerGitPublication(t *testing.T) {
	for _, format := range []string{"sha1", "sha256"} {
		t.Run(format, func(t *testing.T) { testWorkerGitPublication(t, format) })
	}
}

func testWorkerGitPublication(t *testing.T, format string) {
	f := newWorkerFixture(t, format)
	testgit.Git(t, f.git.Fork, "update-ref", "-d", forkRef)
	f.dropPush.Store(true)
	e := github.Event{ForkRepoID: 2, IssueNumber: 7}
	first := f.run("initial", "CODE", "PUSHED", e, nil)
	if first.PRNumber != 9 || first.PushedSHA != f.head() || f.pushes.Load() != 1 {
		t.Fatalf("initial %+v", first)
	}
	if len(f.reviewRequests) != 1 || f.reviewRequests[0] != first.PushedSHA {
		t.Fatalf("initial review requests: %v", f.reviewRequests)
	}
	f.reviewerPending = false
	f.botPRReviews = []map[string]any{{"user": json.RawMessage(issueAuthorJSON), "state": "CHANGES_REQUESTED", "commit_id": first.PushedSHA}}
	e.PRNumber, e.ReviewID = 9, 31
	second := f.run("update", "CODE", "PUSHED", e, nil)
	if second.PRNumber != 9 || second.PushedSHA != f.head() || second.PushedSHA == first.PushedSHA || f.pushes.Load() != 2 {
		t.Fatalf("follow-up %+v", second)
	}
	if len(f.reviewRequests) != 2 || f.reviewRequests[1] != second.PushedSHA {
		t.Fatalf("follow-up review requests: %v", f.reviewRequests)
	}
	for _, head := range []string{first.PushedSHA, second.PushedSHA} {
		const want = "bot <99+bot@users.noreply.github.com>\nbot <99+bot@users.noreply.github.com>\nCo-authored-by: openhands <openhands@all-hands.dev>"
		if got := testgit.Git(t, f.git.Fork, "show", "-s", "--format=%an <%ae>%n%cn <%ce>%n%b", head); got != want {
			t.Fatalf("published commit identity and trailer: %q", got)
		}
	}
	if testgit.Git(t, f.git.Fork, "rev-parse", forkRef+"^") != first.PushedSHA || testgit.Git(t, f.git.Up, "rev-parse", "main") != f.git.Main {
		t.Fatal("unexpected refs")
	}
	for _, o := range []string{"NO_CHANGES", "BLOCKED"} {
		res := f.run(o, "CODE", o, e, nil)
		if res.Outcome != o || res.CommentID <= 0 || res.PushedSHA != "" {
			t.Fatal(res)
		}
	}
	f.reject.Store(true)
	res := f.run("oversized", "CODE", "PUSHED", e, nil)
	if res.Outcome != "BLOCKED" || !strings.Contains(res.Reason, "413") || f.head() != second.PushedSHA || f.pushes.Load() != 3 {
		t.Fatal(res)
	}
	res = f.run("visibility", "CODE", "PUSHED", e, func() { f.public = true })
	if res.Status != resultStatusFailed || f.pushes.Load() != 3 {
		t.Fatal(res)
	}
}

func TestWorkerGitReviewRequestDenied(t *testing.T) {
	f := newWorkerFixture(t, "sha1")
	f.denyReview = true
	testgit.Git(t, f.git.Fork, "update-ref", "-d", forkRef)
	res := f.run("initial", "CODE", "PUSHED", github.Event{ForkRepoID: 2, IssueNumber: 7}, nil)
	if f.reviewDenials != 1 || res.Outcome != "PUSHED" || res.PRNumber != 9 || res.PushedSHA != f.head() {
		t.Fatalf("review request denied %d times; outcome: %+v", f.reviewDenials, res)
	}
}

func TestWorkerGitHumanPR(t *testing.T) {
	for _, format := range []string{"sha1", "sha256"} {
		t.Run(format, func(t *testing.T) { testWorkerGitHumanPR(t, format) })
	}
}

func testWorkerGitHumanPR(t *testing.T, format string) {
	f := newWorkerFixture(t, format)
	f.public = true
	e := github.Event{PRNumber: 8, EventType: "pull_request", Action: "review_requested", RequestedReviewer: &github.User{Login: "bot"}}
	if r := f.run("moved", "REVIEW", "COMMENT", e, func() { f.moved = true }); r.Status != resultStatusFailed {
		t.Fatal(r)
	}
	f.moved = false
	if r := f.run("withdrawn", "REVIEW", "COMMENT", e, func() { f.withdraw = true }); r.Status != resultStatusFailed {
		t.Fatal(r)
	}
	f.withdraw = false
	if r := f.run("review", "REVIEW", "REQUEST_CHANGES", e, nil); r.ReviewID != 101 {
		t.Fatal(r)
	}
	e = github.Event{PRNumber: 8, EventType: "pull_request_review_comment", Comment: &github.Comment{ID: 12, ThreadRootID: 11, MentionsBot: true}}
	if r := f.run("inline", "REPLY", "REPLIED", e, nil); r.CommentID != 102 {
		t.Fatal(r)
	}
	e.EventType = "issue_comment"
	e.Comment = &github.Comment{ID: 13, MentionsBot: true}
	if r := f.run("general", "REPLY", "REPLIED", e, nil); r.CommentID != 103 {
		t.Fatal(r)
	}
	if f.pushes.Load() != 0 {
		t.Fatal("human PR received push")
	}
}

func TestWorkerRevokedAfterPush(t *testing.T) {
	f := newWorkerFixture(t, "sha1")
	testgit.Git(t, f.git.Fork, "update-ref", "-d", forkRef)
	f.revokeAfterPush.Store(true)
	r := f.run("revoked", "CODE", "PUSHED", github.Event{IssueNumber: 7, ForkRepoID: 2}, nil)
	if r.Status != resultStatusFailed || f.pushes.Load() != 1 || f.writes != 0 {
		t.Fatal(r)
	}
}

func TestWorkerRejectedCreation(t *testing.T) {
	f := newWorkerFixture(t, "sha1")
	testgit.Git(t, f.git.Fork, "update-ref", "-d", forkRef)
	f.reject.Store(true)
	r := f.run("too-large", "CODE", "PUSHED", github.Event{IssueNumber: 7, ForkRepoID: 2}, nil)
	if r.Outcome != "BLOCKED" || r.PushedSHA != "" || f.pushes.Load() != 1 || f.prBody != "" || testgit.Git(t, f.git.Fork, "branch", "--list", "mylca/issue-7") != "" {
		t.Fatal(r)
	}
	repo, err := gitwork.New(f.root, f.access().GitBaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer repo.Close()
	target := github.TurnContext{Upstream: github.Repository{ID: 1, Owner: "outside", Name: "repo"}}
	if _, err := repo.Fetch(t.Context(), target, github.Event{RepoID: 1, PRNumber: 8}, false); err == nil {
		t.Fatal("gateway allowed a third owner")
	} else {
		f.clean([]byte(err.Error()))
	}
}

func TestWorkerGitRepair(t *testing.T) {
	f := newWorkerFixture(t, "sha1")
	f.prBody = "initial"
	e := github.Event{EventType: "workflow_run", Action: "completed", ForkRepoID: 2, IssueNumber: 7, PRNumber: 9,
		WorkflowRun: &github.WorkflowRun{HeadRepoID: 2, HeadSHA: f.head(), HeadBranch: "mylca/issue-7"},
		CIFailures:  []github.CIFailure{{Check: github.Check{Name: "build", AppID: 15368}, RunID: 20, JobID: 31}}}
	res := f.run("repair", "CODE", "PUSHED", e, nil)
	if !res.CIRepairRan || res.PRNumber != 9 || res.PushedSHA != f.head() || res.PushedSHA == e.WorkflowRun.HeadSHA {
		t.Fatal(res)
	}
	if len(f.reviewRequests) != 0 {
		t.Fatalf("CI repair requested review: %v", f.reviewRequests)
	}
	e.WorkflowRun.HeadSHA = res.PushedSHA
	blocked := f.run("no-fix", "CODE", "NO_CHANGES", e, nil)
	if !blocked.CIRepairRan || blocked.Outcome != "BLOCKED" || blocked.CommentID == 0 || f.pushes.Load() != 1 {
		t.Fatal(blocked)
	}
}

func TestWorkerPauseNotice(t *testing.T) {
	for _, closed := range []bool{false, true} {
		f := newWorkerFixture(t, "sha1")
		f.closed = closed
		turn := dispatch{TurnID: "notice", Mode: "NOTICE", DeadlineAt: time.Now().Add(time.Minute), Event: github.Event{
			DeliveryID: "pause", EventType: "ci", Action: "paused", RepoID: 1, RepoFullName: "org/renamed", IssueNumber: 7,
			PRNumber: 9, BaseRef: "main", ForkRepoID: 2,
		}}
		raw, err := canonicalDispatchBytes(turn)
		if err != nil {
			t.Fatal(err)
		}
		if err := writeFileAtomic(filepath.Join(f.root, turnsDirName, turn.TurnID, dispatchFileName), raw); err != nil {
			t.Fatal(err)
		}
		var res turnResult
		if err := json.Unmarshal(f.restart(turn), &res); err != nil {
			t.Fatal(err)
		}
		if closed {
			if res.Outcome != "SKIPPED" || f.writes != 0 {
				t.Fatal(res)
			}
		} else if res.Outcome != "NOTIFIED" || res.CommentID == 0 || f.writes != 1 || res.CIRepairRan || res.SelectedModel != "" {
			t.Fatal(res)
		}
	}
}
