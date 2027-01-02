package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/sprites"
	spritesdk "github.com/superfly/sprites-go/v2"
)

const (
	testRouter     = "my-router"
	testTemplate   = "template-z"
	testWorker     = "wk-7-4-g1"
	testBusy       = "wk-7-5-g1"
	testSecret     = "fixture-only-secret"
	binaryContents = "replacement binary fixture"
	testCatalog    = "default_model: fast\nmodels:\n  fast: {connector_provider: openai, upstream_model: fast}\n"
)

type flyFixture struct {
	t                                                    *testing.T
	env                                                  map[string]string
	files                                                map[string][]byte
	stopRouter, sweepingPaused                           bool
	inventoryReads                                       int
	installed, restored, registered, restarts, coldStops []string
	failProbeFor, failActivationFor                      string
	failInventory                                        bool
	failMint, emptyMint                                  string
	cancelMint                                           context.CancelFunc
	failCredentialActivation, credentialsVerified        bool
	failTokenLookup, failRevoke                          string
	revoked                                              []string
}

func localFile(t *testing.T, name, data string) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(file, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	return file
}

func newFixture(t *testing.T) (*updater, *flyFixture, *bytes.Buffer) {
	t.Helper()
	p := localFile(t, "binary", binaryContents)
	f := &flyFixture{t: t, env: map[string]string{
		"STATE_DB_PATH": "/custom/state.db", "KEEP_ME": testSecret, "GITHUB_WEBHOOK_SECRET": testSecret,
		"GITHUB_ORG_ID": "82", "GITHUB_BOT_LOGIN": "helper", "DEFAULT_MODEL": "fast",
		templateKey: testTemplate, checkpointKey: "v7",
	}, files: map[string][]byte{"/srv/custom/models.yaml": []byte(testCatalog)}}
	sweep := patchedEnv(f.env, map[string]string{checkpointKey: "v3", "FLY_MONTHLY_BUDGET_CENTS": "900"})
	delete(sweep, "GITHUB_WEBHOOK_SECRET")
	f.files[config.DefaultSweepConfigPath], _ = json.Marshal(sweep)
	out := &bytes.Buffer{}
	u := &updater{
		o:   options{router: testRouter, routerService: "receiver", workerService: "runner"},
		fly: flyTarget{f}, out: out,
		binaries: map[string]string{"glue-router/amd64": p, "worker-sidecar/amd64": p},
	}
	return u, f, out
}

func (f *flyFixture) requireRole(_ context.Context, sprite, role string) error {
	if (sprite == testRouter) != (role == "orchestrator") {
		f.t.Fatalf("unexpected role check on %s: %s", sprite, role)
	}
	return nil
}

func (f *flyFixture) service(_ context.Context, sprite, name, program string) (service, error) {
	if sprite == testRouter && (name != "receiver" || program != routerProgram) || sprite != testRouter && (name != "runner" || program != workerProgram) {
		f.t.Fatalf("unexpected service target %s/%s for %s", sprite, name, program)
	}
	cwd := "/srv"
	s := service{desired: "running", exposure: "authenticated", executable: "/opt/" + program, port: 9123,
		definition: spritesdk.ServiceDefinition{Process: &spritesdk.ServiceProcess{Cwd: &cwd}}}
	if sprite == testRouter {
		s.port, s.env = 8345, maps.Clone(f.env)
	} else {
		s.env = map[string]string{"WORKSPACE_DIR": "/custom/workspace", "MYLCA_MODELS": "custom/models.yaml", "MYLCA_PROMPTS": "custom/prompts"}
	}
	return s, nil
}

func (f *flyFixture) setEnv(_ context.Context, sprite, name string, _ service, env map[string]string) error {
	if sprite != testRouter || name != "receiver" || env["KEEP_ME"] != testSecret || env[templateKey] != testTemplate {
		f.t.Fatal("router update lost its target or untouched settings")
	}
	f.env = maps.Clone(env)
	f.registered = append(f.registered, f.env[checkpointKey])
	return nil
}

const (
	oldControlToken = "fixture-old-control"
	oldWorkerToken  = "fixture-old-worker"
	oldSweepToken   = "fixture-old-sweep"
	expiredToken    = "fixture-expired"
	oldControlID    = "root:old-control"
	oldWorkerID     = "root:old-worker"
	oldSweepID      = "root:old-sweep"
	newControlToken = "fixture-new-control"
	newWorkerToken  = "fixture-new-worker"
	newControlID    = "child-control-id"
	newWorkerID     = "child-worker-id"
)

func (f *flyFixture) mintToken(ctx context.Context, env string, params spritesdk.TokenCreateParams) (*spritesdk.CreatedToken, error) {
	if f.failTokenLookup != "" {
		f.t.Fatal("minted a replacement before identifying the deployed tokens")
	}
	actions, _ := params.Sprites.Get()
	ttl, _ := params.TTL.Get()
	prefix, _ := params.NamePrefix.Get()
	want := spritesdk.TokenSprites{"*": {spritesdk.TokenActionRead}}
	token := spritesdk.CreatedToken{ID: newWorkerID, Token: newWorkerToken}
	switch env {
	case sprites.ControlTokenEnv:
		want = spritesdk.TokenSprites{
			testRouter:   {spritesdk.TokenActionRead},
			testTemplate: {spritesdk.TokenActionRead, spritesdk.TokenActionFork},
			"*":          {spritesdk.TokenActionCreate},
		}
		token = spritesdk.CreatedToken{ID: newControlID, Token: newControlToken}
		if prefix != "" {
			f.t.Fatal("fork credential cannot have a Worker name restriction")
		}
	case sprites.WorkerReadTokenEnv:
		if prefix != "wk-" {
			f.t.Fatal("Worker credential must be restricted to the Worker prefix")
		}
		if f.cancelMint != nil {
			f.cancelMint()
			return nil, ctx.Err()
		}
	default:
		f.t.Fatalf("unexpected credential: %s", env)
	}
	if ttl != 30*24*3600 || !maps.EqualFunc(actions, want, slices.Equal[[]spritesdk.TokenAction]) {
		f.t.Fatalf("unexpected lifetime or scope for %s", env)
	}
	if env == f.failMint {
		return nil, fmt.Errorf("mint %s failed", env)
	}
	if env == f.emptyMint {
		token.Token = ""
	}
	return &token, nil
}

func (f *flyFixture) childTokenID(_ context.Context, token string) (string, error) {
	if token == f.failTokenLookup {
		return "", errors.New("cannot identify token")
	}
	switch token {
	case oldControlToken:
		return oldControlID, nil
	case oldWorkerToken:
		return oldWorkerID, nil
	case oldSweepToken:
		return oldSweepID, nil
	case expiredToken:
		return "", nil
	default:
		f.t.Fatal("looked up an unexpected credential")
		return "", nil
	}
}

func (f *flyFixture) revokeToken(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if id == oldControlID || id == oldWorkerID || id == oldSweepID {
		sweep := f.sweepConfig()
		if !f.credentialsVerified || sweep[sprites.ControlTokenEnv] != newControlToken || sweep[sprites.WorkerReadTokenEnv] != newWorkerToken {
			f.t.Fatal("revoked a deployed token before activating its replacements")
		}
	}
	f.revoked = append(f.revoked, id)
	if id == f.failRevoke {
		return fmt.Errorf("revoke %s failed", id)
	}
	return nil
}

func (f *flyFixture) serviceAction(_ context.Context, sprite, action, name string) error {
	if sprite != testRouter || name != "receiver" {
		f.t.Fatal("controlled the wrong service")
	}
	switch action {
	case "restart":
		f.restarts = append(f.restarts, sprite)
	case "stop":
		if !f.sweepingPaused {
			f.t.Fatal("router stopped before pausing sweeps")
		}
		f.stopRouter = true
	case "start":
		f.stopRouter = false
	}
	return nil
}

func (*flyFixture) start(context.Context, string) error { return nil }
func (f *flyFixture) coldStop(_ context.Context, sprite string) error {
	f.coldStops = append(f.coldStops, sprite)
	return nil
}
func (f *flyFixture) checkpoint(_ context.Context, sprite, _ string) (string, error) {
	if sprite != testTemplate || !slices.Contains(f.coldStops, testTemplate) {
		f.t.Fatal("checkpoint taken before Worker cold boot")
	}
	return "v8", nil
}
func (*flyFixture) sweepers(context.Context, string) ([]string, error) {
	return []string{"sweep-a"}, nil
}
func (f *flyFixture) setSweeper(_ context.Context, sprite, name string, enabled bool) error {
	if sprite != testRouter || name != "sweep-a" || f.stopRouter {
		f.t.Fatal("incorrect automation maintenance order or target")
	}
	f.sweepingPaused = !enabled
	return nil
}

func (f *flyFixture) exec(_ context.Context, sprite string, input io.Reader, args ...string) ([]byte, error) {
	switch args[0] {
	case "uname":
		return []byte("x86_64\n"), nil
	case "rm":
		delete(f.files, args[len(args)-1])
	case "sudo", "/bin/sh":
		if slices.Contains(args, writeConfigFile) {
			data, err := io.ReadAll(input)
			if err != nil || args[len(args)-1] != fmt.Sprintf("%x", sha256.Sum256(data)) {
				f.t.Fatal("wrong configuration stream or checksum")
			}
			file := args[len(args)-3]
			if file == config.DefaultSweepConfigPath && (args[len(args)-2] != "0600" || bytes.Contains(data, []byte("GITHUB_WEBHOOK_SECRET"))) {
				f.t.Fatal("sweeper config file is not private or contains a webhook secret")
			}
			f.files[file] = data
			break
		}
		if slices.Contains(args, readConfigFile) {
			if data, ok := f.files[args[len(args)-1]]; ok {
				return data, nil
			}
			return nil, &spritesdk.ExitError{Code: 44}
		}
		if args[0] == "/bin/sh" {
			for _, arg := range args[4:] {
				key, digest, ok := strings.Cut(arg, "=")
				if key != sprites.ControlTokenEnv && key != sprites.WorkerReadTokenEnv {
					continue
				}
				want := fmt.Sprintf("%x", sha256.Sum256([]byte(key+"="+f.env[key]+"\x00")))
				if !ok || digest != want {
					f.t.Fatal("process verification did not use the expected credential digest")
				}
			}
			if f.env[sprites.ControlTokenEnv] == newControlToken {
				if f.failCredentialActivation {
					return nil, &spritesdk.ExitError{Code: 1}
				}
				f.credentialsVerified = true
			}
			break
		}
		if slices.Contains(args, "mv") {
			f.restored = append(f.restored, sprite)
			break
		}
		if sprite == testBusy || sprite == testWorker && !f.stopRouter || input == nil {
			f.t.Fatal("unsafe executable replacement")
		}
		got, err := io.ReadAll(input)
		if err != nil || string(got) != binaryContents || args[len(args)-1] != fmt.Sprintf("%x", sha256.Sum256(got)) {
			f.t.Fatal("incorrect executable stream or checksum")
		}
		f.installed = append(f.installed, sprite)
	case "curl":
		if sprite == f.failProbeFor && !slices.Contains(f.restored, sprite) || f.failActivationFor != "" && sprite == testRouter && f.env[checkpointKey] == f.failActivationFor {
			return nil, errors.New("failed health probe")
		}
		if strings.HasSuffix(args[len(args)-1], "/ready") {
			return []byte("200"), nil
		}
		return []byte("204"), nil
	case "sqlite3":
		f.inventoryReads++
		if !slices.Contains(args, "-readonly") || !slices.Contains(args, "/custom/state.db") {
			f.t.Fatal("inventory must be read-only and use installed path")
		}
		if f.stopRouter && f.failInventory {
			return nil, errors.New("inventory unavailable")
		}
		busy := 0
		if f.stopRouter {
			busy = 1
		}
		return fmt.Appendf(nil, "{\"name\":%q,\"busy\":0}\n{\"name\":%q,\"busy\":%d}\n", testWorker, testBusy, busy), nil
	case "/bin/bash":
		if sprite != testTemplate || args[len(args)-1] != "/custom/workspace" {
			f.t.Fatal("audited wrong workspace")
		}
	default:
		f.t.Fatalf("unexpected exec program: %q", args[0])
	}
	return nil, nil
}

func (f *flyFixture) sweepConfig() map[string]string {
	f.t.Helper()
	var sweep map[string]string
	if err := json.Unmarshal(f.files[config.DefaultSweepConfigPath], &sweep); err != nil {
		f.t.Fatal(err)
	}
	return sweep
}

func TestOrchestratorUpdate(t *testing.T) {
	u, f, _ := newFixture(t)
	if err := u.update(t.Context(), "orchestrator"); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(f.installed, []string{testRouter}) || !slices.Equal(f.restarts, []string{testRouter}) || len(f.registered) != 0 {
		t.Fatal("unexpected router rollout")
	}
}

func TestOrchestratorRestoresOnProbeFailure(t *testing.T) {
	u, f, _ := newFixture(t)
	f.failProbeFor = testRouter
	if err := u.update(t.Context(), "orchestrator"); err == nil || !strings.Contains(err.Error(), "previous executable restored") || !slices.Equal(f.restored, []string{testRouter}) {
		t.Fatalf("orchestrator update did not roll back: %v", err)
	}
}

func TestWorkerUpdate(t *testing.T) {
	for _, existing := range []bool{false, true} {
		t.Run(fmt.Sprint(existing), func(t *testing.T) {
			u, f, out := newFixture(t)
			u.o.upgradeExisting = existing
			if err := u.update(t.Context(), "worker"); err != nil {
				t.Fatal(err)
			}
			want := []string{testTemplate}
			if existing {
				want = append(want, testWorker)
				if f.inventoryReads != 2 || !strings.Contains(out.String(), "Skipped "+testBusy+": busy") {
					t.Fatalf("running Worker not protected: %s", out)
				}
			} else if f.inventoryReads != 0 {
				t.Fatal("template-only update read the live Worker inventory")
			}
			if !slices.Equal(f.installed, want) || !slices.Equal(f.registered, []string{"v8"}) || f.stopRouter || f.sweepingPaused {
				t.Fatal("unexpected Worker rollout")
			}
			sweep := f.sweepConfig()
			if sweep[checkpointKey] != "v8" || sweep["FLY_MONTHLY_BUDGET_CENTS"] != "900" {
				t.Fatal("sweeper checkpoint not updated or unrelated setting lost")
			}
		})
	}
}

func TestWorkerUpdateRestoresConfigsOnActivationFailure(t *testing.T) {
	u, f, _ := newFixture(t)
	before := bytes.Clone(f.files[config.DefaultSweepConfigPath])
	f.failActivationFor = "v8"
	if err := u.update(t.Context(), "worker"); err == nil || !strings.Contains(err.Error(), "restored prior") ||
		!slices.Equal(f.registered, []string{"v8", "v7"}) || !bytes.Equal(before, f.files[config.DefaultSweepConfigPath]) {
		t.Fatalf("checkpoint activation did not roll back both configurations: %v", err)
	}
}

func TestWorkerMaintenanceRestartsRouterAfterFailure(t *testing.T) {
	u, f, _ := newFixture(t)
	u.o.upgradeExisting, f.failInventory = true, true
	if err := u.update(t.Context(), "worker"); err == nil || !strings.Contains(err.Error(), "inventory unavailable") || f.stopRouter || f.sweepingPaused || f.env[checkpointKey] != "v8" || !slices.Equal(f.installed, []string{testTemplate}) {
		t.Fatalf("maintenance cleanup failed: %v", err)
	}
}

func TestWorkerCatalogUpdate(t *testing.T) {
	for _, invalid := range []bool{false, true} {
		t.Run(fmt.Sprint(invalid), func(t *testing.T) {
			u, f, _ := newFixture(t)
			data := strings.ReplaceAll(testCatalog, "upstream_model: fast", "upstream_model: new-fast")
			if invalid {
				data = strings.ReplaceAll(data, "fast", "slow")
			}
			u.o.models = localFile(t, "models.yaml", data)
			err := u.update(t.Context(), "worker-config")
			if invalid {
				if err == nil || f.env[checkpointKey] != "v7" || string(f.files["/srv/custom/models.yaml"]) != testCatalog {
					t.Fatal("activated catalog without live default alias")
				}
				return
			}
			if err != nil || len(f.installed) != 0 || string(f.files["/srv/custom/models.yaml"]) != data || f.sweepConfig()[checkpointKey] != "v8" {
				t.Fatalf("catalog-only update failed: %v", err)
			}
		})
	}
}

func TestWorkerPromptsUpdate(t *testing.T) {
	u, f, _ := newFixture(t)
	u.o.prompts = t.TempDir()
	for _, name := range config.PromptFilenames() {
		f.files["/srv/custom/prompts/"+name] = []byte("old")
		if err := os.WriteFile(filepath.Join(u.o.prompts, name), []byte("updated {{.IssueNumber}}"), 0644); err != nil {
			t.Fatal(err)
		}
	}
	if err := u.update(t.Context(), "worker-config"); err != nil {
		t.Fatal(err)
	}
	for _, name := range config.PromptFilenames() {
		if string(f.files["/srv/custom/prompts/"+name]) != "updated {{.IssueNumber}}" {
			t.Fatalf("prompt %s was not updated", name)
		}
	}
	if len(f.installed) != 0 || f.env[checkpointKey] != "v8" || string(f.files["/srv/custom/models.yaml"]) != testCatalog {
		t.Fatal("prompt-only update modified other Worker assets")
	}
}

func TestOrchestratorConfig(t *testing.T) {
	u, f, _ := newFixture(t)
	u.o.tuning = map[string]string{"TURN_TIMEOUT": "35m", "MAX_CONCURRENT_WORKERS": "4"}
	if err := u.update(t.Context(), "orchestrator-config"); err != nil {
		t.Fatal(err)
	}
	sweep := f.sweepConfig()
	if len(f.installed) != 0 || sweep[checkpointKey] != "v7" || sweep["TURN_TIMEOUT"] != "35m" || sweep["MAX_CONCURRENT_WORKERS"] != "4" || f.env["TURN_TIMEOUT"] != "35m" || f.env["MAX_CONCURRENT_WORKERS"] != "4" {
		t.Fatal("runtime tuning did not update both configs without replacing binaries")
	}
	u.o.tuning["MAX_CONCURRENT_WORKERS"] = "0"
	if err := u.update(t.Context(), "orchestrator-config"); err == nil || f.env["MAX_CONCURRENT_WORKERS"] != "4" {
		t.Fatal("accepted invalid Worker concurrency")
	}
}

func TestOrchestratorConfigCreatesMissingSweepFile(t *testing.T) {
	u, f, _ := newFixture(t)
	delete(f.files, config.DefaultSweepConfigPath)
	f.files["/srv/custom/models.yaml"] = []byte(testCatalog + "  careful: {connector_provider: openai, upstream_model: careful}\n")
	u.o.tuning = map[string]string{"DEFAULT_MODEL": "careful"}
	if err := u.update(t.Context(), "orchestrator-config"); err != nil {
		t.Fatal(err)
	}
	sweep := f.sweepConfig()
	if sweep["DEFAULT_MODEL"] != "careful" || sweep[checkpointKey] != "v7" ||
		sweep["GITHUB_WEBHOOK_SECRET"] != "" || f.env["GITHUB_WEBHOOK_SECRET"] != testSecret {
		t.Fatal("missing sweeper config was not recreated safely from the router")
	}
}

func TestRotateCredentials(t *testing.T) {
	for _, scenario := range []struct {
		name, wantError, failMint, emptyMint, failRevoke string
		failLookup, sweepReadToken                       string
		failActivation, cancelMint, activated            bool
		wantRevoked                                      []string
	}{
		{name: "shared tokens revoked once", activated: true, wantRevoked: []string{oldControlID, oldWorkerID}},
		{name: "distinct sweeper token revoked too", sweepReadToken: oldSweepToken, activated: true, wantRevoked: []string{oldControlID, oldWorkerID, oldSweepID}},
		{name: "expired sweeper token skipped", sweepReadToken: expiredToken, activated: true, wantRevoked: []string{oldControlID, oldWorkerID}},
		{name: "lookup fails", wantError: "cannot identify token", failLookup: oldWorkerToken},
		{name: "old revocation fails after activation", activated: true, wantError: "replacement credentials are active; manual revocation required", failRevoke: oldControlID, wantRevoked: []string{oldControlID, oldWorkerID}},
		{name: "first mint fails", wantError: "mint " + sprites.ControlTokenEnv + " failed", failMint: sprites.ControlTokenEnv},
		{name: "second mint fails", wantError: "mint " + sprites.WorkerReadTokenEnv + " failed", failMint: sprites.WorkerReadTokenEnv, wantRevoked: []string{newControlID}},
		{name: "second mint returns an ID but no secret", wantError: "Fly returned an empty value", emptyMint: sprites.WorkerReadTokenEnv, wantRevoked: []string{newControlID, newWorkerID}},
		{name: "second mint canceled", wantError: "context canceled", cancelMint: true, wantRevoked: []string{newControlID}},
		{name: "activation fails", wantError: "restored prior router and sweeper settings", failActivation: true, wantRevoked: []string{newControlID, newWorkerID}},
		{name: "revoking control fails", wantError: "restored prior router and sweeper settings", failActivation: true, failRevoke: newControlID, wantRevoked: []string{newControlID, newWorkerID}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			u, f, out := newFixture(t)
			f.failMint, f.emptyMint, f.failRevoke = scenario.failMint, scenario.emptyMint, scenario.failRevoke
			f.failCredentialActivation, f.failTokenLookup = scenario.failActivation, scenario.failLookup
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if scenario.cancelMint {
				f.cancelMint = cancel
			}
			f.env[sprites.ControlTokenEnv], f.env[sprites.WorkerReadTokenEnv] = oldControlToken, oldWorkerToken
			sweep := f.sweepConfig()
			sweep[sprites.ControlTokenEnv], sweep[sprites.WorkerReadTokenEnv] = oldControlToken, oldWorkerToken
			if scenario.sweepReadToken != "" {
				sweep[sprites.WorkerReadTokenEnv] = scenario.sweepReadToken
			}
			previousSweep, _ := json.Marshal(sweep)
			f.files[config.DefaultSweepConfigPath] = previousSweep
			previousEnv := maps.Clone(f.env)

			err := u.update(ctx, "credentials")
			if !slices.Equal(f.revoked, scenario.wantRevoked) {
				t.Fatalf("revoked %v, want %v", f.revoked, scenario.wantRevoked)
			}
			for _, token := range []string{oldControlToken, oldWorkerToken, oldSweepToken, expiredToken, newControlToken, newWorkerToken} {
				if strings.Contains(out.String(), token) || err != nil && strings.Contains(err.Error(), token) {
					t.Fatal("credential disclosed in output")
				}
			}
			if scenario.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), scenario.wantError) {
					t.Fatalf("wanted %q, got %v", scenario.wantError, err)
				}
				if scenario.failRevoke != "" && !strings.Contains(err.Error(), "revoke "+scenario.failRevoke+" failed") {
					t.Fatalf("missing revocation failure: %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			} else if !strings.Contains(out.String(), "superseded tokens") {
				t.Fatal("rotation did not report revocation")
			}
			if !scenario.activated {
				if !maps.Equal(f.env, previousEnv) || !bytes.Equal(f.files[config.DefaultSweepConfigPath], previousSweep) {
					t.Fatal("rotation changed deployed configuration before activation succeeded")
				}
				return
			}
			patch := map[string]string{sprites.ControlTokenEnv: newControlToken, sprites.WorkerReadTokenEnv: newWorkerToken}
			sweep[checkpointKey] = "v7"
			if !maps.Equal(f.env, patchedEnv(previousEnv, patch)) ||
				!maps.Equal(f.sweepConfig(), patchedEnv(sweep, patch)) || len(f.installed) != 0 {
				t.Fatal("rotation did not replace just the credentials and align the sweeper checkpoint")
			}
		})
	}
}

func TestUpdateWithoutValidWorkerCheckpoint(t *testing.T) {
	for _, checkpoint := range []struct{ name, value string }{{"missing", ""}, {"invalid", "not/a/checkpoint"}} {
		t.Run(checkpoint.name, func(t *testing.T) {
			for _, mode := range []string{"credentials", "worker", "worker-config"} {
				t.Run(mode, func(t *testing.T) {
					u, f, _ := newFixture(t)
					if checkpoint.value == "" {
						delete(f.env, checkpointKey)
					} else {
						f.env[checkpointKey] = checkpoint.value
					}
					if mode == "worker-config" {
						u.o.models = localFile(t, "models.yaml", testCatalog)
					}
					err := u.update(t.Context(), mode)
					if mode != "credentials" {
						if err == nil || !strings.Contains(err.Error(), "valid Worker template checkpoint") ||
							len(f.installed) != 0 || len(f.coldStops) != 0 {
							t.Fatalf("Worker update did not reject the checkpoint before modifying the template: %v", err)
						}
						return
					}
					if err != nil {
						t.Fatal(err)
					}
					sweep := f.sweepConfig()
					if f.env[sprites.ControlTokenEnv] != newControlToken || f.env[sprites.WorkerReadTokenEnv] != newWorkerToken ||
						sweep[sprites.ControlTokenEnv] != newControlToken || sweep[sprites.WorkerReadTokenEnv] != newWorkerToken {
						t.Fatal("rotation did not activate both credentials in both configurations")
					}
					if value, present := f.env[checkpointKey]; value != checkpoint.value || present != (checkpoint.value != "") {
						t.Fatal("rotation changed the router checkpoint")
					}
				})
			}
		})
	}
}

func TestUpdateCLI(t *testing.T) {
	t.Setenv("MYLCA_ORG", "")
	for _, args := range [][]string{
		{"worker"},
		{"orchestrator", "--org", "-other"},
		{"orchestrator", "--org", "other", "--upgrade-existing"},
		{"worker", "--org", "other", "--timeout", "0s"},
		{"worker-config", "--org", "other"},
		{"orchestrator-config", "--org", "other"},
		{"credentials"},
		{"credentials", "--org", "other", "--binary", "router"},
	} {
		if _, _, err := parseUpdate(args, io.Discard); err == nil {
			t.Fatalf("accepted invalid arguments: %v", args)
		}
	}
	mode, o, err := parseUpdate([]string{"credentials", "--org", "other", "--orchestrator", testRouter, "--router-service", "receiver", "--template", testTemplate}, io.Discard)
	if err != nil || mode != "credentials" || o.org != "other" || o.router != testRouter || o.routerService != "receiver" || o.template != testTemplate {
		t.Fatalf("could not target rotation: %v", err)
	}
	if _, _, err := parseUpdate([]string{"worker", "--help"}, io.Discard); !errors.Is(err, flag.ErrHelp) {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"--help"}, {"credentials", "--help"}} {
		var help bytes.Buffer
		if _, _, err := parseUpdate(args, &help); !errors.Is(err, flag.ErrHelp) ||
			!strings.Contains(help.String(), "Revokes the superseded Sprites child tokens") {
			t.Fatalf("help for %v omitted revocation behavior: %v\n%s", args, err, &help)
		}
	}
	t.Setenv("FLY_API_TOKEN", " ")
	t.Setenv("FLY_ACCESS_TOKEN", "not-the-required-variable")
	var diagnostic bytes.Buffer
	if err := runUpdate(t.Context(), []string{"orchestrator", "--org", "other"}, io.Discard, &diagnostic); err == nil || !strings.Contains(diagnostic.String(), "export FLY_API_TOKEN=") || !strings.Contains(diagnostic.String(), "--org other") {
		t.Fatalf("missing token did not fail with setup instructions: %v, %s", err, &diagnostic)
	}
}
