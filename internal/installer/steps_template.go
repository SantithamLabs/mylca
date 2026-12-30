package installer

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	spritesdk "github.com/superfly/sprites-go/v2"
)

// SpriteExecFunc executes a shell command on a named Sprite and streams output
// lines to logLine. Production uses sprites-go/v2 Exec.Command; tests can inject
// a deterministic fake.
type SpriteExecFunc func(ctx context.Context, sc *spritesdk.Client, spriteName, script string, logLine func(string)) error

func defaultSpriteExec(ctx context.Context, sc *spritesdk.Client, spriteName, script string, logLine func(string)) error {
	cmd := sc.Sprites.Exec.Command(spriteName, "/bin/bash", "-lc", script)
	pr, pw := io.Pipe()
	cmd.Stdout = pw
	cmd.Stderr = pw

	scanDone := make(chan struct{})
	go func() {
		defer close(scanDone)
		defer pr.Close()
		scanner := bufio.NewScanner(pr)
		scanner.Buffer(nil, 4<<20)
		for scanner.Scan() {
			if logLine != nil {
				logLine(scanner.Text())
			}
		}
	}()

	err := cmd.RunStreaming(ctx)
	_ = pw.Close()
	<-scanDone
	return err
}

func callbackURL(orchestrator string) string {
	return "http://callback--" + orchestrator + ".sprite.internal"
}

// WorkerTemplateEnv returns the non-secret environment variables configured for
// the Worker template's private sidecar service.
func WorkerTemplateEnv(cfg ValidatedConfig, apiConnID, gitConnID string) map[string]string {
	return map[string]string{
		"GITHUB_BOT_LOGIN":        cfg.Router.GitHubBotLogin,
		"GITHUB_ORG_ID":           strconv.FormatInt(cfg.Router.GitHubOrgID, 10),
		"GITHUB_API_CONNECTOR_ID": apiConnID,
		"GITHUB_GIT_CONNECTOR_ID": gitConnID,
		"LEASE_TTL":               cfg.Router.LeaseTTL.String(),
		"LEASE_RENEW_EVERY":       cfg.Router.LeaseRenewEvery.String(),
		"MYLCA_MODELS":            "/etc/mylca/models.yaml",
		"MYLCA_PROMPTS":           "/etc/mylca/prompts",
		"MYLCA_AGENT_SERVER":      "/opt/mylca/agent/bin/agent-server",
		"CALLBACK_URL":            callbackURL(cfg.Raw.OrchestratorSpriteName),
		"PATH":                    workerPath,
		"NIX_REMOTE":              "daemon",
		"SSL_CERT_FILE":           "/etc/ssl/certs/ca-certificates.crt",
		"NIX_SSL_CERT_FILE":       "/etc/ssl/certs/ca-certificates.crt",
	}
}

const workerPath = "/opt/mylca/tools/bin:/nix/var/nix/profiles/default/bin:/usr/local/bin:/usr/bin:/bin"
const nixpkgsRev = "5845f98838c97f955775009bea141c8e442b692c"

const templateNixInstallScript = `set -euo pipefail
if ! test -x /nix/var/nix/profiles/default/bin/nix; then
  installer=$(mktemp)
  trap 'rm -f "$installer"' EXIT
  curl -fsSL "https://github.com/DeterminateSystems/nix-installer/releases/download/v3.25.0/nix-installer-$(uname -m)-linux" -o "$installer"
  chmod +x "$installer"
  sudo "$installer" install linux --no-confirm --init none --prefer-upstream-nix
fi
sudo install -d -o "$(id -un)" /opt/mylca /workspace /workspace/project
sudo mkdir -p /etc/nix
sudo tee /etc/nix/nix.conf >/dev/null <<'EOF'
experimental-features = nix-command flakes
sandbox = true
sandbox-fallback = false
ssl-cert-file = /etc/ssl/certs/ca-certificates.crt
EOF
test -s /etc/ssl/certs/ca-certificates.crt
test -x /usr/local/bin/worker-sidecar
for prompt in code output reply review shared; do test -s "/etc/mylca/prompts/$prompt.md"; done
`

const workerShell = `set -euo pipefail
export PATH=` + workerPath + `
export NIX_REMOTE=daemon NIX_SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt
`

const templateToolsScript = workerShell + `
for i in {1..30}; do
  nix store ping --store daemon && break
  sleep 1
done
nix store ping --store daemon
nix build --impure --out-link /opt/mylca/tools --expr '
  let pkgs = import (builtins.fetchTarball "https://github.com/NixOS/nixpkgs/archive/` + nixpkgsRev + `.tar.gz") {};
  in pkgs.buildEnv { name = "worker-tools"; paths = with pkgs; [
    devenv direnv cachix git python313 uv iproute2
  ]; }'
for tool in nix devenv direnv cachix git python3 uv; do "$tool" --version; done
uv venv --clear --python "$(command -v python3)" /opt/mylca/agent
uv pip install --python /opt/mylca/agent/bin/python openhands-agent-server==1.73.1 openhands-sdk==1.73.1 openhands-tools==1.73.1
/opt/mylca/agent/bin/agent-server --help >/dev/null
`

const templateWarmShellScript = workerShell + `
mkdir -p /opt/mylca/baseline
cd /opt/mylca/baseline
cat >devenv.yaml <<'EOF'
inputs:
  nixpkgs:
    url: github:NixOS/nixpkgs/` + nixpkgsRev + `
EOF
cat >devenv.nix <<'EOF'
{ pkgs, ... }: { packages = with pkgs; [ git jq gnumake ]; }
EOF
devenv shell -- bash -ec 'git --version; jq --version; make --version'
`

const templateAuditScript = `set -euo pipefail
echo "running pre-checkpoint secret and workspace audit..."
curl --retry 60 --retry-connrefused --retry-delay 1 -fsS http://127.0.0.1:8000/ready >/dev/null
# The sidecar claims the checkout on first dispatch; an unowned directory
# (even an empty one left by bootstrap) blocks that claim.
if [ -e /workspace/.project-turn ] || [ -L /workspace/.project-turn ]; then
  echo "AUDIT FAILED: template has a checkout owner" >&2
  exit 1
fi
if [ -e /workspace/project ] || [ -L /workspace/project ]; then
  rmdir -- /workspace/project || {
    echo "AUDIT FAILED: /workspace/project is not an empty directory" >&2
    exit 1
  }
fi
for secret_var in GITHUB_TOKEN GH_TOKEN GITHUB_PAT FLY_API_TOKEN SPRITES_API_TOKEN SPRITES_WORKER_READ_TOKEN OPENAI_API_KEY GEMINI_API_KEY OPENROUTER_API_KEY OR_API_KEY; do
  if [ -n "${!secret_var:-}" ]; then
    echo "AUDIT FAILED: secret environment variable $secret_var is set" >&2
    exit 1
  fi
done
if [ -f /root/.git-credentials ] || [ -f /home/sprite/.git-credentials ]; then
  echo "AUDIT FAILED: .git-credentials found in template" >&2
  exit 1
fi
echo "audit passed: template contains no runtime credentials or project data"
`

func provisionTemplateStep(execFn SpriteExecFunc) StepSpec {
	if execFn == nil {
		execFn = defaultSpriteExec
	}
	return StepSpec{
		ID:          "provision-template",
		Title:       "Provision and checkpoint Nix Worker template",
		Description: "Create/update worker-template on sprites_2, install Nix/devenv/OpenHands, audit secrets and create a checkpoint.",
		DependsOn:   []string{"provision-connectors"},
		Run: func(ctx context.Context, rs *RunState) error {
			if rs.Fly == nil {
				return ErrUnauthenticated
			}
			cfg := rs.Config
			tmplName := cfg.Raw.WorkerTemplateName
			sc := rs.Fly.SpritesForOrg(cfg.Raw.FlyOrg)
			artifacts := rs.Artifacts()

			autoIdleWarm := spritesdk.AutoIdleModeWarm
			autoIdle := spritesdk.AutoIdle{AutoIdleMode: &autoIdleWarm}

			// 1. Create or locate worker-template on sprites_2.
			existing, err := sc.Sprites.Get(ctx, tmplName)
			if err != nil {
				if !errors.Is(err, spritesdk.ErrNotFound) {
					return fmt.Errorf("inspect worker template %s: %w", tmplName, err)
				}
				rs.Logf("creating worker template Sprite %q (role=worker, auto_idle=%dms)", tmplName, cfg.Router.IdleTimeoutMS)
				created, cErr := sc.Sprites.Create(ctx, spritesdk.SpriteCreateParams{
					Name:   tmplName,
					Labels: spritesdk.Some([]string{"role=worker"}),
					Start:  spritesdk.Some(true),
					Config: spritesdk.SpriteConfigParams{
						AutoIdle:      autoIdle,
						IdleTimeoutMs: spritesdk.Some(cfg.Router.IdleTimeoutMS),
					},
				})
				if cErr != nil {
					return fmt.Errorf("create worker template %s: %w", tmplName, cErr)
				}
				existing = created
			} else {
				if existing.Backend != "" && existing.Backend != spritesdk.SpriteBackendSprites2 {
					return fmt.Errorf("worker template %q runs on %q; sprites_2 is required", tmplName, existing.Backend)
				}
				rs.Logf("updating existing sprites_2 worker template %q", tmplName)
				if _, uErr := sc.Sprites.Update(ctx, tmplName, spritesdk.SpriteUpdateParams{
					Labels: spritesdk.Some([]string{"role=worker"}),
					Config: spritesdk.SpriteConfigParams{
						AutoIdle:      autoIdle,
						IdleTimeoutMs: spritesdk.Some(cfg.Router.IdleTimeoutMS),
					},
				}); uErr != nil {
					return fmt.Errorf("update worker template %s: %w", tmplName, uErr)
				}
			}
			if existing.Backend != "" && existing.Backend != spritesdk.SpriteBackendSprites2 {
				return fmt.Errorf("worker template %q runs on %q; sprites_2 is required", tmplName, existing.Backend)
			}

			// Ensure host egress rules remain empty.
			if _, err := sc.Sprites.NetworkPolicy.Set(ctx, tmplName, spritesdk.NetworkPolicySetParams{
				Rules: []spritesdk.NetworkRuleParams{},
			}); err != nil {
				return fmt.Errorf("clear worker template egress rules: %w", err)
			}
			rs.Logf("verified sprites_2 backend, role=worker label, auto_idle=%dms and empty egress rules", cfg.Router.IdleTimeoutMS)

			// 2. Upload models.yaml, prompts and worker-sidecar.
			if _, err := sc.Sprites.Files.Write(ctx, tmplName, spritesdk.FileWriteParams{
				Path:         "/etc/mylca/models.yaml",
				Mode:         spritesdk.Some("0644"),
				MkdirParents: spritesdk.Some(true),
			}, bytes.NewReader(cfg.ModelsYAML)); err != nil {
				return fmt.Errorf("upload models.yaml to %s: %w", tmplName, err)
			}
			rs.Logf("uploaded /etc/mylca/models.yaml (%d bytes)", len(cfg.ModelsYAML))

			for _, name := range []string{"code.md", "output.md", "reply.md", "review.md", "shared.md"} {
				data, err := os.ReadFile(filepath.Join(cfg.Raw.PromptsDir, name))
				if err != nil {
					return fmt.Errorf("read prompt %s: %w", name, err)
				}
				if len(bytes.TrimSpace(data)) == 0 {
					return fmt.Errorf("empty prompt %s", name)
				}
				if _, err := sc.Sprites.Files.Write(ctx, tmplName, spritesdk.FileWriteParams{
					Path:         "/etc/mylca/prompts/" + name,
					Mode:         spritesdk.Some("0644"),
					MkdirParents: spritesdk.Some(true),
				}, bytes.NewReader(data)); err != nil {
					return fmt.Errorf("upload prompt %s: %w", name, err)
				}
			}
			if err := uploadBinary(ctx, sc, tmplName, "worker-sidecar", cfg.Raw.WorkerSidecarBinaryPath, execFn, buildLinux); err != nil {
				return err
			}

			// 3. Install Nix sandbox + toolchain and warm baseline devenv shell.
			logLine := func(line string) { rs.Logf("%s", line) }
			rs.Logf("configuring Nix sandbox, CA trust and toolchain on %s", tmplName)
			if err := execFn(ctx, sc, tmplName, templateNixInstallScript, logLine); err != nil {
				return fmt.Errorf("install Nix/devenv toolchain on %s: %w", tmplName, err)
			}
			daemon, err := sc.Sprites.Services.Set(ctx, tmplName, "nix-daemon", spritesdk.ServiceDefinitionParams{
				DesiredState: spritesdk.ServiceDesiredStateRunning,
				Restart:      spritesdk.ServiceRestartAlways,
				Process: spritesdk.Some(spritesdk.ServiceProcessParams{
					Argv: spritesdk.Some([]string{"sudo", "unshare", "--mount", "--pid", "--fork", "--mount-proc",
						"env", "NIX_SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt", "/nix/var/nix/profiles/default/bin/nix-daemon"}),
				}),
			})
			if err != nil {
				return fmt.Errorf("configure Nix daemon: %w", err)
			}
			if err := drainStream(daemon); err != nil {
				return fmt.Errorf("start Nix daemon: %w", err)
			}
			if err := execFn(ctx, sc, tmplName, templateToolsScript, logLine); err != nil {
				return fmt.Errorf("install Worker tools: %w", err)
			}
			rs.Logf("warming baseline devenv shell on %s", tmplName)
			if err := execFn(ctx, sc, tmplName, templateWarmShellScript, logLine); err != nil {
				return fmt.Errorf("warm devenv shell on %s: %w", tmplName, err)
			}

			// 4. Configure private sidecar service (:8001) with non-secret Worker env.
			workerEnv := WorkerTemplateEnv(cfg, artifacts.GitHubAPIConnectorID, artifacts.GitHubGitConnectorID)
			svcStream, err := sc.Sprites.Services.Set(ctx, tmplName, "sidecar", spritesdk.ServiceDefinitionParams{
				Description:  spritesdk.Some("Private mylca Worker sidecar API (port 8001); Agent Server binds 127.0.0.1:8000"),
				DesiredState: spritesdk.ServiceDesiredStateRunning,
				Restart:      spritesdk.ServiceRestartAlways,
				Endpoint: spritesdk.Some(spritesdk.ServiceEndpointParams{
					Port:     spritesdk.Some[int64](8001),
					Protocol: spritesdk.ServiceProtocolHTTP,
				}),
				Process: spritesdk.Some(spritesdk.ServiceProcessParams{
					Argv: spritesdk.Some([]string{"/usr/local/bin/worker-sidecar"}),
					Cwd:  spritesdk.Some("/workspace"),
					Env:  spritesdk.Some(workerEnv),
				}),
			})
			if err != nil {
				return fmt.Errorf("configure Worker sidecar service: %w", err)
			}
			if err := drainStream(svcStream); err != nil {
				return fmt.Errorf("stream Worker sidecar service config: %w", err)
			}
			rs.Logf("configured private service 'sidecar' (:8001) with non-secret environment")

			// 5. Run pre-checkpoint secret/workspace audit (must pass before checkpointing).
			if err := execFn(ctx, sc, tmplName, templateAuditScript, logLine); err != nil {
				return fmt.Errorf("pre-checkpoint audit failed on %s (checkpoint aborted): %w", tmplName, err)
			}

			// 6. Let Sprites assign the next checkpoint ID so a fresh install run
			// can update a template left by an earlier attempt.
			ckptStream, err := sc.Sprites.Checkpoints.Create(ctx, tmplName, spritesdk.CheckpointCreateParams{
				Comment: spritesdk.Some("mylca Nix/devenv Worker template checkpoint"),
			})
			if err != nil {
				return fmt.Errorf("create checkpoint on %s: %w", tmplName, err)
			}
			ckptID, err := consumeCheckpointStream(ckptStream, logLine)
			if err != nil {
				return fmt.Errorf("read checkpoint stream on %s: %w", tmplName, err)
			}
			if ckptID == "" {
				return fmt.Errorf("checkpoint on %s did not return an ID", tmplName)
			}
			rs.UpdateArtifacts(func(a *RunArtifacts) {
				a.CheckpointID = ckptID
			})
			rs.Logf("created checkpoint %q on %s", ckptID, tmplName)

			// 7. Leave worker-template stopped.
			stopStream, err := sc.Sprites.Stop(ctx, tmplName, spritesdk.SpriteStopParams{
				Cold: spritesdk.Some(true),
			})
			if err != nil {
				return fmt.Errorf("stop worker template %s: %w", tmplName, err)
			}
			if err := drainStream(stopStream); err != nil {
				return fmt.Errorf("stream stop for %s: %w", tmplName, err)
			}
			rs.Logf("stopped worker template %q", tmplName)
			return nil
		},
	}
}

func drainStream[T any](st *spritesdk.Stream[T]) error {
	if st == nil {
		return nil
	}
	defer st.Close()
	for st.Next() {
	}
	return st.Err()
}

func consumeCheckpointStream(st *spritesdk.Stream[spritesdk.SpriteCheckpointEvent], logLine func(string)) (string, error) {
	if st == nil {
		return "", nil
	}
	defer st.Close()
	var checkpointID string
	for st.Next() {
		ev := st.Current()
		if progress, ok := ev.(*spritesdk.CheckpointProgressEvent); ok && progress.Data != nil {
			line := strings.TrimSpace(*progress.Data)
			if line != "" && logLine != nil {
				logLine(line)
			}
			if idx := strings.Index(line, "ID:"); idx >= 0 {
				candidate := strings.TrimSpace(line[idx+3:])
				if candidate != "" {
					checkpointID = candidate
				}
			}
		}
	}
	if err := st.Err(); err != nil {
		return "", err
	}
	return checkpointID, nil
}
