package installer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/sidecar"
	spritesdk "github.com/superfly/sprites-go/v2"
)

type deploymentSmoke struct {
	ctx    context.Context
	client *spritesdk.Client
	exec   SpriteExecFunc
}

func discardOutput(string) {}

const smokeCurl = `curl -q --noproxy '*' -sS `

func quoteURL(url string) string {
	return "'" + strings.ReplaceAll(url, "'", `'\''`) + "'"
}

// Gateway responses may include sensitive fields. Never forward them to progress logs.
func (s deploymentSmoke) getJSON(sprite, url string, dest any) error {
	var body strings.Builder
	err := s.exec(s.ctx, s.client, sprite, smokeCurl+"--max-time 15 -f -- "+quoteURL(url), func(line string) {
		body.WriteString(line)
		body.WriteByte('\n')
	})
	if err != nil || json.Unmarshal([]byte(body.String()), dest) != nil {
		return errors.New("gateway request failed or returned invalid JSON")
	}
	return nil
}

func (s deploymentSmoke) verifyRoles(cfg ValidatedConfig, a RunArtifacts, worker string) error {
	orch := cfg.Raw.OrchestratorSpriteName
	var git string
	for _, sprite := range []string{orch, worker} {
		var list connectors.Connections
		if err := s.getJSON(sprite, "http://sprite.internal/v1/gateway/list", &list); err != nil {
			return fmt.Errorf("%s gateway/list: %w", sprite, err)
		}
		api, err := list.Resolve(a.GitHubAPIConnectorID, "github")
		if err != nil {
			return fmt.Errorf("%s GitHub OAuth: %w", sprite, err)
		}
		var user struct{ Login string }
		if s.getJSON(sprite, api+"user", &user) != nil || !strings.EqualFold(user.Login, cfg.Router.GitHubBotLogin) {
			return fmt.Errorf("%s GitHub OAuth identity does not match GITHUB_BOT_LOGIN", sprite)
		}
		if sprite == orch {
			for _, c := range list.Connections {
				if c.ID == a.GitHubGitConnectorID && (c.Allowed == nil || *c.Allowed) {
					return errors.New("orchestrator unexpectedly has Git Connector access")
				}
			}
			continue
		}
		git, err = list.Resolve(a.GitHubGitConnectorID, "custom_api")
		if err != nil {
			return fmt.Errorf("Worker Git Connector: %w", err)
		}
		for _, provider := range cfg.Providers {
			if _, err := list.Model(provider); err != nil {
				return fmt.Errorf("Worker model provider %q: %w", provider, err)
			}
		}
	}
	// The invalid owner cannot coincide with either allowed GitHub login.
	if err := s.expectStatus(worker, git+"_outside_/probe.git/info/refs", 403, 15*time.Second); err != nil {
		return errors.New("Worker Git gateway did not deny an out-of-scope owner")
	}
	if err := s.expectStatus(orch, git+cfg.Raw.GitHubOrgLogin+"/probe.git/info/refs", 403, 15*time.Second); err != nil {
		return errors.New("orchestrator Git access was not denied")
	}
	if err := s.expectStatus(orch, sidecar.BaseURL(worker)+"/readyz", 204, sidecar.DefaultTimeout); err != nil {
		return fmt.Errorf("orchestrator cannot reach private Worker sidecar: %w", err)
	}
	// GET on the POST-only route verifies routing without enqueueing a notification.
	if err := s.expectStatus(worker, callbackURL(orch)+"/internal/v1/turns/smoke/notify", 405, 15*time.Second); err != nil {
		return fmt.Errorf("Worker cannot reach private orchestrator callback: %w", err)
	}
	if err := s.exec(s.ctx, s.client, worker, workerShell+`test "$(ss -H -ltn 'sport = :8000' | awk '{print $4}')" = 127.0.0.1:8000
curl -fsS http://127.0.0.1:8000/ready >/dev/null`, discardOutput); err != nil {
		return errors.New("Worker Agent Server must listen only on 127.0.0.1:8000")
	}
	return nil
}

func (s deploymentSmoke) expectStatus(sprite, url string, want int, timeout time.Duration) error {
	// Report only numeric curl diagnostics, never response bodies or raw exec output.
	script := fmt.Sprintf("%s--max-time %d --retry 5 --retry-max-time 30 --retry-connrefused -o /dev/null -w '%%{http_code} %%{exitcode}' -- %s", smokeCurl, timeout/time.Second, quoteURL(url))
	var status, exit int
	err := s.exec(s.ctx, s.client, sprite, script, func(line string) {
		var code, result int
		if _, err := fmt.Sscanf(line, "%d %d", &code, &result); err == nil {
			status, exit = code, result
		}
	})
	if exit != 0 {
		return fmt.Errorf("GET %s: curl exit %d", url, exit)
	}
	if err != nil || status == 0 {
		return fmt.Errorf("GET %s: no HTTP response", url)
	}
	if status != want {
		return fmt.Errorf("GET %s: HTTP %d, want %d", url, status, want)
	}
	return nil
}

// Use distinct store names so neither the fixed-output daemon fetch nor the
// sandbox derivation can be satisfied by a previous build or the client fetch.
func sandboxScript(worker string) string {
	return workerShell + `
cd /opt/mylca/baseline
devenv shell -- bash -ec 'git --version; jq --version; make --version'
test -s "$NIX_SSL_CERT_FILE"
test "$(nix config show ssl-cert-file)" = "$NIX_SSL_CERT_FILE"
test "$(nix config show sandbox)" = true
test "$(nix config show sandbox-fallback)" = false
test -s /etc/mylca/models.yaml
url=https://cache.nixos.org/nix-cache-info
client=$(nix eval --impure --raw --refresh --expr 'builtins.fetchurl "https://cache.nixos.org/nix-cache-info"')
grep -q '^StoreDir: /nix/store' "$client"
hash=$(nix hash file --type sha256 "$client")
nix build --no-link --impure --expr '
  let pkgs = import (builtins.fetchTarball "https://github.com/NixOS/nixpkgs/archive/` + nixpkgsRev + `.tar.gz") {};
      download = derivation {
        name = "` + worker + `-daemon"; system = builtins.currentSystem;
        builder = "builtin:fetchurl"; url = "'"$url"'";
        outputHashAlgo = "sha256"; outputHash = "'"$hash"'";
      };
  in pkgs.runCommand "` + worker + `-sandbox" {} "test ! -e /etc/mylca/models.yaml && cp ${download} $out"'
`
}
