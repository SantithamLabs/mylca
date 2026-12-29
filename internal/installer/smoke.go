package installer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/dkh/mylca/internal/connectors"
	spritesdk "github.com/superfly/sprites-go/v2"
)

type deploymentSmoke struct {
	ctx    context.Context
	client *spritesdk.Client
	exec   SpriteExecFunc
}

func discardOutput(string) {}

const smokeCurl = `curl -q --noproxy '*' --max-time 15 -sS `

func quoteURL(url string) string {
	return "'" + strings.ReplaceAll(url, "'", `'\''`) + "'"
}

// Gateway responses may include sensitive fields. Never forward them to progress logs.
func (s deploymentSmoke) getJSON(sprite, url string, dest any) error {
	var body strings.Builder
	err := s.exec(s.ctx, s.client, sprite, smokeCurl+"-f -- "+quoteURL(url), func(line string) {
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
	if err := s.expectStatus(worker, git+"_outside_/probe.git/info/refs", "403"); err != nil {
		return errors.New("Worker Git gateway did not deny an out-of-scope owner")
	}
	if err := s.expectStatus(orch, git+cfg.Raw.GitHubOrgLogin+"/probe.git/info/refs", "403"); err != nil {
		return errors.New("orchestrator Git access was not denied")
	}
	if err := s.expectStatus(orch, "http://"+worker+".sprite.internal:8001/readyz", "204"); err != nil {
		return errors.New("orchestrator cannot reach private Worker sidecar")
	}
	// GET on the POST-only route verifies routing without enqueueing a notification.
	if err := s.expectStatus(worker, "http://"+orch+".sprite.internal:8081/internal/v1/turns/smoke/notify", "405"); err != nil {
		return errors.New("Worker cannot reach private orchestrator callback")
	}
	if err := s.exec(s.ctx, s.client, worker, workerShell+`test "$(ss -H -ltn 'sport = :8000' | awk '{print $4}')" = 127.0.0.1:8000
curl -fsS http://127.0.0.1:8000/ready >/dev/null`, discardOutput); err != nil {
		return errors.New("Worker Agent Server must listen only on 127.0.0.1:8000")
	}
	return nil
}

func (s deploymentSmoke) expectStatus(sprite, url, want string) error {
	var status string
	err := s.exec(s.ctx, s.client, sprite, smokeCurl+"--retry 5 --retry-connrefused -o /dev/null -w '%{http_code}' -- "+quoteURL(url), func(line string) { status = line })
	if err != nil || status != want {
		return errors.New("unexpected HTTP response")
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
