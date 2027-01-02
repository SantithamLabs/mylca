package installer

import (
	"context"
	"errors"
	"strings"
	"testing"

	spritesdk "github.com/superfly/sprites-go/v2"
)

func simulateSmoke(sprite, script, failure string, emit func(string)) error {
	orch := sprite == "orchestrator"
	switch {
	case strings.Contains(script, "/gateway/list"):
		entries := []string{`{"id":"conn_gh_e2e","provider":"github","gateway_base_url":"http://sprite.internal/v1/gateway/api","token":"gateway-private-field"}`}
		if !orch || failure == "isolation" {
			entries = append(entries, `{"id":"conn_git_e2e","provider":"custom_api","connection_type":"oauth","gateway_base_url":"http://sprite.internal/v1/gateway/git"}`)
		}
		if !orch {
			entries = append(entries, `{"id":"gem","provider":"gemini","gateway_base_url":"http://sprite.internal/gem"}`)
			if failure != "missing" {
				entries = append(entries, `{"id":"open","provider":"openai","gateway_base_url":"http://sprite.internal/open"}`)
			}
			if failure == "ambiguous" {
				entries = append(entries, `{"id":"other","provider":"openai","gateway_base_url":"http://sprite.internal/other"}`)
			}
		}
		emit(`{"connections":[` + strings.Join(entries, ",") + `]}`)
	case strings.Contains(script, "/gateway/api/user"):
		if failure == "identity" {
			emit(`{"login":"another-account"}`)
		} else {
			emit(`{"login":"mylca-bot"}`)
		}
	case strings.Contains(script, "/gateway/git/"):
		if failure == "paths" && !orch || failure == "grant" && orch {
			emit("200 0")
		} else {
			emit("403 0")
		}
	case orch && strings.Contains(script, "http://sidecar--wk-smoke-") && strings.Contains(script, ".sprite.internal/readyz"):
		if failure == "sidecar" {
			emit("000 6")
			return errors.New("gateway-private-field")
		}
		emit("204 0")
	case !orch && strings.Contains(script, "http://callback--orchestrator.sprite.internal/internal/v1/turns/smoke/notify"):
		if failure == "callback" {
			emit("403 0")
		} else {
			emit("405 0")
		}
	case !orch && strings.Contains(script, "127.0.0.1:8000") && failure != "loopback":
		return nil
	case !orch && strings.Contains(script, "nix build"):
		if failure == "sandbox" || failure == "https" {
			return errors.New(failure)
		}
	default:
		return errors.New("unexpected or unavailable service")
	}
	return nil
}

func TestSmokeRoleFailures(t *testing.T) {
	cfg, errs := ValidateInstallConfig(sampleValidInstallConfig())
	if len(errs) != 0 {
		t.Fatal(errs)
	}
	a := RunArtifacts{GitHubAPIConnectorID: "conn_gh_e2e", GitHubGitConnectorID: "conn_git_e2e"}
	for failure, want := range map[string]string{
		"ambiguous": "ambiguous", "missing": "unavailable", "identity": "GITHUB_BOT_LOGIN",
		"isolation": "unexpectedly", "paths": "out-of-scope", "grant": "not denied",
		"callback": "HTTP 403, want 405", "sidecar": "http://sidecar--wk-smoke-test.sprite.internal/readyz: curl exit 6", "loopback": "127.0.0.1",
	} {
		s := deploymentSmoke{ctx: t.Context(), exec: func(_ context.Context, _ *spritesdk.Client, sprite, script string, emit func(string)) error {
			return simulateSmoke(sprite, script, failure, emit)
		}}
		err := s.verifyRoles(cfg, a, "wk-smoke-test")
		if err == nil || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "gateway-private-field") {
			t.Errorf("%s: %v", failure, err)
		}
	}
}
