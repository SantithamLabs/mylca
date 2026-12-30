// Package openhands manages the Worker's local Agent Server and conversation.
package openhands

import (
	"context"
	"encoding/json"
	"errors"
	"path"
	"regexp"
	"strings"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
)

type LLM struct {
	Model           string `json:"model"`
	BaseURL         string `json:"base_url"`
	APIKey          string `json:"api_key"`
	APIMode         string `json:"api_mode"`
	Stream          bool   `json:"stream"`
	NativeTools     bool   `json:"native_tool_calling"`
	ReasoningEffort string `json:"reasoning_effort,omitempty"`
}

func Resolve(ctx context.Context, c config.Catalog, g connectors.Gateway, alias string) (LLM, error) {
	m, gw, err := c.Resolve(ctx, g, alias)
	if err != nil {
		return LLM{}, err
	}
	return configure(m, gw)
}

func configure(m config.Model, g connectors.ModelGateway) (LLM, error) {
	llm := LLM{APIKey: "unused", APIMode: "chat", Stream: true, NativeTools: true, ReasoningEffort: m.ReasoningEffort}
	base := strings.TrimRight(g.BaseURL, "/")
	if m.Provider == "gemini" {
		llm.Model = "gemini/" + m.Upstream
		llm.BaseURL = base + "/v1beta"
		return llm, nil
	}
	// Fly's built-in OpenRouter gateway uses /v1 even when discovery omits
	// the endpoints field. Still validate an explicit advertisement.
	prefix := "/v1"
	if m.Provider != "openrouter" || len(g.Endpoints) != 0 {
		var err error
		prefix, err = chatPrefix(g.Endpoints)
		if err != nil {
			return LLM{}, err
		}
	}
	if m.Provider == "openrouter" {
		llm.Model = "openrouter/" + m.Upstream
	} else {
		llm.Model = "openai/" + m.Upstream
	}
	llm.BaseURL = base + prefix
	return llm, nil
}

var endpointPath = regexp.MustCompile(`^/[A-Za-z0-9._/-]+$`)

// Accept endpoint paths or method/path descriptors. Never take an origin
// from the endpoint advertisement or guess a provider's API version.
func chatPrefix(data json.RawMessage) (string, error) {
	const suffix = "/chat/completions"
	var endpoints []json.RawMessage
	var found bool
	var prefix string
	invalid := errors.New("missing or invalid Chat Completions endpoint")
	if json.Unmarshal(data, &endpoints) != nil {
		return "", invalid
	}
	for _, raw := range endpoints {
		var ep struct{ Path, Method string }
		if json.Unmarshal(raw, &ep.Path) == nil {
			if method, p, ok := strings.Cut(ep.Path, " "); ok {
				ep.Method, ep.Path = method, p
			}
		} else if json.Unmarshal(raw, &ep) != nil {
			return "", invalid
		}
		p := strings.TrimSuffix(ep.Path, "/")
		if ep.Method != "" && ep.Method != "POST" || !strings.HasSuffix(p, suffix) {
			continue
		}
		if !endpointPath.MatchString(p) || path.Clean(p) != p || found {
			return "", invalid
		}
		prefix = strings.TrimSuffix(p, suffix)
		found = true
	}
	if !found {
		return "", invalid
	}
	return prefix, nil
}
