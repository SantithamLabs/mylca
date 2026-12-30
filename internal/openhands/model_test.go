package openhands

import (
	"encoding/json"
	"testing"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
)

func TestConfigurations(t *testing.T) {
	const base = "http://sprite.internal/gateway/id"
	for _, tc := range []struct{ provider, upstream, endpoints, model, suffix string }{
		{"openai", "model", `["/v1/responses","/v1/chat/completions"]`, "openai/model", "/v1"},
		{"custom", "model", `[{"method":"POST","path":"/inference/v2/chat/completions/"}]`, "openai/model", "/inference/v2"},
		{"gemini", "model", "", "gemini/model", "/v1beta"},
		{"openrouter", "openai/gpt-4.1-mini", `["/api/v1/chat/completions"]`, "openrouter/openai/gpt-4.1-mini", "/api/v1"},
		{"openrouter", "anthropic/claude-sonnet-4.6", `["POST /v1/chat/completions"]`, "openrouter/anthropic/claude-sonnet-4.6", "/v1"},
		{"openrouter", "openrouter/auto", `["/api/v1/chat/completions"]`, "openrouter/openrouter/auto", "/api/v1"},
		{"openrouter", "deepseek/deepseek-v4.1-flash", "", "openrouter/deepseek/deepseek-v4.1-flash", "/v1"},
		{"openrouter", "openai/gpt-4.1-mini", `[]`, "", ""},
		{"openrouter", "openai/gpt-4.1-mini", `["https://other/chat/completions"]`, "", ""},
		{"openai", "model", "", "", ""},
		{"openai", "model", `[]`, "", ""},
		{"openai", "model", `["/../chat/completions"]`, "", ""},
		{"openai", "model", `["https://other/chat/completions"]`, "", ""},
		{"openai", "model", `["GET /chat/completions"]`, "", ""},
	} {
		llm, err := configure(config.Model{Provider: tc.provider, Upstream: tc.upstream, ReasoningEffort: "high"}, connectors.ModelGateway{BaseURL: base + "/", Endpoints: json.RawMessage(tc.endpoints)})
		if tc.model == "" {
			if err == nil {
				t.Fatal(tc)
			}
			continue
		}
		if err != nil || llm != (LLM{tc.model, base + tc.suffix, "unused", "chat", true, true, "high"}) {
			t.Fatal(llm, err)
		}
	}
}
