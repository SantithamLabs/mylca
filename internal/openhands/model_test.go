package openhands

import (
	"encoding/json"
	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
	"testing"
)

func TestConfigurations(t *testing.T) {
	const base = "http://sprite.internal/gateway/id"
	for _, tc := range []struct{ provider, endpoints, model, suffix string }{
		{"openai", `["/v1/responses","/v1/chat/completions"]`, "openai/model", "/v1"},
		{"custom", `[{"method":"POST","path":"/inference/v2/chat/completions/"}]`, "openai/model", "/inference/v2"},
		{"gemini", "", "gemini/model", "/v1beta"},
		{"openai", `[]`, "", ""},
		{"openai", `["/../chat/completions"]`, "", ""},
		{"openai", `["https://other/chat/completions"]`, "", ""},
		{"openai", `["GET /chat/completions"]`, "", ""},
	} {
		llm, err := configure(config.Model{Provider: tc.provider, Upstream: "model"}, connectors.ModelGateway{BaseURL: base + "/", Endpoints: json.RawMessage(tc.endpoints)})
		if tc.model == "" {
			if err == nil {
				t.Fatal(tc)
			}
			continue
		}
		if err != nil || llm != (LLM{tc.model, base + tc.suffix, "unused", "chat", true, true}) {
			t.Fatal(llm, err)
		}
	}
}
