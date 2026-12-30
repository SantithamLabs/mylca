package config

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dkh/mylca/internal/connectors"
)

type modelTransport string

func (m modelTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.String() != "http://sprite.internal/v1/gateway/list" || r.Method != "GET" || r.Header.Get("Authorization") != "" {
		return nil, http.ErrNotSupported
	}
	w := httptest.NewRecorder()
	w.WriteString(string(m))
	return w.Result(), nil
}

func TestCatalog(t *testing.T) {
	c, err := LoadCatalog("../../deploy/models.yaml")
	if err != nil || c.Default != "gemini-flash-lite" || c.Models["gpt-4.1-mini"].Provider != "openai" ||
		c.Models[c.Default].ReasoningEffort != "medium" {
		t.Fatal(c, err)
	}
	for _, bad := range []string{"", "default_model: absent", "default_model: a\nmodels: {a: {upstream_model: m}}", "default_model: a\nmodels: {a: {connector_provider: p}}", "default_model: a\nmodels: {a: {connector_provider: p, upstream_model: m, key: bad}}"} {
		if _, err := readCatalog(strings.NewReader(bad)); err == nil {
			t.Fatal(bad)
		}
	}
	const conn = `{"id":"1","provider":"gemini","gateway_base_url":"http://sprite.internal/gw/g"}`
	resolve := func(body, alias string) error {
		m, g, err := c.Resolve(t.Context(), connectors.Gateway{Transport: modelTransport(body)}, alias)
		if alias == "" {
			alias = c.Default
		}
		if err == nil && (g.BaseURL != "http://sprite.internal/gw/g/" || m != c.Models[alias]) {
			t.Fatal(m, g)
		}
		return err
	}
	const model = "default_model: other\nmodels: {other: {connector_provider: gemini, upstream_model: model-2, reasoning_effort: "
	for _, effort := range []string{"none", "low", "medium", "high", "xhigh", "turbo"} {
		parsed, err := readCatalog(strings.NewReader(model + effort + "}}"))
		if effort == "turbo" {
			if err == nil {
				t.Fatal("invalid reasoning effort accepted")
			}
		} else if err != nil || parsed.Models["other"].ReasoningEffort != effort {
			t.Fatalf("reasoning effort %q: %+v, %v", effort, parsed, err)
		}
	}
	c.Models["other"] = Model{Provider: "gemini", Upstream: "model-2", ReasoningEffort: "high"}
	good := `{"connections":[` + conn + `]}`
	for _, alias := range []string{"", "other"} {
		if err := resolve(good, alias); err != nil {
			t.Fatal(err)
		}
	}
	if resolve(good, "bogus") == nil {
		t.Fatal("unknown alias")
	}
	for _, bad := range []string{"{", "{}", strings.Replace(good, conn, conn+","+conn, 1), strings.Replace(good, "sprite.internal", "example.org", 1), strings.Replace(good, `"id"`, `"allowed":false,"id"`, 1)} {
		if resolve(bad, "") == nil {
			t.Fatal(bad)
		}
	}
}
