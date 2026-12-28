package connectors

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type transport func(*http.Request) (*http.Response, error)

func (f transport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestResolveByIDAndRediscover(t *testing.T) {
	var prefix string
	g := Gateway{Transport: transport(func(req *http.Request) (*http.Response, error) {
		if req.URL.String() != "http://sprite.internal/v1/gateway/list" || req.Method != "GET" {
			t.Fatalf("unexpected discovery request %s %s", req.Method, req.URL)
		}
		w := httptest.NewRecorder()
		fmt.Fprintf(w, `{"connections":[
			{"id":"other","provider":"github","gateway_base_url":"http://sprite.internal/other"},
			{"id":"bot","provider":"github","gateway_base_url":"http://sprite.internal/%s"},
			{"id":"git","provider":"custom_api","gateway_base_url":"http://sprite.internal/git/"}]}`, prefix)
		return w.Result(), nil
	})}
	for _, prefix = range []string{"original", "rotated/"} {
		base, err := g.Resolve(t.Context(), "bot", "github")
		if err != nil || base != "http://sprite.internal/"+strings.TrimSuffix(prefix, "/")+"/" {
			t.Fatalf("resolved %q, %v for %q", base, err, prefix)
		}
	}
	if _, err := g.Resolve(t.Context(), "git", "github"); err == nil {
		t.Fatal("accepted Git transport as GitHub OAuth")
	}
	if base, err := g.Resolve(t.Context(), "git", "custom_api"); err != nil || base != "http://sprite.internal/git/" {
		t.Fatalf("custom connection = %q, %v", base, err)
	}
}

func TestRejectInvalidGateways(t *testing.T) {
	for _, base := range []string{
		"http://sprite.internal.example.com/prefix", "http://secret@sprite.internal/prefix",
		"http://sprite.internal/prefix?token=secret", "http://sprite.internal/prefix#secret",
		"http://sprite.internal/prefix/../other", "http://sprite.internal/%2e%2e/other",
		"http://sprite.internal/", "/relative",
	} {
		g := Gateway{Transport: transport(func(req *http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			fmt.Fprintf(w, `{"connections":[{"id":"bot","provider":"github","gateway_base_url":%q}]}`, base)
			return w.Result(), nil
		})}
		got, err := g.Resolve(t.Context(), "bot", "github")
		if got != "" || err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatalf("unsafe discovery result %q, %v", got, err)
		}
	}
}

func TestNoCredentialOrDirectFallback(t *testing.T) {
	g := Gateway{Transport: transport(func(req *http.Request) (*http.Response, error) {
		t.Fatal("unexpected network request")
		return nil, nil
	})}
	if _, err := g.Resolve(t.Context(), "", "github"); err == nil {
		t.Fatal("accepted empty ID")
	}
	req := httptest.NewRequest("GET", listURL, nil)
	req.Header.Set("Authorization", "Bearer secret")
	if _, err := g.RoundTrip(req); err == nil {
		t.Fatal("sent authorization header")
	}
	if _, err := g.RoundTrip(httptest.NewRequest("GET", "https://api.github.com/user", nil)); err == nil {
		t.Fatal("allowed direct GitHub request")
	}
}
