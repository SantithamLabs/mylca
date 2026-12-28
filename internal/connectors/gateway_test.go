package connectors

import (
	"errors"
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
	multiAuth := httptest.NewRequest("GET", listURL, nil)
	multiAuth.Header.Add("Authorization", "")
	multiAuth.Header.Add("Authorization", "Bearer secret")
	if _, err := g.RoundTrip(multiAuth); err == nil {
		t.Fatal("sent duplicate authorization header")
	}
	proxyAuth := httptest.NewRequest("GET", listURL, nil)
	proxyAuth.Header.Set("Proxy-Authorization", "Basic secret")
	if _, err := g.RoundTrip(proxyAuth); err == nil {
		t.Fatal("sent proxy authorization header")
	}
	if _, err := g.RoundTrip(httptest.NewRequest("GET", "https://api.github.com/user", nil)); err == nil {
		t.Fatal("allowed direct GitHub request")
	}
}

func TestDiscoverSnapshotAndFailClosed(t *testing.T) {
	const secret = "ghp_secret_must_not_leak"
	t.Run("snapshot resolves multiple providers", func(t *testing.T) {
		var calls int
		g := Gateway{Transport: transport(func(req *http.Request) (*http.Response, error) {
			calls++
			w := httptest.NewRecorder()
			fmt.Fprint(w, `{"connections":[
				{"id":"oauth-bot","provider":"github","connection_type":"oauth","allowed":true,"gateway_base_url":"http://sprite.internal/v1/gateway/oauth"},
				{"id":"git-bot","provider":"custom_api","connection_type":"api_key","allowed":true,"gateway_base_url":"http://sprite.internal/v1/gateway/git"}
			]}`)
			return w.Result(), nil
		})}
		list, err := g.Discover(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		apiURL, err := list.Resolve("oauth-bot", "github")
		if err != nil || apiURL != "http://sprite.internal/v1/gateway/oauth/" {
			t.Fatalf("apiURL = %q, %v", apiURL, err)
		}
		gitURL, err := list.Resolve("git-bot", "custom_api")
		if err != nil || gitURL != "http://sprite.internal/v1/gateway/git/" {
			t.Fatalf("gitURL = %q, %v", gitURL, err)
		}
		if calls != 1 {
			t.Fatalf("discovery calls = %d, want 1", calls)
		}
	})

	t.Run("nil snapshot fails closed", func(t *testing.T) {
		var nilList *Connections
		if _, err := nilList.Resolve("oauth-bot", "github"); err == nil {
			t.Fatal("resolved against nil snapshot")
		}
	})

	for _, tc := range []struct {
		name string
		fn   func(*http.Request) (*http.Response, error)
	}{
		{"transport outage", func(*http.Request) (*http.Response, error) {
			return nil, errors.New("dial failed: " + secret)
		}},
		{"non-200 status", func(*http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprint(w, secret)
			return w.Result(), nil
		}},
		{"redirect rejected", func(*http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			w.Header().Set("Location", "https://api.github.com/?"+secret)
			w.WriteHeader(http.StatusFound)
			return w.Result(), nil
		}},
		{"malformed JSON", func(*http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			fmt.Fprint(w, "{invalid "+secret)
			return w.Result(), nil
		}},
		{"oversized body", func(*http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			fmt.Fprintf(w, `{"connections":[{"id":"bot","provider":"github","gateway_base_url":"http://sprite.internal/a","pad":%q}]}`, strings.Repeat("x", (4<<20)+1))
			return w.Result(), nil
		}},
		{"restricted takes precedence", func(*http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			fmt.Fprint(w, `{"connections":[{"id":"bot","provider":"github","gateway_base_url":"http://sprite.internal/a"}],
				"restricted":[{"id":"bot","provider":"github"}]}`)
			return w.Result(), nil
		}},
		{"allowed false", func(*http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			fmt.Fprint(w, `{"connections":[{"id":"bot","provider":"github","allowed":false,"gateway_base_url":"http://sprite.internal/a"}]}`)
			return w.Result(), nil
		}},
		{"duplicate ID ambiguous", func(*http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			fmt.Fprint(w, `{"connections":[
				{"id":"bot","provider":"github","gateway_base_url":"http://sprite.internal/a"},
				{"id":"bot","provider":"github","gateway_base_url":"http://sprite.internal/a"}
			]}`)
			return w.Result(), nil
		}},
		{"wrong oauth connection_type", func(*http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			fmt.Fprint(w, `{"connections":[{"id":"bot","provider":"github","connection_type":"api_key","gateway_base_url":"http://sprite.internal/a"}]}`)
			return w.Result(), nil
		}},
		{"wrong custom_api connection_type", func(*http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			fmt.Fprint(w, `{"connections":[{"id":"git","provider":"custom_api","connection_type":"oauth","gateway_base_url":"http://sprite.internal/a"}]}`)
			return w.Result(), nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := Gateway{Transport: transport(tc.fn)}
			id, provider := "bot", "github"
			if strings.Contains(tc.name, "custom_api") {
				id, provider = "git", "custom_api"
			}
			got, err := g.Resolve(t.Context(), id, provider)
			if got != "" || err == nil {
				t.Fatalf("expected failure, got %q, %v", got, err)
			}
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("error leaked secret: %v", err)
			}
		})
	}
}
