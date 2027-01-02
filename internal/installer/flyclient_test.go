//go:build integration

package installer

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	spritesdk "github.com/superfly/sprites-go/v2"
)

func TestFlyClientMintsAndCachesOrgSpritesTokenOn401(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("PATH", dir)
	// flyctl accepts --expiry, but the resulting token can't mint children.
	if err := os.WriteFile(filepath.Join(dir, "fly"), []byte(`#!/bin/sh
case " $* " in
  *" --expiry "*) echo narrowed_sprites_tok ;;
  *) echo root_sprites_tok ;;
esac
`), 0700); err != nil {
		t.Fatal(err)
	}

	var authHeaders []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		authHeaders = append(authHeaders, auth)
		w.Header().Set("Content-Type", "application/json")
		switch auth {
		case "Bearer root_sprites_tok", "Bearer narrowed_sprites_tok":
		default:
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"authentication failed"}`))
			return
		}
		if r.Method == http.MethodPost && r.URL.Path == "/v1/tokens" {
			if auth == "Bearer narrowed_sprites_tok" {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"error":"token does not allow this request: token_mint_ttl"}`))
				return
			}
			_, _ = w.Write([]byte(`{"id":"tok_child","token":"child_sprites_tok"}`))
			return
		}
		_, _ = w.Write([]byte(`{"sprites":[{"id":"sp_1","name":"demo"}]}`))
	}))
	defer srv.Close()

	const flyToken = "fm2_user_login_token"
	mint := defaultMintSpritesToken(flyToken)
	var mintCalls atomic.Int32
	client, err := NewFlyClient(FlyClientOptions{
		Token:          flyToken,
		SpritesBaseURL: srv.URL + "/v1",
		MintSpritesToken: func(ctx context.Context, orgSlug string) (string, error) {
			mintCalls.Add(1)
			if orgSlug != "my-org" {
				t.Errorf("mint orgSlug = %q, want my-org", orgSlug)
			}
			return mint(ctx, orgSlug)
		},
	})
	if err != nil {
		t.Fatalf("NewFlyClient: %v", err)
	}

	sc := client.SpritesForOrg("my-org")
	resp, err := sc.Sprites.List(context.Background(), spritesdk.SpriteListParams{})
	if err != nil {
		t.Fatalf("first Sprites.List: %v", err)
	}
	if len(resp.Sprites) != 1 || resp.Sprites[0].Name != "demo" {
		t.Fatalf("unexpected sprites: %+v", resp.Sprites)
	}

	// A fresh SDK client must use the cached parent to mint a deployment token.
	child, err := client.SpritesForOrg("my-org").Tokens.Create(t.Context(), spritesdk.TokenCreateParams{
		TTL:     spritesdk.Some(int64(30 * 24 * 3600)),
		Sprites: spritesdk.Some(spritesdk.TokenSprites{"demo": {spritesdk.TokenActionRead}}),
	})
	if err != nil || child.Token != "child_sprites_tok" {
		t.Fatalf("minting a scoped child with the cached parent failed: %v", err)
	}

	if got := mintCalls.Load(); got != 1 {
		t.Fatalf("mintCalls = %d, want 1", got)
	}
	if len(authHeaders) != 3 ||
		authHeaders[0] != "Bearer fm2_user_login_token" ||
		authHeaders[1] != "Bearer root_sprites_tok" ||
		authHeaders[2] != "Bearer root_sprites_tok" {
		t.Fatalf("unexpected Authorization sequence: %v", authHeaders)
	}
}

func TestFlyClientReturns401WhenMintFails(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"authentication failed"}`))
	}))
	defer srv.Close()

	client, err := NewFlyClient(FlyClientOptions{
		Token:          "fm2_user_login_token",
		SpritesBaseURL: srv.URL + "/v1",
		MintSpritesToken: func(ctx context.Context, orgSlug string) (string, error) {
			return "", errors.New("flyctl unavailable")
		},
	})
	if err != nil {
		t.Fatalf("NewFlyClient: %v", err)
	}

	_, err = client.CheckSpritesAvailability(context.Background(), "my-org")
	if !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("err = %v, want ErrUnauthenticated", err)
	}
}
