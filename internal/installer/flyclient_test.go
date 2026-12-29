package installer

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	spritesdk "github.com/superfly/sprites-go/v2"
)

func TestFlyClientMintsAndCachesOrgSpritesTokenOn401(t *testing.T) {
	var authHeaders []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		authHeaders = append(authHeaders, auth)
		if auth != "Bearer minted_sprites_tok" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"authentication failed"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"sprites":[{"id":"sp_1","name":"demo"}]}`))
	}))
	defer srv.Close()

	var mintCalls atomic.Int32
	client, err := NewFlyClient(FlyClientOptions{
		Token:          "fm2_user_login_token",
		SpritesBaseURL: srv.URL + "/v1",
		MintSpritesToken: func(ctx context.Context, orgSlug string) (string, error) {
			mintCalls.Add(1)
			if orgSlug != "my-org" {
				t.Errorf("mint orgSlug = %q, want my-org", orgSlug)
			}
			return "minted_sprites_tok", nil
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

	// Second call should use the cached minted token directly without another 401 or mint.
	if _, err := client.SpritesForOrg("my-org").Sprites.List(context.Background(), spritesdk.SpriteListParams{}); err != nil {
		t.Fatalf("second Sprites.List: %v", err)
	}

	if got := mintCalls.Load(); got != 1 {
		t.Fatalf("mintCalls = %d, want 1", got)
	}
	if len(authHeaders) != 3 ||
		authHeaders[0] != "Bearer fm2_user_login_token" ||
		authHeaders[1] != "Bearer minted_sprites_tok" ||
		authHeaders[2] != "Bearer minted_sprites_tok" {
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
