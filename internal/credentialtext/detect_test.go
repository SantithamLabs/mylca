package credentialtext

import (
	"encoding/base64"
	"testing"
)

func TestContains(t *testing.T) {
	const userPass = "test-user:example"
	padded := base64.StdEncoding.EncodeToString([]byte(userPass))
	raw := base64.RawStdEncoding.EncodeToString([]byte(userPass))
	for _, tc := range []struct {
		name, text string
		want       bool
	}{
		{"issue 11 summary", "Implemented issue #11: added a basic single-player tic-tac-toe game", false},
		{"base64 without separator", "basic " + base64.StdEncoding.EncodeToString([]byte("not a credential")), false},
		{"padded Basic header", "Authorization: Basic " + padded, true},
		{"unpadded Basic in prose", "Do not paste bAsIc " + raw + ".", true},
		{"second Basic occurrence", "basic Basic " + padded, true},
		{"Bearer token", "Bearer example_token_123", true},
		{"provider token", "ghp_example_token_1234", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := Contains(tc.text); got != tc.want {
				t.Errorf("Contains() = %v, want %v", got, tc.want)
			}
		})
	}
}
