package installer

import (
	"testing"
)

func TestCredentialDetectorEnvOnly(t *testing.T) {
	t.Run("reads and trims FLY_API_TOKEN", func(t *testing.T) {
		d := CredentialDetector{
			LookupEnv: func(k string) (string, bool) {
				if k == "FLY_API_TOKEN" {
					return "  fm2_env_token  ", true
				}
				return "", false
			},
		}
		got := d.Detect()
		if got.Token != "fm2_env_token" || got.Source != TokenSourceEnv {
			t.Fatalf("got %+v, want env token", got)
		}
	})

	t.Run("returns TokenSourceNone when FLY_API_TOKEN is unset", func(t *testing.T) {
		d := CredentialDetector{
			LookupEnv: func(string) (string, bool) { return "", false },
		}
		got := d.Detect()
		if got.Token != "" || got.Source != TokenSourceNone {
			t.Fatalf("got %+v, want empty none", got)
		}
	})
}
