package installer

import (
	"os"
	"strings"
)

// TokenSource identifies where the active Fly.io API token was obtained.
type TokenSource string

const (
	TokenSourceNone   TokenSource = "none"
	TokenSourceEnv    TokenSource = "env:FLY_API_TOKEN"
	TokenSourceManual TokenSource = "ui:manual"
)

// ResolvedCredential holds a discovered Fly.io token and its provenance.
// Token must never be serialized to JSON, HTML, disk or logs.
type ResolvedCredential struct {
	Token  string      `json:"-"`
	Source TokenSource `json:"source"`
	Detail string      `json:"detail,omitempty"`
}

// CredentialDetector resolves local Fly.io credentials from the environment.
// All external hooks are injectable for tests.
type CredentialDetector struct {
	LookupEnv func(string) (string, bool)
}

// Detect reads FLY_API_TOKEN from the environment. Discovery never reads
// external config files, creates tokens, or invokes an interactive CLI.
func (d CredentialDetector) Detect() ResolvedCredential {
	lookupEnv := d.LookupEnv
	if lookupEnv == nil {
		lookupEnv = os.LookupEnv
	}
	if raw, ok := lookupEnv("FLY_API_TOKEN"); ok {
		if tok := strings.TrimSpace(raw); tok != "" {
			return ResolvedCredential{
				Token:  tok,
				Source: TokenSourceEnv,
				Detail: "FLY_API_TOKEN environment variable",
			}
		}
	}
	return ResolvedCredential{Source: TokenSourceNone}
}
