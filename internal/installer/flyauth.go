package installer

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"go.yaml.in/yaml/v3"
)

// TokenSource identifies where the active Fly.io API token was obtained.
type TokenSource string

const (
	TokenSourceNone      TokenSource = "none"
	TokenSourceEnv       TokenSource = "env:FLY_API_TOKEN"
	TokenSourceFlyConfig TokenSource = "flyctl:config"
	TokenSourceManual    TokenSource = "ui:manual"
)

// ResolvedCredential holds a discovered Fly.io token and its provenance.
// Token must never be serialized to JSON, HTML, disk or logs.
type ResolvedCredential struct {
	Token  string      `json:"-"`
	Source TokenSource `json:"source"`
	Detail string      `json:"detail,omitempty"`
}

// CredentialDetector resolves local Fly.io credentials from the environment
// and flyctl configuration. All external hooks are injectable for tests.
type CredentialDetector struct {
	LookupEnv   func(string) (string, bool)
	UserHomeDir func() (string, error)
	ReadFile    func(string) ([]byte, error)
}

type flyConfigFile struct {
	AccessToken string `yaml:"access_token"`
}

// Detect reads FLY_API_TOKEN before the saved flyctl login. Discovery never
// creates tokens or invokes an interactive CLI.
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

	var configNote string
	homeDirFn := d.UserHomeDir
	if homeDirFn == nil {
		homeDirFn = os.UserHomeDir
	}
	readFileFn := d.ReadFile
	if readFileFn == nil {
		readFileFn = os.ReadFile
	}

	if home, err := homeDirFn(); err == nil && home != "" {
		cfgPath := filepath.Join(home, ".fly", "config.yml")
		data, err := readFileFn(cfgPath)
		if err == nil {
			var parsed flyConfigFile
			if uErr := yaml.Unmarshal(data, &parsed); uErr != nil {
				configNote = "ignored malformed ~/.fly/config.yml"
			} else if tok := strings.TrimSpace(parsed.AccessToken); tok != "" {
				return ResolvedCredential{
					Token:  tok,
					Source: TokenSourceFlyConfig,
					Detail: "~/.fly/config.yml",
				}
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			configNote = fmt.Sprintf("could not read ~/.fly/config.yml: %v", err)
		}
	}

	return ResolvedCredential{Source: TokenSourceNone, Detail: configNote}
}
