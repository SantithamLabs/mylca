package installer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

// TokenSource identifies where the active Fly.io API token was obtained.
type TokenSource string

const (
	TokenSourceNone      TokenSource = "none"
	TokenSourceEnv       TokenSource = "env:FLY_API_TOKEN"
	TokenSourceFlyConfig TokenSource = "flyctl:config"
	TokenSourceFlyCLI    TokenSource = "flyctl:cli"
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
	LookupEnv       func(string) (string, bool)
	UserHomeDir     func() (string, error)
	ReadFile        func(string) ([]byte, error)
	LookPath        func(string) (string, error)
	RunFlyAuthToken func(ctx context.Context, flyPath string) (string, error)
}

// DefaultCredentialDetector returns a CredentialDetector backed by the local OS.
func DefaultCredentialDetector() CredentialDetector {
	return CredentialDetector{
		LookupEnv:   os.LookupEnv,
		UserHomeDir: os.UserHomeDir,
		ReadFile:    os.ReadFile,
		LookPath:    exec.LookPath,
		RunFlyAuthToken: func(ctx context.Context, flyPath string) (string, error) {
			runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			out, err := exec.CommandContext(runCtx, flyPath, "auth", "token").Output()
			if err != nil {
				return "", err
			}
			return string(out), nil
		},
	}
}

type flyConfigFile struct {
	AccessToken string `yaml:"access_token"`
}

// Detect resolves a Fly.io credential using deterministic precedence:
// 1. FLY_API_TOKEN environment variable
// 2. ~/.fly/config.yml access_token
// 3. `flyctl auth token` (or `fly auth token`) when on PATH
//
// If no credential is found, Detect returns TokenSourceNone and nil error.
func (d CredentialDetector) Detect(ctx context.Context) (ResolvedCredential, error) {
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
			}, nil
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
				}, nil
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			configNote = fmt.Sprintf("could not read ~/.fly/config.yml: %v", err)
		}
	}

	lookPathFn := d.LookPath
	if lookPathFn == nil {
		lookPathFn = exec.LookPath
	}
	runFlyFn := d.RunFlyAuthToken
	if runFlyFn == nil {
		runFlyFn = DefaultCredentialDetector().RunFlyAuthToken
	}

	for _, bin := range []string{"flyctl", "fly"} {
		path, err := lookPathFn(bin)
		if err != nil || path == "" {
			continue
		}
		out, err := runFlyFn(ctx, path)
		if err != nil {
			continue
		}
		if tok := strings.TrimSpace(out); tok != "" {
			return ResolvedCredential{
				Token:  tok,
				Source: TokenSourceFlyCLI,
				Detail: bin + " auth token",
			}, nil
		}
	}

	return ResolvedCredential{
		Source: TokenSourceNone,
		Detail: configNote,
	}, nil
}
