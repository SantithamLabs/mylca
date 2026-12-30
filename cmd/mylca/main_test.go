package main

import (
	"bytes"
	"io"
	"slices"
	"strings"
	"testing"
)

func TestRunDispatch(t *testing.T) {
	var out, stderr bytes.Buffer
	if err := run(t.Context(), nil, &out, &stderr); err == nil || !strings.Contains(stderr.String(), "Usage: mylca") {
		t.Fatalf("missing usage for empty invocation: %v, %s", err, &stderr)
	}
	stderr.Reset()
	if err := run(t.Context(), []string{"bogus"}, &out, &stderr); err == nil || !strings.Contains(err.Error(), `unknown command "bogus"`) || !strings.Contains(stderr.String(), "Usage: mylca") {
		t.Fatalf("unknown command not rejected: %v, %s", err, &stderr)
	}
	stderr.Reset()
	if err := run(t.Context(), []string{"update"}, &out, &stderr); err == nil {
		t.Fatal("update without a target was accepted")
	}
	stderr.Reset()
	if err := run(t.Context(), []string{"status", "--org", "-bad"}, &out, &stderr); err == nil {
		t.Fatal("status with an invalid organization was accepted")
	}
}

func TestOrganizationSelection(t *testing.T) {
	t.Setenv("FLY_API_TOKEN", "")
	for _, command := range [][]string{
		{"status"},
		{"update", "orchestrator"},
		{"update", "worker"},
		{"update", "worker-config", "--models", "models.yaml"},
		{"update", "orchestrator-config", "--turn-timeout", "30m"},
		{"update", "credentials"},
	} {
		t.Run(strings.Join(command, " "), func(t *testing.T) {
			for _, tc := range []struct {
				name, env string
				flags     []string
				org, err  string
			}{
				{name: "environment", env: "env-org", org: "env-org"},
				{name: "flag only", flags: []string{"--org", "flag-org"}, org: "flag-org"},
				{name: "flag overrides environment", env: "env-org", flags: []string{"--org", "flag-org"}, org: "flag-org"},
				{name: "missing", err: "set --org or MYLCA_ORG"},
				{name: "invalid environment", env: "-invalid", err: `invalid Fly name "-invalid"`},
				{name: "invalid flag overrides environment", env: "env-org", flags: []string{"--org", "-invalid"}, err: `invalid Fly name "-invalid"`},
				{name: "empty flag overrides environment", env: "env-org", flags: []string{"--org="}, err: "set --org or MYLCA_ORG"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					t.Setenv("MYLCA_ORG", tc.env)
					var stderr bytes.Buffer
					err := run(t.Context(), slices.Concat(command, tc.flags), io.Discard, &stderr)
					if tc.org != "" {
						if err == nil || !strings.Contains(stderr.String(), "--org "+tc.org+" --name") {
							t.Fatalf("expected token setup for %q, got %v: %s", tc.org, err, &stderr)
						}
					} else if err == nil || err.Error() != tc.err {
						t.Fatalf("expected %q, got %v", tc.err, err)
					}
				})
			}
		})
	}
}
