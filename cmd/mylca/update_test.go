package main

import (
	"bytes"
	"errors"
	"flag"
	"io"
	"strings"
	"testing"
)

const (
	testRouter   = "my-router"
	testTemplate = "template-z"
)

func TestUpdateCLI(t *testing.T) {
	t.Setenv("MYLCA_ORG", "")
	for _, args := range [][]string{
		{"worker"},
		{"orchestrator", "--org", "-other"},
		{"orchestrator", "--org", "other", "--upgrade-existing"},
		{"worker", "--org", "other", "--timeout", "0s"},
		{"worker-config", "--org", "other"},
		{"orchestrator-config", "--org", "other"},
		{"credentials"},
		{"credentials", "--org", "other", "--binary", "router"},
	} {
		if _, _, err := parseUpdate(args, io.Discard); err == nil {
			t.Fatalf("accepted invalid arguments: %v", args)
		}
	}
	mode, o, err := parseUpdate([]string{"credentials", "--org", "other", "--orchestrator", testRouter, "--router-service", "receiver", "--template", testTemplate}, io.Discard)
	if err != nil || mode != "credentials" || o.org != "other" || o.router != testRouter || o.routerService != "receiver" || o.template != testTemplate {
		t.Fatalf("could not target rotation: %v", err)
	}
	if _, _, err := parseUpdate([]string{"worker", "--help"}, io.Discard); !errors.Is(err, flag.ErrHelp) {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"--help"}, {"credentials", "--help"}} {
		var help bytes.Buffer
		if _, _, err := parseUpdate(args, &help); !errors.Is(err, flag.ErrHelp) ||
			!strings.Contains(help.String(), "Revokes the superseded Sprites child tokens") {
			t.Fatalf("help for %v omitted revocation behavior: %v\n%s", args, err, &help)
		}
	}
	t.Setenv("FLY_API_TOKEN", " ")
	t.Setenv("FLY_ACCESS_TOKEN", "not-the-required-variable")
	var diagnostic bytes.Buffer
	if err := runUpdate(t.Context(), []string{"orchestrator", "--org", "other"}, io.Discard, &diagnostic); err == nil || !strings.Contains(diagnostic.String(), "export FLY_API_TOKEN=") || !strings.Contains(diagnostic.String(), "--org other") {
		t.Fatalf("missing token did not fail with setup instructions: %v, %s", err, &diagnostic)
	}
}
