package main

import (
	"bytes"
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
