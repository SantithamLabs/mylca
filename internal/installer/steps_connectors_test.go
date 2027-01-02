package installer

import (
	"encoding/base64"
	"strings"
	"testing"
)

func TestEncodeGitBasicCredentialHasNoTrailingNewline(t *testing.T) {
	got := EncodeGitBasicCredential("mylca-bot", "ghp_abc123")
	if strings.ContainsAny(got, "\r\n") {
		t.Fatalf("encoded basic credential contains newline: %q", got)
	}
	decoded, err := base64.StdEncoding.DecodeString(got)
	if err != nil {
		t.Fatalf("decode base64: %v", err)
	}
	if string(decoded) != "mylca-bot:ghp_abc123" {
		t.Fatalf("decoded = %q, want mylca-bot:ghp_abc123", string(decoded))
	}
}
