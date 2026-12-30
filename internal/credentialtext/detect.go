package credentialtext

import (
	"bytes"
	"encoding/base64"
	"regexp"
)

var (
	basic = regexp.MustCompile(`(?i)\bbasic\s+`)
	token = regexp.MustCompile(`(?i)^([a-z0-9+/]+={0,2})(?:[^a-z0-9_+/=~-]|$)`)
	other = regexp.MustCompile(`(?i:\bbearer\s+[a-z0-9._~+/=-]{8,})|\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9_]{10,}\b|\bgithub_pat_[A-Za-z0-9_]{10,}\b|\bsk-[A-Za-z0-9_-]{12,}\b|\bAIza[0-9A-Za-z_-]{16,}\b|-----BEGIN [A-Z ]+PRIVATE KEY-----`)
)

// Contains reports whether text contains a recognizable credential.
func Contains(text string) bool {
	if other.MatchString(text) {
		return true
	}
	for _, scheme := range basic.FindAllStringIndex(text, -1) {
		tail := text[scheme[1]:]
		match := token.FindStringSubmatchIndex(tail)
		if match == nil {
			continue
		}
		value := tail[match[2]:match[3]]
		encoding := base64.RawStdEncoding
		if value[len(value)-1] == '=' {
			encoding = base64.StdEncoding
		}
		decoded, err := encoding.DecodeString(value)
		if err == nil && bytes.IndexByte(decoded, ':') >= 0 {
			return true
		}
	}
	return false
}
