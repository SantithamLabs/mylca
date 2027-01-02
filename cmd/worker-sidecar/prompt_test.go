package main

import (
	"testing"
)

func TestFeedbackValidation(t *testing.T) {
	for _, tc := range []struct {
		mode, text string
		valid      bool
	}{
		{"REVIEW", `{"outcome":"COMMENT","summary":"ok"}`, true},
		{"REVIEW", `{"outcome":"REQUEST_CHANGES","summary":"bug"}`, true},
		{"REPLY", `{"outcome":"REPLIED","summary":"answer"}`, true},
		{"REVIEW", `{"outcome":"APPROVE","summary":"ok"}`, false},
		{"REPLY", `{"outcome":"COMMENT","summary":"answer"}`, false},
		{"REPLY", `{"outcome":"PUSHED","summary":"bad"}`, false},
		{"REVIEW", `{"outcome":"PUSHED","summary":"bad"}`, false},
		{"REVIEW", `{"outcome":"COMMENT","summary":"bad","commit":"other"}`, false},
		{"REVIEW", "not json", false},
		{"REPLY", `{"outcome":"REPLIED","summary":" "}`, false},
	} {
		if raw := agentOutput(tc.mode, tc.text); (string(raw) != "{}") != tc.valid {
			t.Fatal(tc, string(raw))
		}
	}
}
