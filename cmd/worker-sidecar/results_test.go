package main

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/github"
)

func sampleDispatch(turnID, mode string, deadline time.Time) dispatch {
	d := dispatch{
		TurnID:     turnID,
		Mode:       mode,
		Model:      "gemini-flash-lite",
		DeadlineAt: deadline.UTC(),
		Event: github.Event{
			DeliveryID:   "delivery-1",
			EventType:    "issues",
			Action:       "assigned",
			RepoID:       12,
			RepoFullName: "org/repo",
		},
	}
	switch mode {
	case "CODE":
		d.Event.ForkRepoID = 44
		d.Event.IssueNumber = 7
	case "REVIEW":
		d.Event.EventType = "pull_request"
		d.Event.Action = "review_requested"
		d.Event.PRNumber = 7
	case "REPLY":
		d.Event.EventType = "issue_comment"
		d.Event.Action = "created"
		d.Event.PRNumber = 7
	case "NOTICE":
		d.Event.EventType = "workflow_run"
		d.Event.Action = "completed"
		d.Event.PRNumber = 7
	}
	return d
}

var fixedTestNow = time.Date(2026, 12, 28, 18, 0, 0, 0, time.UTC)

const validSHA = "0123456789abcdef0123456789abcdef01234567"

func TestValidateModeSpecificResults(t *testing.T) {
	deadline := fixedTestNow.Add(20 * time.Minute)
	codeTurn := sampleDispatch("turn-code", "CODE", deadline)
	reviewTurn := sampleDispatch("turn-review", "REVIEW", deadline)
	replyTurn := sampleDispatch("turn-reply", "REPLY", deadline)
	noticeTurn := sampleDispatch("turn-notice", "NOTICE", deadline)

	validCases := []struct {
		name string
		turn dispatch
		raw  string
	}{
		{
			name: "CODE PUSHED with model and CI repair",
			turn: codeTurn,
			raw:  fmt.Sprintf(`{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"PUSHED","pr_number":7,"pushed_sha":%q,"selected_model":"gpt-4.1-mini","ci_repair_ran":true}`, validSHA),
		},
		{
			name: "CODE NO_CHANGES without push",
			turn: codeTurn,
			raw:  `{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"NO_CHANGES","pr_number":7,"comment_id":101,"reason":"already satisfied"}`,
		},
		{
			name: "CODE BLOCKED without push and with CI repair",
			turn: codeTurn,
			raw:  `{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"BLOCKED","pr_number":7,"ci_repair_ran":true,"reason":"push rejected as oversized"}`,
		},
		{
			name: "CODE explicit FAILED with CI repair",
			turn: codeTurn,
			raw:  `{"turn_id":"turn-code","mode":"CODE","status":"FAILED","ci_repair_ran":true,"error":"verification failed"}`,
		},
		{
			name: "REVIEW COMMENT",
			turn: reviewTurn,
			raw:  `{"turn_id":"turn-review","mode":"REVIEW","status":"COMPLETED","outcome":"COMMENT","pr_number":7,"review_id":88}`,
		},
		{
			name: "REVIEW REQUEST_CHANGES",
			turn: reviewTurn,
			raw:  `{"turn_id":"turn-review","mode":"REVIEW","status":"COMPLETED","outcome":"REQUEST_CHANGES","pr_number":7,"review_id":89}`,
		},
		{
			name: "REVIEW SKIPPED",
			turn: reviewTurn,
			raw:  `{"turn_id":"turn-review","mode":"REVIEW","status":"COMPLETED","outcome":"SKIPPED","pr_number":7,"reason":"review request withdrawn"}`,
		},
		{
			name: "REPLY REPLIED with model selection",
			turn: replyTurn,
			raw:  `{"turn_id":"turn-reply","mode":"REPLY","status":"COMPLETED","outcome":"REPLIED","pr_number":7,"comment_id":55,"selected_model":"gemini-flash-lite"}`,
		},
		{
			name: "NOTICE NOTIFIED",
			turn: noticeTurn,
			raw:  `{"turn_id":"turn-notice","mode":"NOTICE","status":"COMPLETED","outcome":"NOTIFIED","pr_number":7,"comment_id":99}`,
		},
		{
			name: "NOTICE explicit TIMED_OUT",
			turn: noticeTurn,
			raw:  `{"turn_id":"turn-notice","mode":"NOTICE","status":"TIMED_OUT","error":"turn deadline exceeded"}`,
		},
	}

	for _, tc := range validCases {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			got, err := validateAndMarshalResult(tc.turn, []byte(tc.raw))
			if err != nil {
				t.Fatalf("expected valid result, got error: %v", err)
			}
			if !json.Valid(got) {
				t.Fatalf("invalid marshaled JSON: %s", got)
			}
		})
	}

	invalidCases := []struct {
		name string
		turn dispatch
		raw  string
	}{
		{"mismatched turn_id", codeTurn, `{"turn_id":"other","mode":"CODE","status":"COMPLETED","outcome":"NO_CHANGES"}`},
		{"mismatched mode", codeTurn, `{"turn_id":"turn-code","mode":"REVIEW","status":"COMPLETED","outcome":"COMMENT","pr_number":7}`},
		{"unknown tool_output field", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"NO_CHANGES","tool_output":"raw logs"}`},
		{"unknown conversation history field", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"NO_CHANGES","conversation":[{"role":"user"}]}`},
		{"unknown credential field", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"NO_CHANGES","token":"ghp_12345678901234567890"}`},
		{"trailing JSON", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"NO_CHANGES"}{"extra":1}`},
		{"oversized payload", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"FAILED","error":"` + strings.Repeat("x", maxResultBytes) + `"}`},
		{"credential in error", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"FAILED","error":"failed with ghp_secretToken1234567890"}`},
		{"bearer token in reason", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"BLOCKED","reason":"Bearer secret_token_value_12345"}`},
		{"multiline error", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"FAILED","error":"line1\nline2"}`},
		{"CODE PUSHED missing PR", codeTurn, fmt.Sprintf(`{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"PUSHED","pushed_sha":%q}`, validSHA)},
		{"CODE PUSHED short SHA", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"PUSHED","pr_number":7,"pushed_sha":"deadbeef"}`},
		{"CODE PUSHED uppercase SHA", codeTurn, fmt.Sprintf(`{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"PUSHED","pr_number":7,"pushed_sha":%q}`, strings.ToUpper(validSHA))},
		{"CODE NO_CHANGES invented push", codeTurn, fmt.Sprintf(`{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"NO_CHANGES","pr_number":7,"pushed_sha":%q}`, validSHA)},
		{"CODE BLOCKED invented push", codeTurn, fmt.Sprintf(`{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"BLOCKED","pr_number":7,"pushed_sha":%q,"reason":"blocked"}`, validSHA)},
		{"CODE BLOCKED missing reason", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"BLOCKED","pr_number":7}`},
		{"CODE invalid outcome", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"COMMENT","pr_number":7}`},
		{"REVIEW APPROVE forbidden", reviewTurn, `{"turn_id":"turn-review","mode":"REVIEW","status":"COMPLETED","outcome":"APPROVE","pr_number":7}`},
		{"REVIEW pushed_sha forbidden", reviewTurn, fmt.Sprintf(`{"turn_id":"turn-review","mode":"REVIEW","status":"COMPLETED","outcome":"COMMENT","pr_number":7,"pushed_sha":%q}`, validSHA)},
		{"REVIEW ci_repair_ran forbidden", reviewTurn, `{"turn_id":"turn-review","mode":"REVIEW","status":"COMPLETED","outcome":"COMMENT","pr_number":7,"ci_repair_ran":true}`},
		{"REVIEW missing PR", reviewTurn, `{"turn_id":"turn-review","mode":"REVIEW","status":"COMPLETED","outcome":"COMMENT"}`},
		{"REPLY pushed_sha forbidden", replyTurn, fmt.Sprintf(`{"turn_id":"turn-reply","mode":"REPLY","status":"COMPLETED","outcome":"REPLIED","pr_number":7,"pushed_sha":%q}`, validSHA)},
		{"REPLY review_id forbidden", replyTurn, `{"turn_id":"turn-reply","mode":"REPLY","status":"COMPLETED","outcome":"REPLIED","pr_number":7,"review_id":4}`},
		{"NOTICE selected_model forbidden", noticeTurn, `{"turn_id":"turn-notice","mode":"NOTICE","status":"COMPLETED","outcome":"NOTIFIED","pr_number":7,"selected_model":"gpt-4.1-mini"}`},
		{"NOTICE ci_repair_ran forbidden", noticeTurn, `{"turn_id":"turn-notice","mode":"NOTICE","status":"COMPLETED","outcome":"NOTIFIED","pr_number":7,"ci_repair_ran":true}`},
		{"COMPLETED with error", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"COMPLETED","outcome":"NO_CHANGES","error":"oops"}`},
		{"FAILED without error", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"FAILED"}`},
		{"FAILED with outcome", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"FAILED","outcome":"BLOCKED","error":"failed"}`},
		{"unknown status", codeTurn, `{"turn_id":"turn-code","mode":"CODE","status":"PENDING"}`},
	}

	for _, tc := range invalidCases {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			if got, err := validateAndMarshalResult(tc.turn, []byte(tc.raw)); err == nil {
				t.Fatalf("expected error for %s, got valid JSON: %s", tc.name, got)
			}
		})
	}
}
