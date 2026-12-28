package main

import (
	"encoding/json"
	"github.com/dkh/mylca/internal/github"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCodePrompt(t *testing.T) {
	root := t.TempDir()
	project := filepath.Join(root, "project")
	if err := os.Mkdir(project, 0700); err != nil {
		t.Fatal(err)
	}
	turn := dispatch{Mode: "CODE", Event: github.Event{IssueNumber: 7}}
	p := turnProgress{Target: &github.TurnContext{Body: "implement this", Review: "change this", Inline: []github.Feedback{{Body: "inline"}}}}
	p.InputHeadSHA = strings.Repeat("a", 40)
	for _, tc := range []struct{ file, command string }{{"flake.nix", "nix develop --command"}, {"devenv.nix", "devenv shell --"}} {
		if err := os.WriteFile(filepath.Join(project, tc.file), []byte("{}"), 0600); err != nil {
			t.Fatal(err)
		}
		prompt, err := buildPrompt(root, turn, p)
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{project, p.InputHeadSHA, "issue #7", "change this", "inline", tc.command} {
			if !strings.Contains(prompt, want) {
				t.Fatal(want)
			}
		}
		turn.Event.PRNumber = 3
	}
	var answer proposal
	raw := agentOutput("CODE", `{"outcome":"PUSHED","summary":"build","checks":[{"command":"go test ./...","passed":false}]}`)
	if json.Unmarshal(raw, &answer) != nil || answer.Outcome != "BLOCKED" || answer.Reason == "" || len(answer.Checks) != 1 {
		t.Fatal(string(raw))
	}
}

func TestFeedbackPrompt(t *testing.T) {
	root := t.TempDir()
	turn := dispatch{Mode: "REVIEW", Event: github.Event{PRNumber: 42}}
	p := turnProgress{Target: &github.TurnContext{HeadSHA: strings.Repeat("a", 40), Title: "Fix bug"}, ReviewDiff: "+changed"}
	p.InputHeadSHA = p.Target.HeadSHA
	check := func(want ...string) {
		t.Helper()
		msg, err := buildPrompt(root, turn, p)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range want {
			if !strings.Contains(msg, s) {
				t.Fatal(s)
			}
		}
		if strings.Contains(msg, "PUSHED") {
			t.Fatal("published edits")
		}
	}
	check("Fix bug", "+changed", "REQUEST_CHANGES", "COMMENT")
	turn.Mode = "REPLY"
	turn.Event.Comment = &github.Comment{ID: 7, ThreadRootID: 2, MentionsBot: true}
	p.Target.Inline = []github.Feedback{{ID: 2, Body: "original"}, {ID: 7, Root: 2, Body: "@bot explain"}}
	check("rooted at comment 2", "original", "@bot explain", "REPLIED")
	turn.Event.Comment.ThreadRootID = 0
	p.Target.Conversation = []github.Feedback{{ID: 7, Body: "general question"}}
	check("PR conversation", "general question", "REPLIED")
	turn.Mode = "NOTICE"
	if _, err := buildPrompt(root, turn, p); err == nil {
		t.Fatal("NOTICE prompt")
	}
}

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
