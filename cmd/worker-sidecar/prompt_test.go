package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dkh/mylca/internal/github"
)

const testPromptDir = "../../deploy/prompts"

func TestEditablePrompts(t *testing.T) {
	root, dir := t.TempDir(), t.TempDir()
	write := func(name, text string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	turn := dispatch{Mode: "REVIEW", Event: github.Event{PRNumber: 42}}
	p := turnProgress{Target: &github.TurnContext{HeadSHA: strings.Repeat("a", 40)}, ReviewDiff: "+{{.Commit}}"}
	p.InputHeadSHA = p.Target.HeadSHA
	write("shared.md", "Start")
	write("output.md", "End")
	if _, err := buildPrompt(root, dir, turn, p); err == nil {
		t.Fatal("accepted a missing review template")
	}
	for _, version := range []string{"first", "edited"} {
		write("review.md", version+" {{.PRNumber}}\n{{.ReviewDiff}}")
		got, err := buildPrompt(root, dir, turn, p)
		if err != nil || got != "Start\n\n"+version+" 42\n+{{.Commit}}\n\nEnd\n" {
			t.Fatalf("unexpected prompt %q, error %v", got, err)
		}
	}
	for _, invalid := range []string{"  ", "{{", "{{.Typo}}"} {
		write("review.md", invalid)
		if _, err := buildPrompt(root, dir, turn, p); err == nil {
			t.Fatalf("accepted invalid template %q", invalid)
		}
	}
}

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
		prompt, err := buildPrompt(root, testPromptDir, turn, p)
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{project, p.InputHeadSHA, "#7", "change this", "inline", tc.command} {
			if !strings.Contains(prompt, want) {
				t.Fatal(want)
			}
		}
		if strings.Contains(prompt, "#3") != (turn.Event.PRNumber == 3) {
			t.Fatal("incorrect PR context")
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
		msg, err := buildPrompt(root, testPromptDir, turn, p)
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
	check("original", "@bot explain", "REPLIED")
	turn.Event.Comment.ThreadRootID = 0
	p.Target.Conversation = []github.Feedback{{ID: 7, Body: "general question"}}
	check("general question", "REPLIED")
	turn.Mode = "NOTICE"
	if _, err := buildPrompt(root, testPromptDir, turn, p); err == nil {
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
