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
