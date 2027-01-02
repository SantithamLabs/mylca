//go:build integration

package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestWorkspaceReuse(t *testing.T) {
	tools := &fakeProcessManager{}
	w := workspaceManager{t.TempDir(), tools}
	if err := writeFileAtomic(filepath.Join(w.root, ".project-turn"), []byte("old")); err != nil {
		t.Fatal(err)
	}
	tools.setExited(true)
	if w.reusable(t.Context(), "new") == nil {
		t.Fatal("no result")
	}
	if err := writeFileAtomic(filepath.Join(w.root, ".turns", "old", "result.json"), []byte(`{"turn_id":"old"}`)); err != nil {
		t.Fatal(err)
	}
	tools.setExited(false)
	if w.reusable(t.Context(), "new") == nil {
		t.Fatal("live tool")
	}
	tools.setExited(true)
	if err := w.reusable(t.Context(), "new"); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(w.root, "project", "edit")
	if err := writeFileAtomic(path, []byte("edit")); err != nil {
		t.Fatal(err)
	}
	if err := w.finish(t.Context(), dispatch{TurnID: "old", Mode: "REVIEW"}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("review edits remain")
	}
}
