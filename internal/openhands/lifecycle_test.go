//go:build integration

package openhands

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func TestSleepLostPromptAndRestart(t *testing.T) {
	var mu sync.Mutex
	var events []any
	var id string
	var sequence []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		var body struct {
			ID      string `json:"conversation_id"`
			Content []struct{ Text string }
			LLM     LLM
		}
		if r.Method == "POST" {
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
		}
		switch r.URL.Path {
		case conversations:
			id = body.ID
			sequence = append(sequence, "create")
		case conversations + "/" + id:
		case conversations + "/" + id + "/switch_llm":
			sequence = append(sequence, "switch "+body.LLM.Model)
			fmt.Fprint(w, `{"success":true}`)
			return
		case conversations + "/" + id + "/events":
			text := body.Content[0].Text
			sequence = append(sequence, "prompt")
			events = append([]any{
				map[string]any{"kind": "ActionEvent", "source": "agent", "action": map[string]string{"kind": "FinishAction", "message": "finished " + text}},
				map[string]any{"source": "user", "kind": "MessageEvent", "llm_message": map[string]any{"content": body.Content}},
			}, events...)
			w.WriteHeader(502)
			return
		case conversations + "/" + id + "/events/search":
			json.NewEncoder(w).Encode(map[string]any{"items": events})
			return
		default:
			t.Errorf("unexpected route %s", r.URL)
			w.WriteHeader(404)
			return
		}
		fmt.Fprintf(w, `{"id":%q,"execution_status":"finished"}`, id)
	}))
	defer server.Close()
	root := t.TempDir()
	c := New(root)
	c.base = server.URL
	var first string
	for i, turn := range []string{"initial", "followup", "switched", "restart"} {
		llm := LLM{Model: "gemini/model"}
		if i >= 2 {
			llm.Model = "openai/model"
		}
		if i == 3 {
			c = New(root)
			c.base = server.URL
		}
		got, err := c.Bind(t.Context(), 1, llm)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = got
		} else if got != first {
			t.Fatal("lost history")
		}
		if err = c.Submit(t.Context(), got, turn, "check"); err == nil {
			t.Fatal("expected lost response")
		}
		state, err := c.Inspect(t.Context(), got, turn)
		if err != nil || !state.Done || state.Output != "finished "+marker(turn)+"check" {
			t.Fatal(state, err)
		}
	}
	c = New(t.TempDir())
	c.base = server.URL
	if fresh, err := c.Open(t.Context(), LLM{}); err != nil || fresh == first {
		t.Fatal(fresh, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(events) != 8 || strings.Join(sequence, ",") != "create,prompt,prompt,switch openai/model,prompt,switch openai/model,prompt,create" {
		t.Fatal(sequence)
	}
}

func TestServerIgnoresReusedPID(t *testing.T) {
	other := exec.Command("sleep", "60")
	other.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := other.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		other.Process.Kill()
		other.Wait()
	})

	s := NewServer(New(t.TempDir()))
	if err := os.MkdirAll(filepath.Dir(s.pidPath()), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.pidPath(), []byte(strconv.Itoa(other.Process.Pid)), 0600); err != nil {
		t.Fatal(err)
	}
	if exited, err := s.VerifyExited(t.Context()); err != nil || !exited {
		t.Fatalf("previous Agent Server not recognized as gone: exited=%t, err=%v", exited, err)
	}
	if err := s.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := other.Process.Signal(syscall.Signal(0)); err != nil {
		t.Fatalf("unrelated process was signaled: %v", err)
	}

	// An occupied Agent Server port still blocks startup; a stale PID does
	// not give the sidecar ownership of the listener.
	ready := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"status":"ready"}`)
	}))
	defer ready.Close()
	s.Client.base = ready.URL
	if _, err := s.Ensure(t.Context()); err == nil || err.Error() != "unmanaged Agent Server" {
		t.Fatalf("startup accepted an unmanaged Agent Server: %v", err)
	}
}

func TestServerIgnoresReusedPIDOutsideOwnProcessGroup(t *testing.T) {
	s := NewServer(New(t.TempDir()))
	serverArgs := []string{"agent-server", "--host", "127.0.0.1", "--port", strconv.Itoa(s.port)}
	// Keep the decoy alive with a matching command line but no group of its own.
	other := exec.Command("sh", append([]string{"-c", "printf .; read -r line"}, serverArgs...)...)
	input, err := other.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	output, err := other.StdoutPipe()
	if err != nil {
		input.Close()
		t.Fatal(err)
	}
	if err := other.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		input.Close()
		other.Wait()
	})

	// Start can return before Linux makes the new command line visible to ps.
	var ready [1]byte
	if _, err := io.ReadFull(output, ready[:]); err != nil {
		t.Fatalf("waiting for decoy shell: %v", err)
	}

	pid := other.Process.Pid
	if pgid, err := syscall.Getpgid(pid); err != nil || pgid == pid {
		t.Fatalf("decoy must not be a process-group leader: pid=%d, pgid=%d, err=%v", pid, pgid, err)
	}
	pidText := strconv.Itoa(pid)
	out, err := exec.Command("ps", "-p", pidText, "-o", "command=").Output()
	if err != nil || !strings.Contains(string(out), strings.Join(serverArgs, " ")) {
		t.Fatalf("decoy must match the Agent Server command: command=%q, err=%v", out, err)
	}
	if err := os.MkdirAll(filepath.Dir(s.pidPath()), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.pidPath(), []byte(pidText), 0600); err != nil {
		t.Fatal(err)
	}
	if exited, err := s.VerifyExited(t.Context()); err != nil || !exited {
		t.Fatalf("reused PID accepted as the Agent Server: exited=%t, err=%v", exited, err)
	}
}

func TestStopStuckTools(t *testing.T) {
	s := NewServer(New(t.TempDir()))
	if err := os.MkdirAll(filepath.Dir(s.pidPath()), 0700); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("sh", "-c", "sleep 60 & wait")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	s.pid = cmd.Process.Pid
	go cmd.Wait()
	t.Cleanup(func() {
		if s.pid != 0 {
			syscall.Kill(-s.pid, syscall.SIGKILL)
		}
	})
	if err := os.WriteFile(s.pidPath(), []byte(strconv.Itoa(s.pid)), 0600); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	deadline := time.Now().Add(3 * time.Second)
	for {
		ok, err := s.VerifyToolsExited(ctx, "timed-out")
		if err != nil || time.Now().After(deadline) {
			t.Fatal("missing tool", err)
		}
		if !ok {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := s.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.VerifyToolsExited(ctx, "timed-out"); err != nil || !ok {
		t.Fatal(err)
	}
}

func TestSavedMessageWithoutActiveRun(t *testing.T) {
	const id = "eb2bc99e-138e-45d9-af51-92bcdda5ee55"
	var runs int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case conversations + "/" + id:
			fmt.Fprintf(w, `{"id":%q,"execution_status":"paused"}`, id)
		case conversations + "/" + id + "/events/search":
			fmt.Fprint(w, `{"items":[{"source":"user","kind":"MessageEvent","llm_message":{"content":[{"text":"[mylca turn saved]\nwork"}]}}]}`)
		case conversations + "/" + id + "/run":
			runs++
			fmt.Fprint(w, `{"success":true}`)
		default:
			t.Errorf("unexpected replay %s", r.URL)
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	c := New(t.TempDir())
	c.base = server.URL
	state, err := c.Inspect(t.Context(), id, "saved")
	if err != nil || !state.NeedsRun || !state.Found || state.Done {
		t.Fatal(state, err)
	}
	if err = c.Resume(t.Context(), id); err != nil || runs != 1 {
		t.Fatal(runs, err)
	}
}
