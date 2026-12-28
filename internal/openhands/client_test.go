package openhands

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestReconnect(t *testing.T) {
	var id string
	var posts int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case conversations:
			var data struct {
				ID string `json:"conversation_id"`
			}
			json.NewDecoder(r.Body).Decode(&data)
			id = data.ID
			posts++
		case conversations + "/" + id:
		case conversations + "/" + id + "/events/search":
			fmt.Fprint(w, `{"items":[{"source":"agent","action":{"kind":"FinishAction","message":"result"}},{"source":"user","kind":"MessageEvent","llm_message":{"content":[{"text":"[mylca turn t1]\nrequest"}]}}]}`)
			return
		default:
			t.Errorf("unexpected path %s", r.URL)
			w.WriteHeader(404)
			return
		}
		fmt.Fprintf(w, `{"id":%q,"execution_status":"finished"}`, id)
	}))
	defer server.Close()
	root := t.TempDir()
	for range 2 {
		c := New(root)
		c.base = server.URL
		got, err := c.Open(t.Context(), LLM{})
		if err != nil || got == "" || got != id {
			t.Fatal(got, err)
		}
		if state, err := c.Inspect(t.Context(), got, "t1"); err != nil || !state.Done || state.Output != "result" {
			t.Fatal(state, err)
		}
		if state, err := c.Inspect(t.Context(), got, "t2"); err != nil || state.Found {
			t.Fatal(state, err)
		}
	}
	if posts != 1 {
		t.Fatal(posts)
	}
}

func TestServerCommand(t *testing.T) {
	t.Setenv("OH_SECRET_KEY", "secret")
	t.Setenv("OH_SESSION_API_KEYS_1", "key")
	cmd := NewServer(New(t.TempDir())).command()
	if strings.Join(cmd.Args[1:], " ") != "--host 127.0.0.1 --port 8000" || strings.Contains(strings.Join(cmd.Env, " "), "OH_SECRET_KEY") || strings.Contains(strings.Join(cmd.Env, " "), "OH_SESSION_API_KEYS_") {
		t.Fatal("invalid server isolation")
	}
}

func localServer(t *testing.T) *Server {
	if os.Getenv("MYLCA_TEST_AGENT_SERVER") != "1" {
		t.Skip("enable pinned Agent Server with MYLCA_TEST_AGENT_SERVER=1")
	}
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "project"), 0700); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(New(root))
	s.port = l.Addr().(*net.TCPAddr).Port
	s.Client.base = "http://" + l.Addr().String()
	l.Close()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := s.Stop(ctx); err != nil {
			t.Error(err)
		}
		if t.Failed() {
			b, _ := os.ReadFile(filepath.Join(root, ".context", "agent.log"))
			t.Log(string(b[max(0, len(b)-2400):]))
		}
	})
	if _, err = s.Ensure(t.Context()); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestPinnedServer(t *testing.T) {
	s := localServer(t)
	ctx := t.Context()
	llm := LLM{"openai/gpt-4.1-mini", "http://127.0.0.1:1/v1", "unused", "chat", true, true}
	id, err := s.Client.Open(ctx, llm)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err = s.Restart(ctx, id); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Client.Open(ctx, llm); err != nil || got != id {
		t.Fatal(got, err)
	}
}
