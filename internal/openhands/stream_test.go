//go:build integration

package openhands

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
)

// Local substitutes for the two streaming APIs. Agent Server owns model
// traffic and tool execution. No provider or credentials are involved.
type streams struct {
	t     *testing.T
	mu    sync.Mutex
	calls map[string]int
}

func (s *streams) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	data, err := io.ReadAll(r.Body)
	if err != nil {
		s.t.Error(err)
		return
	}
	model := "openai"
	switch {
	case r.URL.Path == "/v1/chat/completions":
	case r.URL.Path == "/api/v1/chat/completions":
		model = "openrouter"
		var request struct {
			Model  string `json:"model"`
			Stream bool   `json:"stream"`
		}
		if err := json.Unmarshal(data, &request); err != nil || request.Model != "openai/gpt-4.1-mini" || !request.Stream {
			s.t.Errorf("unexpected OpenRouter request model or stream flag: %+v (%v)", request, err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
	case strings.HasPrefix(r.URL.Path, "/v1beta/models/") && strings.HasSuffix(r.URL.Path, ":streamGenerateContent"):
		model = "gemini"
	default:
		s.t.Errorf("unexpected model path %s", r.URL.Path)
		w.WriteHeader(400)
		return
	}
	s.mu.Lock()
	s.calls[model]++
	n := s.calls[model]
	s.mu.Unlock()
	if n > 2 && model == "openai" {
		n -= 2
	}
	if n > 2 || !bytes.Contains(data, []byte("terminal")) {
		s.t.Errorf("unexpected %s request %d", model, n)
		w.WriteHeader(400)
		return
	}
	tool := "terminal"
	args := map[string]any{"command": "echo " + model + " >> calls.txt; echo tool-result-" + model}
	if n == 2 {
		if !bytes.Contains(data, []byte("tool-result-"+model)) {
			s.t.Error("missing tool result")
		}
		tool = "finish"
		args = map[string]any{"message": `{"outcome":"NO_CHANGES","summary":"` + model + `"}`}
	}
	w.Header().Set("Content-Type", "text/event-stream")
	emit := func(v any) {
		raw, _ := json.Marshal(v)
		fmt.Fprintf(w, "data: %s\n\n", raw)
		w.(http.Flusher).Flush()
	}
	if model == "gemini" {
		for i, part := range []any{map[string]string{"text": "Checking"}, map[string]any{"functionCall": map[string]any{"name": tool, "args": args}}} {
			candidate := map[string]any{"index": 0, "content": map[string]any{"role": "model", "parts": []any{part}}}
			if i == 1 {
				candidate["finishReason"] = "STOP"
			}
			emit(map[string]any{"candidates": []any{candidate}, "usageMetadata": map[string]int{"promptTokenCount": 10, "candidatesTokenCount": 5, "totalTokenCount": 15}})
		}
		return
	}
	chunk := func(delta any, reason any) {
		emit(map[string]any{"id": fmt.Sprint("chatcmpl-", n), "model": "gpt-4.1-mini", "created": 1700000000, "object": "chat.completion.chunk", "choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": reason}}})
	}
	chunk(map[string]string{"role": "assistant", "content": "Checking"}, nil)
	b, _ := json.Marshal(args)
	for i, fragment := range []string{string(b[:6]), string(b[6:])} {
		fn := map[string]any{"arguments": fragment}
		call := map[string]any{"index": 0, "function": fn}
		if i == 0 {
			fn["name"] = tool
			call["id"] = fmt.Sprint("call_", n)
			call["type"] = "function"
		}
		chunk(map[string]any{"tool_calls": []any{call}}, nil)
	}
	chunk(map[string]any{}, "tool_calls")
	fmt.Fprint(w, "data: [DONE]\n\n")
}

func TestPinnedStreams(t *testing.T) {
	s := localServer(t)
	gw := httptest.NewServer(&streams{t: t, calls: map[string]int{}})
	defer gw.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	defer cancel()
	var prior string
	for i, provider := range []string{"openai", "openai", "gemini", "openrouter"} {
		turn := fmt.Sprintf("turn-%d", i)
		t.Log("turn", turn, provider)
		m := LLM{"openai/gpt-4.1-mini", gw.URL + "/v1", "unused", "chat", true, true, "medium"}
		if i == 2 {
			if err := s.Stop(ctx); err != nil {
				t.Fatal(err)
			}
			m.Model = "gemini/gemini-2.5-flash"
			m.BaseURL = gw.URL + "/v1beta"
		}
		if provider == "openrouter" {
			var err error
			m, err = configure(
				config.Model{Provider: provider, Upstream: "openai/gpt-4.1-mini"},
				connectors.ModelGateway{BaseURL: gw.URL, Endpoints: json.RawMessage(`["/api/v1/chat/completions"]`)},
			)
			if err != nil {
				t.Fatal(err)
			}
		}
		gen, err := s.Ensure(ctx)
		if err != nil {
			t.Fatal(err)
		}
		id, err := s.Client.Bind(ctx, gen, m)
		if err != nil {
			t.Fatal(err)
		}
		if prior != "" && prior != id {
			t.Fatal("new conversation")
		}
		prior = id
		if err = s.Client.Submit(ctx, id, turn, "Run a local check and finish."); err != nil {
			t.Fatal(err)
		}
		var state Inspection
		for !state.Done && ctx.Err() == nil {
			time.Sleep(300 * time.Millisecond)
			state, err = s.Client.Inspect(ctx, id, turn)
			if err != nil {
				t.Fatal(err)
			}
		}
		if !strings.Contains(state.Output, provider) {
			t.Fatalf("%s status %+v", provider, state)
		}
		if i == 2 {
			priorTurn, err := s.Client.Inspect(ctx, id, "turn-0")
			if err != nil || !priorTurn.Found || !strings.Contains(priorTurn.Output, "openai") {
				t.Fatalf("wrong historical output %+v %v", priorTurn, err)
			}
		}
		if err = s.TerminateTools(ctx, provider); err != nil {
			t.Fatal(err)
		}
		if ok, err := s.VerifyToolsExited(ctx, provider); !ok || err != nil {
			t.Fatal("surviving tools", err)
		}
	}
	b, err := os.ReadFile(filepath.Join(s.Client.root, "project", "calls.txt"))
	if err != nil || string(b) != "openai\nopenai\ngemini\nopenrouter\n" {
		t.Fatal(string(b), err)
	}
}

// Exercise both provider protocols in plain go test, including in a fresh
// checkout with no Python environment. The opt-in test above replaces this
// consumer with the locked Agent Server and executes real terminal calls.
func TestLocalStreams(t *testing.T) {
	fixture := &streams{t: t, calls: map[string]int{}}
	srv := httptest.NewServer(fixture)
	defer srv.Close()
	for _, provider := range []string{"openai", "gemini"} {
		t.Run(provider, func(t *testing.T) {
			route := "/v1/chat/completions"
			if provider == "gemini" {
				route = "/v1beta/models/model:streamGenerateContent?alt=sse"
			}
			var executed int
			request := "terminal"
			for step := 0; step < 2; step++ {
				resp, err := srv.Client().Post(srv.URL+route, "application/json", strings.NewReader(request))
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				scan := bufio.NewScanner(resp.Body)
				var text, name, arguments string
				for scan.Scan() {
					line := strings.TrimPrefix(scan.Text(), "data: ")
					if line == "" || line == "[DONE]" {
						continue
					}
					var chunk struct {
						Choices []struct {
							Delta struct {
								Content string
								Calls   []struct {
									Function struct{ Name, Arguments string }
								} `json:"tool_calls"`
							}
						}
						Candidates []struct {
							Content struct {
								Parts []struct {
									Text         string
									FunctionCall struct {
										Name string
										Args json.RawMessage
									}
								}
							}
						}
					}
					if err = json.Unmarshal([]byte(line), &chunk); err != nil {
						t.Fatal(err)
					}
					for _, choice := range chunk.Choices {
						text += choice.Delta.Content
						for _, call := range choice.Delta.Calls {
							name += call.Function.Name
							arguments += call.Function.Arguments
						}
					}
					for _, candidate := range chunk.Candidates {
						for _, part := range candidate.Content.Parts {
							text += part.Text
							name += part.FunctionCall.Name
							arguments += string(part.FunctionCall.Args)
						}
					}
				}
				if scan.Err() != nil || text != "Checking" {
					t.Fatal(scan.Err(), text)
				}
				var args struct{ Command, Message string }
				if err = json.Unmarshal([]byte(arguments), &args); err != nil {
					t.Fatal(err)
				}
				switch name {
				case "terminal":
					if step != 0 || !strings.Contains(args.Command, "tool-result-"+provider) {
						t.Fatal(args)
					}
					executed++
					request = "terminal tool-result-" + provider
				case "finish":
					if step != 1 || executed != 1 || !strings.Contains(args.Message, provider) {
						t.Fatal(args)
					}
				default:
					t.Fatal(name)
				}
			}
		})
	}
}
