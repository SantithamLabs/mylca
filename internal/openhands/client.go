package openhands

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
)

const Origin = "http://127.0.0.1:8000"
const conversations = "/api/conversations"

// Client has one owner, the serial Worker turn loop. Only the UUID survives
// a process restart. Neither provider configuration nor prompts go in state.
type Client struct {
	bound      LLM
	generation uint64
	root, base string
	http       *http.Client
}

func New(root string) *Client {
	return &Client{root: root, base: Origin, http: &http.Client{Transport: &http.Transport{}, Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}

func (c *Client) call(ctx context.Context, route string, in, out any) error {
	method := http.MethodGet
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+route, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return errors.New("Agent Server unavailable")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("Agent Server HTTP %d", resp.StatusCode)
	}
	if out != nil && json.NewDecoder(io.LimitReader(resp.Body, 32<<20)).Decode(out) != nil {
		return errors.New("invalid Agent Server response")
	}
	return nil
}

func (c *Client) Ready(ctx context.Context) bool {
	var r struct{ Status string }
	return c.call(ctx, "/ready", nil, &r) == nil && r.Status == "ready"
}

type state struct {
	ID      string `json:"conversation_id"`
	Created bool   `json:"created"`
}

func (c *Client) state() (state, error) {
	b, err := os.ReadFile(filepath.Join(c.root, ".context", "state.json"))
	if errors.Is(err, os.ErrNotExist) {
		return state{}, nil
	}
	var s state
	if err != nil || json.Unmarshal(b, &s) != nil || uuid.Validate(s.ID) != nil {
		return state{}, errors.New("invalid conversation state")
	}
	return s, nil
}
func (c *Client) save(s state) error {
	dir := filepath.Join(c.root, ".context")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".state-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(s)
	if err == nil {
		err = f.Sync()
	}
	if e := f.Close(); err == nil {
		err = e
	}
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), filepath.Join(dir, "state.json")); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

type info struct {
	ID     string `json:"id"`
	Status string `json:"execution_status"`
}

func (c *Client) get(ctx context.Context, id string) (info, error) {
	var r info
	if uuid.Validate(id) != nil {
		return r, errors.New("invalid conversation ID")
	}
	if err := c.call(ctx, conversations+"/"+id, nil, &r); err != nil {
		return r, err
	}
	if r.ID != id || r.Status == "" {
		return r, errors.New("conversation mismatch")
	}
	return r, nil
}

// Reserve an ID before POST. Retrying creation with that same ID resumes
// the conversation even if the first response was lost. Send no prompt yet.
func (c *Client) Open(ctx context.Context, llm LLM) (string, error) {
	s, err := c.state()
	if err != nil {
		return "", err
	}
	if s.Created {
		_, err = c.get(ctx, s.ID)
		return s.ID, err
	}
	if s.ID == "" {
		s.ID = uuid.NewString()
		if err = c.save(s); err != nil {
			return "", err
		}
	}
	var r info
	err = c.call(ctx, conversations, map[string]any{
		"conversation_id": s.ID,
		"autotitle":       false,
		"workspace":       map[string]string{"working_dir": filepath.Join(c.root, "project")},
		"agent_settings": map[string]any{"llm": llm, "tools": []any{
			map[string]any{"name": "terminal", "params": map[string]string{"terminal_type": "subprocess"}},
			map[string]string{"name": "file_editor"}, map[string]string{"name": "task_tracker"},
		}},
	}, &r)
	if err != nil {
		return "", err
	}
	if r.ID != s.ID {
		return "", errors.New("unexpected conversation ID")
	}
	s.Created = true
	return s.ID, c.save(s)
}

func marker(turn string) string { return "[mylca turn " + turn + "]\n" }
func (c *Client) send(ctx context.Context, path string, body any) error {
	var ack struct{ Success bool }
	if err := c.call(ctx, path, body, &ack); err != nil {
		return err
	}
	if !ack.Success {
		return errors.New("Agent Server did not confirm operation")
	}
	return nil
}

func (c *Client) Submit(ctx context.Context, id, turn, prompt string) error {
	if uuid.Validate(id) != nil {
		return errors.New("invalid conversation ID")
	}
	return c.send(ctx, conversations+"/"+id+"/events", map[string]any{
		"role": "user", "run": true, "content": []any{map[string]string{"type": "text", "text": marker(turn) + prompt}},
	})
}

type Inspection struct {
	Found, Done, NeedsRun bool
	Output                string
}

type event struct {
	Source, Kind string
	Message      struct{ Content []struct{ Text string } } `json:"llm_message"`
	Action       struct{ Kind, Message string }
}

// Walk newest first and stop at this turn's user message. Never associate a
// previous turn's final answer with a newly accepted or interrupted prompt.
func (c *Client) Inspect(ctx context.Context, id, turn string) (Inspection, error) {
	var result Inspection
	status, err := c.get(ctx, id)
	if err != nil {
		return result, err
	}
	next := ""
	seen := map[string]bool{}
	for !seen[next] {
		seen[next] = true
		var page struct {
			Items []event
			Next  string `json:"next_page_id"`
		}
		route := conversations + "/" + id + "/events/search?sort_order=TIMESTAMP_DESC"
		if next != "" {
			route += "&page_id=" + url.QueryEscape(next)
		}
		if err = c.call(ctx, route, nil, &page); err != nil {
			return result, err
		}
		if page.Items == nil {
			return result, errors.New("incomplete event history")
		}
		for _, ev := range page.Items {
			var text string
			for _, part := range ev.Message.Content {
				text += part.Text
			}
			if ev.Source == "user" && ev.Kind == "MessageEvent" && strings.HasPrefix(text, marker(turn)) {
				result.Found = true
				switch status.Status {
				case "paused", "idle":
					result.NeedsRun = result.Output == ""
				case "finished":
					result.Done = result.Output != ""
				case "error", "stuck":
					result.Done = true
					result.Output = ""
				}
				return result, nil
			}
			if ev.Source == "user" && ev.Kind == "MessageEvent" && strings.HasPrefix(text, "[mylca turn ") {
				result.Output = ""
			}
			if ev.Source == "agent" && result.Output == "" {
				if ev.Action.Kind == "FinishAction" {
					result.Output = ev.Action.Message
				}
				if ev.Kind == "MessageEvent" {
					result.Output = text
				}
			}
		}
		if page.Next == "" {
			return Inspection{}, nil
		}
		next = page.Next
	}
	return Inspection{}, errors.New("repeated event page")
}

// Bind only caches a confirmed binding for the life of this server process.
// After a lost response the next bind must explicitly reapply the selection.
func (c *Client) Bind(ctx context.Context, generation uint64, llm LLM) (string, error) {
	before, err := c.state()
	if err != nil {
		return "", err
	}
	id, err := c.Open(ctx, llm)
	if err != nil {
		return "", err
	}
	if before.ID != "" && (generation != c.generation || c.bound != llm) {
		c.bound = LLM{}
		if err = c.send(ctx, conversations+"/"+id+"/switch_llm", map[string]LLM{"llm": llm}); err != nil {
			return "", err
		}
	}
	c.bound, c.generation = llm, generation
	return id, nil
}

// Resume runs a message already in the journal. A capacity rejection or
// server restart can leave the message saved without an active agent loop.
func (c *Client) Resume(ctx context.Context, id string) error {
	if uuid.Validate(id) != nil {
		return errors.New("invalid conversation ID")
	}
	return c.send(ctx, conversations+"/"+id+"/run", struct{}{})
}
