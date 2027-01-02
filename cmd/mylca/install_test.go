//go:build integration

package main

import (
	"bytes"
	"context"
	"log"
	"strings"
	"sync"
	"testing"
	"time"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestRunRespectsNoOpenAndExitsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var stdout syncBuffer
	opened := false

	done := make(chan error, 1)
	go func() {
		done <- runInstall(ctx, []string{"--port", "0", "--no-open"}, cliDeps{
			stdout: &stdout,
			logger: log.New(&bytes.Buffer{}, "", 0),
			openURL: func(string) error {
				opened = true
				return nil
			},
		})
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(stdout.String(), "http://127.0.0.1:") {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()

	if err := <-done; err != nil {
		t.Fatalf("runInstall returned error: %v", err)
	}
	if opened {
		t.Fatalf("expected --no-open to suppress browser launch")
	}
	if !strings.Contains(stdout.String(), "http://127.0.0.1:") {
		t.Fatalf("expected startup URL in stdout, got %q", stdout.String())
	}
}

func TestRunOpensBrowserByDefault(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var stdout bytes.Buffer
	openedCh := make(chan string, 1)

	done := make(chan error, 1)
	go func() {
		done <- runInstall(ctx, []string{"--port", "0"}, cliDeps{
			stdout: &stdout,
			logger: log.New(&bytes.Buffer{}, "", 0),
			openURL: func(u string) error {
				openedCh <- u
				return nil
			},
		})
	}()

	select {
	case openedURL := <-openedCh:
		if !strings.HasPrefix(openedURL, "http://127.0.0.1:") {
			t.Fatalf("opened non-loopback URL %q", openedURL)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for browser open callback")
	}
	cancel()

	if err := <-done; err != nil {
		t.Fatalf("runInstall returned error: %v", err)
	}
}

func TestRunPrintsTokenHintOnlyWhenFlyAPITokenUnset(t *testing.T) {
	runOnce := func(token string) string {
		t.Helper()
		ctx, cancel := context.WithCancel(context.Background())
		var stdout syncBuffer
		done := make(chan error, 1)
		go func() {
			done <- runInstall(ctx, []string{"--port", "0", "--no-open"}, cliDeps{
				stdout: &stdout,
				logger: log.New(&bytes.Buffer{}, "", 0),
				lookupEnv: func(k string) (string, bool) {
					if k == "FLY_API_TOKEN" && token != "" {
						return token, true
					}
					return "", false
				},
			})
		}()

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if strings.Contains(stdout.String(), "http://127.0.0.1:") {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("runInstall returned error: %v", err)
		}
		return stdout.String()
	}

	unsetOut := runOnce("")
	if !strings.Contains(unsetOut, `export FLY_API_TOKEN="$(fly tokens create org --org ORG --expiry 1h)"`) {
		t.Fatalf("expected token creation command in stdout when unset, got:\n%s", unsetOut)
	}

	setOut := runOnce("FlyV1 fm2_example")
	if strings.Contains(setOut, "FLY_API_TOKEN is not set") {
		t.Fatalf("did not expect token hint when FLY_API_TOKEN is set, got:\n%s", setOut)
	}
}
