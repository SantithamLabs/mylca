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
		done <- run(ctx, []string{"--port", "0", "--no-open"}, cliDeps{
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
		t.Fatalf("run returned error: %v", err)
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
		done <- run(ctx, []string{"--port", "0"}, cliDeps{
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
		t.Fatalf("run returned error: %v", err)
	}
}
