package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/github"
)

const assignment = `{
	"organization":{"id":42},
	"repository":{"id":123,"full_name":"org/project"},
	"action":"assigned","sender":{"login":"maintainer"},
	"issue":{"number":7,"body":"private issue text"},
	"assignee":{"login":"dev-helper"}
}`

func testConfig() config.Config {
	return config.Config{
		GitHubWebhookSecret: "local-test-secret",
		GitHubBotLogin:      "dev-helper",
		GitHubOrgID:         42,
	}
}

func webhookRequest(id, body string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/webhooks/github", strings.NewReader(body))
	req.Header = webhookHeaders(id, "issues", body)
	return req
}

func webhookHeaders(id, eventType, body string) http.Header {
	headers := make(http.Header)
	headers.Set("Content-Type", "application/json")
	headers.Set("X-GitHub-Delivery", id)
	headers.Set("X-GitHub-Event", eventType)
	mac := hmac.New(sha256.New, []byte(testConfig().GitHubWebhookSecret))
	mac.Write([]byte(body))
	headers.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	return headers
}

func TestPublicRoutesAndFiltering(t *testing.T) {
	wake := make(chan struct{}, 1)
	unexpectedWrite := func(context.Context, github.Event, time.Time) (bool, error) {
		t.Fatal("unexpected inbox write")
		return false, nil
	}
	handler := newPublicHandler(testConfig(), unexpectedWrite, wake, log.Default())
	unsigned := webhookRequest("unsigned", assignment)
	unsigned.Header.Del("X-Hub-Signature-256")
	tampered := webhookRequest("tampered", assignment)
	tampered.Body = io.NopCloser(strings.NewReader(assignment + "\n"))
	for _, test := range []struct {
		name string
		req  *http.Request
		want int
	}{
		{"missing signature", unsigned, http.StatusUnauthorized},
		{"tampered body", tampered, http.StatusUnauthorized},
		{"invalid JSON", webhookRequest("malformed", "{"), http.StatusBadRequest},
		{"other organization", webhookRequest("outside", strings.Replace(assignment, `"id":42`, `"id":43`, 1)), http.StatusOK},
		{"filtered sender", webhookRequest("self", strings.Replace(assignment, "maintainer", "DEV-HELPER", 1)), http.StatusOK},
		{"unsupported action", webhookRequest("opened", strings.Replace(assignment, "assigned", "opened", 1)), http.StatusOK},
		{"health", httptest.NewRequest("GET", "/healthz", nil), http.StatusNoContent},
		{"wrong method", httptest.NewRequest("GET", "/webhooks/github", nil), http.StatusMethodNotAllowed},
		{"private callback", httptest.NewRequest("POST", "/internal/v1/turns/123/notify", nil), http.StatusNotFound},
		{"private result", httptest.NewRequest("GET", "/internal/v1/turns/123/result", nil), http.StatusNotFound},
	} {
		t.Run(test.name, func(t *testing.T) {
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, test.req)
			if response.Code != test.want || len(wake) != 0 {
				t.Errorf("status = %d, wakes = %d, want %d and no wake", response.Code, len(wake), test.want)
			}
		})
	}
}

func TestWebhookWriteFailure(t *testing.T) {
	var logs bytes.Buffer
	wake := make(chan struct{}, 1)
	fail := func(context.Context, github.Event, time.Time) (bool, error) {
		return false, errors.New("storage error with private details")
	}
	handler := newPublicHandler(testConfig(), fail, wake, log.New(&logs, "", 0))
	response := httptest.NewRecorder()
	req := webhookRequest("failed-delivery", assignment)
	handler.ServeHTTP(response, req)
	if response.Code != http.StatusServiceUnavailable || len(wake) != 0 {
		t.Fatalf("failure status = %d, wakes = %d, want 503 and no wake", response.Code, len(wake))
	}
	if !strings.Contains(logs.String(), "failed-delivery") || !strings.Contains(logs.String(), "repo_id=123") {
		t.Error("failure log missing delivery or repository ID")
	}
	for _, sensitive := range []string{testConfig().GitHubWebhookSecret, req.Header.Get("X-Hub-Signature-256"), "private issue text", "private details"} {
		if strings.Contains(logs.String(), sensitive) || strings.Contains(response.Body.String(), sensitive) {
			t.Error("failure exposed sensitive details")
		}
	}
}

func TestWebhookCoalescesWakesWithoutWaiting(t *testing.T) {
	wake := make(chan struct{}, 1)
	record := func(context.Context, github.Event, time.Time) (bool, error) {
		return true, nil
	}
	handler := newPublicHandler(testConfig(), record, wake, log.Default())
	done := make(chan int, 2)
	go func() {
		for _, id := range []string{"first", "second"} {
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, webhookRequest(id, assignment))
			done <- response.Code
		}
	}()
	for range 2 {
		select {
		case status := <-done:
			if status != http.StatusAccepted {
				t.Errorf("status = %d, want 202", status)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("handler blocked on a sleeping scheduler")
		}
	}
	if len(wake) != 1 {
		t.Errorf("pending wakes = %d, want 1", len(wake))
	}
}
