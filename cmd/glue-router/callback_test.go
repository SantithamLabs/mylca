package main

import (
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCallbackHandlerValidationAndWake(t *testing.T) {
	var notified []string
	h := newCallbackHandler(func(id string) {
		notified = append(notified, id)
	}, log.New(io.Discard, "", 0))

	// Valid wake hint returns 202 and records turn ID.
	req := httptest.NewRequest(http.MethodPost, "/internal/v1/turns/turn-123/notify", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted || len(notified) != 1 || notified[0] != "turn-123" {
		t.Fatalf("valid notify = %d notified=%v", rec.Code, notified)
	}

	// Reject query strings, non-empty bodies, credentials, and bad turn IDs.
	for _, tc := range []struct {
		name   string
		method string
		target string
		body   string
		header map[string]string
	}{
		{name: "query string", method: http.MethodPost, target: "/internal/v1/turns/turn-1/notify?x=1"},
		{name: "non-empty body", method: http.MethodPost, target: "/internal/v1/turns/turn-1/notify", body: `{"status":"COMPLETED"}`},
		{name: "authorization header", method: http.MethodPost, target: "/internal/v1/turns/turn-1/notify", header: map[string]string{"Authorization": "Bearer x"}},
		{name: "cookie header", method: http.MethodPost, target: "/internal/v1/turns/turn-1/notify", header: map[string]string{"Cookie": "a=b"}},
		{name: "invalid turn id", method: http.MethodPost, target: "/internal/v1/turns/.bad/notify"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var body io.Reader
			if tc.body != "" {
				body = strings.NewReader(tc.body)
			}
			r := httptest.NewRequest(tc.method, tc.target, body)
			for k, v := range tc.header {
				r.Header.Set(k, v)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", w.Code)
			}
		})
	}
	if len(notified) != 1 {
		t.Fatalf("invalid callbacks triggered notify: %v", notified)
	}
}
