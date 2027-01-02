//go:build integration

package installer

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	spritesdk "github.com/superfly/sprites-go/v2"
)

func TestUploadBinaryStreamsOnTooLarge(t *testing.T) {
	payload := bytes.Repeat([]byte{0, 1, 2, 3, 4, 0xff, '\n'}, 1<<17)
	old := []byte("previous executable")
	for _, tc := range []struct {
		name     string
		truncate bool
	}{
		{name: "complete transfer replaces executable"},
		{name: "short transfer preserves executable", truncate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			src := filepath.Join(dir, "local-binary")
			dest := filepath.Join(dir, "worker-sidecar")
			if err := os.WriteFile(src, payload, 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(dest, old, 0755); err != nil {
				t.Fatal(err)
			}

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/sprites/worker-template/fs/write":
					if n, err := io.Copy(io.Discard, r.Body); err != nil || n != int64(len(payload)) {
						t.Errorf("file write sent %d bytes: %v", n, err)
					}
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusRequestEntityTooLarge)
					_, _ = io.WriteString(w, `{"error":"file_too_large","message":"File too large."}`)
				case "/sprites/worker-template/exec":
					argv := r.URL.Query()["cmd"]
					if len(argv) != 9 || !slices.Equal(argv[:5], []string{"sudo", "-n", "--", "/bin/bash", "-c"}) || argv[7] != "/usr/local/bin/worker-sidecar" {
						t.Errorf("unexpected install command: %q", argv)
						http.Error(w, "unexpected install command", http.StatusBadRequest)
						return
					}
					conn, err := websocket.Accept(w, r, nil)
					if err != nil {
						t.Error(err)
						return
					}
					defer conn.CloseNow()
					send := func(kind websocket.MessageType, data []byte) {
						if err := conn.Write(ctx, kind, data); err != nil {
							t.Error(err)
						}
					}
					send(websocket.MessageText, []byte(`{"type":"session_info","session_id":"upload","tty":false}`))
					var stdin bytes.Buffer
					for {
						kind, frame, err := conn.Read(ctx)
						if err != nil || kind != websocket.MessageBinary || len(frame) == 0 || (frame[0] != 0 && frame[0] != 4) {
							t.Errorf("invalid stdin frame: type=%v length=%d err=%v", kind, len(frame), err)
							return
						}
						if frame[0] == 4 {
							break
						}
						stdin.Write(frame[1:])
					}
					if tc.truncate && stdin.Len() > 0 {
						stdin.Truncate(stdin.Len() - 1)
					}
					// Run the received install script without sudo, at an isolated path.
					cmd := exec.CommandContext(ctx, argv[3], argv[4], argv[5], argv[6], dest, argv[8])
					cmd.Stdin = &stdin
					out, err := cmd.CombinedOutput()
					if err != nil {
						send(websocket.MessageBinary, append([]byte{2}, out...))
					}
					send(websocket.MessageText, []byte(`{"type":"exit","exit_code":`+strconv.Itoa(cmd.ProcessState.ExitCode())+`}`))
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()

			sc := spritesdk.NewClient(spritesdk.WithBaseURL(srv.URL), spritesdk.WithToken("test-token"))
			err := uploadBinary(ctx, sc, "worker-template", "worker-sidecar", src, nil, nil)
			want := payload
			if tc.truncate {
				want = old
				if err == nil || !strings.Contains(err.Error(), "incomplete binary transfer") {
					t.Fatalf("expected a short-transfer error, got %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(dest)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("installed bytes differ: got %d bytes, want %d: %v", len(got), len(want), err)
			}
			info, err := os.Stat(dest)
			if err != nil || info.Mode().Perm() != 0755 {
				t.Fatalf("installed file must be executable: %v, %v", info, err)
			}
			entries, err := os.ReadDir(dir)
			if err != nil || len(entries) != 2 {
				t.Fatalf("temporary upload was not removed: %v, %v", entries, err)
			}
		})
	}
}
