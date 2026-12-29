package installer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	spritesdk "github.com/superfly/sprites-go/v2"
)

func checkBinary(path string) error {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
		return fmt.Errorf("expected a non-empty regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	return f.Close()
}

func buildLinux(ctx context.Context, name, arch, dest string) error {
	cmd := exec.CommandContext(ctx, "go", "build", "-o", dest, "./cmd/"+name)
	cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH="+arch, "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("build %s: %w: %s", name, err, out)
	}
	return nil
}

func uploadBinary(ctx context.Context, sc *spritesdk.Client, sprite, name, path string, run SpriteExecFunc, build func(context.Context, string, string, string) error) error {
	if path == "" {
		var arch string
		if err := run(ctx, sc, sprite, "uname -m", func(line string) {
			switch line {
			case "x86_64":
				arch = "amd64"
			case "aarch64":
				arch = "arm64"
			}
		}); err != nil {
			return fmt.Errorf("detect Sprite architecture: %w", err)
		}
		if arch == "" {
			return fmt.Errorf("unsupported Sprite architecture on %s", sprite)
		}
		dir, err := os.MkdirTemp("", "mylca-build-*")
		if err != nil {
			return err
		}
		defer os.RemoveAll(dir)
		path = filepath.Join(dir, name)
		if err := build(ctx, name, arch, path); err != nil {
			return err
		}
	}
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("%s binary: %w", name, err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("%s binary: %w", name, err)
	}
	if !info.Mode().IsRegular() || info.Size() == 0 {
		return fmt.Errorf("%s binary: expected a non-empty regular file", name)
	}

	dest := "/usr/local/bin/" + name
	// An independent reader keeps the SDK's HTTP request from closing f or
	// advancing the offset we need if the file endpoint rejects the upload.
	_, err = sc.Sprites.Files.Write(ctx, sprite, spritesdk.FileWriteParams{
		Path: dest, Mode: spritesdk.Some("0755"), MkdirParents: spritesdk.Some(true),
	}, io.NewSectionReader(f, 0, info.Size()))
	if err == nil {
		return nil
	}
	var apiErr *spritesdk.Error
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusRequestEntityTooLarge {
		return fmt.Errorf("upload %s: %w", name, err)
	}

	// Exec streams stdin in frames instead of sending one file-write request.
	cmd := sc.Sprites.Exec.Command(sprite, "sudo", "-n", "--", "/bin/bash", "-c",
		installStreamedBinary, "mylca-install", dest, strconv.FormatInt(info.Size(), 10))
	cmd.Stdin = io.NewSectionReader(f, 0, info.Size())
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.RunStreaming(ctx); err != nil {
		if detail := strings.TrimSpace(stderr.String()); detail != "" {
			return fmt.Errorf("stream %s after file upload returned HTTP 413: %w: %s", name, err, detail)
		}
		return fmt.Errorf("stream %s after file upload returned HTTP 413: %w", name, err)
	}
	return nil
}

// Keep the old executable in place until the complete replacement is ready.
const installStreamedBinary = `set -euo pipefail
dest=$1
mkdir -p -- "$(dirname -- "$dest")"
tmp=$(mktemp "${dest}.XXXXXX")
trap 'rm -f -- "$tmp"' EXIT
cat >"$tmp"
size=$(wc -c <"$tmp")
if (( size != $2 )); then
  printf 'incomplete binary transfer: expected %s bytes, got %s\n' "$2" "$size" >&2
  exit 1
fi
chmod 0755 "$tmp"
test ! -d "$dest"
mv -f -- "$tmp" "$dest"
`
