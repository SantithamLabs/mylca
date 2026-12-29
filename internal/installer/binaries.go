package installer

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"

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
	if err := checkBinary(path); err != nil {
		return fmt.Errorf("%s binary: %w", name, err)
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = sc.Sprites.Files.Write(ctx, sprite, spritesdk.FileWriteParams{
		Path: "/usr/local/bin/" + name, Mode: spritesdk.Some("0755"), MkdirParents: spritesdk.Some(true),
	}, f)
	if err != nil {
		return fmt.Errorf("upload %s: %w", name, err)
	}
	return nil
}
