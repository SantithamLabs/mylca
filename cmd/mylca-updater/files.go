package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"

	spritesdk "github.com/superfly/sprites-go/v2"
)

const readConfigFile = `set -eu
[ ! -L "$1" ] || exit 1
[ -e "$1" ] || exit 44
[ -f "$1" ] && [ "$(wc -c < "$1")" -le 1048576 ] || exit 1
cat -- "$1"`

func (f flyTarget) readConfig(ctx context.Context, sprite, file string) ([]byte, error) {
	out, err := f.exec(ctx, sprite, nil, "/bin/sh", "-c", readConfigFile, "mylca-updater", file)
	var exit *spritesdk.ExitError
	if errors.As(err, &exit) && exit.ExitCode() == 44 {
		return nil, fs.ErrNotExist
	}
	return out, flyError(ctx, "read "+file+" on "+sprite, err)
}

const writeConfigFile = `set -eu
p=$1
mode=$2
if [ -L "$p" ] || [ -d "$p" ]; then exit 1; fi
umask 077
tmp=$(mktemp "$p.mylca-updater.XXXXXX")
trap 'rm -f -- "$tmp"' EXIT
cat > "$tmp"
printf '%s  %s\n' "$3" "$tmp" | sha256sum --check --status
chmod "$mode" "$tmp"
mv -f -- "$tmp" "$p"`

func (f flyTarget) writeConfig(ctx context.Context, sprite, file string, data []byte, root bool, mode string) error {
	args := []string{"/bin/sh", "-c", writeConfigFile, "mylca-updater", file, mode, fmt.Sprintf("%x", sha256.Sum256(data))}
	if root {
		args = append([]string{"sudo", "-n", "--"}, args...)
	}
	_, err := f.exec(ctx, sprite, bytes.NewReader(data), args...)
	return flyError(ctx, "write "+file+" on "+sprite, err)
}

func (f flyTarget) removeConfig(ctx context.Context, sprite, file string) error {
	_, err := f.exec(ctx, sprite, nil, "rm", "-f", "--", file)
	return flyError(ctx, "remove "+file+" on "+sprite, err)
}
