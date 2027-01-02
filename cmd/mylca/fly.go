package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/dkh/mylca/internal/installer"
	spritesdk "github.com/superfly/sprites-go/v2"
)

// spriteAPI keeps the rollout independent of the transport and usable in tests.
type spriteAPI interface {
	exec(ctx context.Context, sprite string, input io.Reader, args ...string) ([]byte, error)
	requireRole(ctx context.Context, sprite, role string) error
	service(ctx context.Context, sprite, name, program string) (service, error)
	setEnv(ctx context.Context, sprite, name string, original service, env map[string]string) error
	mintToken(ctx context.Context, env string, params spritesdk.TokenCreateParams) (*spritesdk.CreatedToken, error)
	childTokenID(ctx context.Context, token string) (string, error)
	revokeToken(ctx context.Context, id string) error
	start(ctx context.Context, sprite string) error
	coldStop(ctx context.Context, sprite string) error
	serviceAction(ctx context.Context, sprite, verb, name string) error
	checkpoint(ctx context.Context, sprite, comment string) (string, error)
	sweepers(ctx context.Context, sprite string) ([]string, error)
	setSweeper(ctx context.Context, sprite, name string, enabled bool) error
}

type flyTarget struct{ spriteAPI }

type sdkSprites struct {
	client *spritesdk.Client
	fly    *installer.FlyClient
}

func newSDKSprites(fly *installer.FlyClient, org string) sdkSprites {
	return sdkSprites{client: fly.SpritesForOrg(org), fly: fly}
}

// SDK errors and stream payloads can echo service environment values. Do not
// include those bodies in updater output.
func flyError(ctx context.Context, op string, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return fmt.Errorf("%s: %w", op, ctx.Err())
	}
	var apiErr *spritesdk.Error
	if errors.As(err, &apiErr) {
		if apiErr.StatusCode == 401 || apiErr.StatusCode == 403 {
			return fmt.Errorf("%s: Fly returned HTTP %d; check that FLY_API_TOKEN is a Sprites management token for --org", op, apiErr.StatusCode)
		}
		return fmt.Errorf("%s: Fly returned HTTP %d", op, apiErr.StatusCode)
	}
	var exit *spritesdk.ExitError
	if errors.As(err, &exit) {
		return fmt.Errorf("%s: exit status %d", op, exit.ExitCode())
	}
	return fmt.Errorf("%s failed (%T)", op, err)
}

func (s sdkSprites) exec(ctx context.Context, sprite string, input io.Reader, args ...string) ([]byte, error) {
	cmd := s.client.Sprites.Exec.Command(sprite, args[0], args[1:]...)
	if input == nil {
		return cmd.Output(ctx, 90*time.Second)
	}
	var out bytes.Buffer
	cmd.Stdin, cmd.Stdout = input, &out
	err := cmd.RunStreaming(ctx)
	return out.Bytes(), err
}

func (s sdkSprites) requireRole(ctx context.Context, sprite, role string) error {
	info, err := s.client.Sprites.Get(ctx, sprite)
	if err != nil {
		return flyError(ctx, "inspect "+sprite, err)
	}
	if info.Name != sprite || (info.Backend != "" && info.Backend != spritesdk.SpriteBackendSprites2) || !slices.Contains(info.Labels, "role="+role) {
		return fmt.Errorf("%s is not a Sprites 2 %s", sprite, role)
	}
	return nil
}

func (f flyTarget) arch(ctx context.Context, sprite string) (string, error) {
	out, err := f.exec(ctx, sprite, nil, "uname", "-m")
	if err != nil {
		return "", flyError(ctx, "detect architecture on "+sprite, err)
	}
	switch strings.TrimSpace(string(out)) {
	case "x86_64", "amd64":
		return "amd64", nil
	case "aarch64", "arm64":
		return "arm64", nil
	default:
		return "", fmt.Errorf("unsupported architecture on %s: %q", sprite, strings.TrimSpace(string(out)))
	}
}

type service struct {
	definition                    spritesdk.ServiceDefinition
	env                           map[string]string
	executable, desired, exposure string
	port                          int
}

func (s sdkSprites) service(ctx context.Context, sprite, name, program string) (service, error) {
	result, err := s.client.Sprites.Services.Get(ctx, sprite, name)
	if err != nil {
		return service{}, flyError(ctx, "inspect service "+sprite+"/"+name, err)
	}
	status := result.Data
	p, e := status.Process, status.Endpoint
	if p == nil || len(p.Argv) == 0 || !path.IsAbs(p.Argv[0]) || path.Base(p.Argv[0]) != program ||
		e == nil || e.Port == nil || e.Protocol != spritesdk.ServiceProtocolHTTP || *e.Port <= 0 || *e.Port > 65535 {
		return service{}, fmt.Errorf("%s/%s is not an installed %s HTTP service", sprite, name, program)
	}
	definition := spritesdk.ServiceDefinition{
		Description: status.Description, DesiredState: status.DesiredState, Process: p,
		Endpoint: &spritesdk.ServiceEndpoint{Port: e.Port, Protocol: e.Protocol}, Needs: status.Needs,
		Restart: status.Restart, StopGraceMs: status.StopGraceMs, StopSignal: status.StopSignal,
	}
	return service{definition: definition, env: p.Env, desired: string(status.DesiredState), exposure: string(status.Exposure), executable: p.Argv[0], port: int(*e.Port)}, nil
}

func (s sdkSprites) setEnv(ctx context.Context, sprite, name string, original service, env map[string]string) error {
	params := original.definition.ToParams()
	process, _ := params.Process.Get()
	process.Env = spritesdk.Some(env)
	params.Process = spritesdk.Some(process)
	st, err := s.client.Sprites.Services.Set(ctx, sprite, name, params, spritesdk.WithMaxRetries(0))
	return flyError(ctx, "update service "+sprite+"/"+name, drain(st, err))
}

func (s sdkSprites) mintToken(ctx context.Context, env string, params spritesdk.TokenCreateParams) (*spritesdk.CreatedToken, error) {
	token, err := s.client.Tokens.Create(ctx, params, spritesdk.WithMaxRetries(0))
	if err != nil {
		return nil, fmt.Errorf("%w; rotation requires a Sprites management token that can mint and revoke child tokens", flyError(ctx, "mint "+env, err))
	}
	return token, nil
}

func (s sdkSprites) childTokenID(ctx context.Context, token string) (string, error) {
	return s.fly.SpritesChildTokenID(ctx, token)
}

func (s sdkSprites) revokeToken(ctx context.Context, id string) error {
	return flyError(ctx, fmt.Sprintf("revoke token %q", id), s.client.Tokens.Revoke(ctx, id))
}

func drain[T any](st *spritesdk.Stream[T], err error) error {
	if err != nil {
		return err
	}
	defer st.Close()
	for st.Next() {
	}
	return st.Err()
}

func (s sdkSprites) start(ctx context.Context, sprite string) error {
	st, err := s.client.Sprites.Start(ctx, sprite, spritesdk.SpriteStartParams{}, spritesdk.WithMaxRetries(0))
	return flyError(ctx, "start "+sprite, drain(st, err))
}

func (s sdkSprites) coldStop(ctx context.Context, sprite string) error {
	st, err := s.client.Sprites.Stop(ctx, sprite, spritesdk.SpriteStopParams{Cold: spritesdk.Some(true)}, spritesdk.WithMaxRetries(0))
	return flyError(ctx, "cold stop "+sprite, drain(st, err))
}

func (s sdkSprites) serviceAction(ctx context.Context, sprite, verb, name string) error {
	services := s.client.Sprites.Services
	act := services.Restart
	switch verb {
	case "start":
		act = services.Start
	case "stop":
		act = services.Stop
	}
	st, err := act(ctx, sprite, name, spritesdk.WithMaxRetries(0))
	return flyError(ctx, verb+" service "+sprite+"/"+name, drain(st, err))
}

func (s sdkSprites) checkpoint(ctx context.Context, sprite, comment string) (string, error) {
	st, err := s.client.Sprites.Checkpoints.Create(ctx, sprite, spritesdk.CheckpointCreateParams{Comment: spritesdk.Some(comment)}, spritesdk.WithMaxRetries(0))
	if err != nil {
		return "", flyError(ctx, "checkpoint "+sprite, err)
	}
	defer st.Close()
	var id string
	var complete bool
	for st.Next() {
		if e, ok := st.Current().(*spritesdk.CheckpointProgressEvent); ok {
			if e.Type == "info" && e.Data != nil {
				if value, ok := strings.CutPrefix(strings.TrimSpace(*e.Data), "ID:"); ok {
					id = strings.TrimSpace(value)
				}
			}
			complete = complete || e.Type == "complete"
		}
	}
	if err := st.Err(); err != nil {
		return "", flyError(ctx, "checkpoint "+sprite, err)
	}
	if !complete || !slug.MatchString(id) || id == "Current" {
		return "", errors.New("Fly did not confirm a new checkpoint ID")
	}
	return id, nil
}

func (s sdkSprites) sweepers(ctx context.Context, sprite string) ([]string, error) {
	result, err := s.client.Sprites.Automations.List(ctx, sprite)
	if err != nil {
		return nil, flyError(ctx, "list automations on "+sprite, err)
	}
	var enabled []string
	for _, a := range result.Data {
		if a.Enabled && slices.Contains(a.Action.Argv, "--sweep-once") {
			enabled = append(enabled, a.Name)
		}
	}
	return enabled, nil
}

func (s sdkSprites) setSweeper(ctx context.Context, sprite, name string, enabled bool) error {
	_, err := s.client.Sprites.Automations.Update(ctx, sprite, name, spritesdk.AutomationParams{Enabled: spritesdk.Some(enabled)}, spritesdk.WithMaxRetries(0))
	return flyError(ctx, "update automation "+sprite+"/"+name, err)
}

const installBinary = `set -eu
p=$1
backup=$p.mylca.previous
test -f "$p" && test ! -L "$p"
tmp=$(mktemp "$p.mylca.XXXXXX")
saved=$(mktemp "$p.mylca.XXXXXX")
trap 'rm -f -- "$tmp" "$saved"' EXIT
cat > "$tmp"
printf '%s  %s\n' "$2" "$tmp" | sha256sum --check --status
chmod 0755 "$tmp"
cp -p -- "$p" "$saved"
mv -f -- "$saved" "$backup"
mv -f -- "$tmp" "$p"`

func (f flyTarget) install(ctx context.Context, sprite, dest, file string) error {
	in, err := os.Open(file)
	if err != nil {
		return err
	}
	defer in.Close()
	hash := sha256.New()
	if _, err := io.Copy(hash, in); err != nil {
		return err
	}
	if _, err := in.Seek(0, io.SeekStart); err != nil {
		return err
	}
	_, err = f.exec(ctx, sprite, in, "sudo", "-n", "--", "/bin/sh", "-c", installBinary, "mylca", dest, fmt.Sprintf("%x", hash.Sum(nil)))
	return flyError(ctx, "install executable on "+sprite, err)
}

func (f flyTarget) restore(ctx context.Context, sprite, dest string) error {
	_, err := f.exec(ctx, sprite, nil, "sudo", "-n", "--", "mv", "-f", "--", dest+".mylca.previous", dest)
	return flyError(ctx, "restore executable on "+sprite, err)
}

const healthProbeSeconds = 15

func (f flyTarget) probe(ctx context.Context, sprite string, port int, route, expected string, retrySeconds int) error {
	url := "http://127.0.0.1:" + strconv.Itoa(port) + route
	window := strconv.Itoa(retrySeconds)
	out, err := f.exec(ctx, sprite, nil, "curl", "--noproxy", "*", "--retry", window, "--retry-max-time", window, "--retry-connrefused", "--retry-delay", "1", "--max-time", "4", "--fail", "--silent", "--show-error", "--output", "/dev/null", "--write-out", "%{http_code}", url)
	if err != nil {
		return flyError(ctx, "probe "+sprite+" "+url, err)
	}
	if strings.TrimSpace(string(out)) != expected {
		return fmt.Errorf("%s %s did not return HTTP %s", sprite, url, expected)
	}
	return nil
}
