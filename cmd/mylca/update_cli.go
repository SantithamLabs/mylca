// update_cli.go implements the `mylca update` subcommand, which updates an
// existing mylca installation on Fly.io Sprites.
package main

import (
	"context"
	"debug/elf"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"time"

	"github.com/dkh/mylca/internal/installer"
)

var slug = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]*$`)

const credentialRotationHelp = "Revokes the superseded Sprites child tokens after activating their replacements."

const updateUsage = `Usage: mylca update <orchestrator|worker|worker-config|orchestrator-config|credentials> [options]

  orchestrator         Replace the running router binary.
  worker               Update the Worker template binary and activate its checkpoint.
                       Optionally upgrade idle Workers with --upgrade-existing.
  worker-config        Update the Worker template's prompts and/or model catalog.
  orchestrator-config  Update runtime tuning for the router and daily sweeper.
  credentials          Rotate scoped Sprites credentials for the router and daily sweeper.
                       Requires a Sprites management token that can mint and revoke child tokens.
                       ` + credentialRotationHelp + `

--org overrides MYLCA_ORG for each update target.
Use mylca update <command> --help for options. Authentication: FLY_API_TOKEN.
`

type options struct {
	org, router, routerService, template, workerService string
	source, binary, models, prompts                     string
	tuning                                              map[string]string
	upgradeExisting                                     bool
	timeout                                             time.Duration
}

func parseUpdate(args []string, out io.Writer) (string, options, error) {
	var o options
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		fmt.Fprint(out, updateUsage)
		if len(args) == 0 {
			return "", o, errors.New("subcommand required")
		}
		return "", o, flag.ErrHelp
	}
	mode := args[0]
	switch mode {
	case "orchestrator", "worker", "worker-config", "orchestrator-config", "credentials":
	default:
		fmt.Fprint(out, updateUsage)
		return "", o, fmt.Errorf("unknown update target %q", mode)
	}
	fs := flag.NewFlagSet("mylca update "+mode, flag.ContinueOnError)
	fs.SetOutput(out)
	addOrgFlag(fs, &o.org)
	fs.StringVar(&o.router, "orchestrator", "orchestrator", "orchestrator Sprite name")
	fs.StringVar(&o.routerService, "router-service", "webhook", "orchestrator router service name")
	fs.DurationVar(&o.timeout, "timeout", 15*time.Minute, "overall rollout timeout")
	if mode == "worker" || mode == "orchestrator" {
		fs.StringVar(&o.source, "source", ".", "mylca source checkout to build from")
		fs.StringVar(&o.binary, "binary", "", "use a prebuilt Linux executable instead of building")
	}
	usesWorkerService := mode == "worker" || mode == "worker-config" || mode == "orchestrator-config"
	if usesWorkerService || mode == "credentials" {
		fs.StringVar(&o.template, "template", "", "assert the name of the router's configured Worker template")
	}
	if usesWorkerService {
		fs.StringVar(&o.workerService, "worker-service", "sidecar", "Worker sidecar service name")
	}
	switch mode {
	case "worker":
		fs.BoolVar(&o.upgradeExisting, "upgrade-existing", false, "also upgrade idle Workers; temporarily pauses this router and its sweeper")
	case "worker-config":
		fs.StringVar(&o.models, "models", "", "replacement models.yaml file")
		fs.StringVar(&o.prompts, "prompts", "", "directory containing the five replacement prompt templates")
	case "orchestrator-config":
		o.tuning = make(map[string]string)
		addTuningFlags(fs, o.tuning)
	case "credentials":
		usage := fs.Usage
		fs.Usage = func() {
			usage()
			fmt.Fprintln(out, "\n"+credentialRotationHelp)
		}
	}
	if err := fs.Parse(args[1:]); err != nil {
		return "", o, err
	}
	if o.org == "" {
		return "", o, errOrgRequired
	}
	for _, name := range []string{o.org, o.router, o.routerService, o.template, o.workerService} {
		if name != "" && !slug.MatchString(name) {
			return "", o, fmt.Errorf("invalid Fly name %q", name)
		}
	}
	if fs.NArg() != 0 || o.timeout <= 0 || o.router == "" || o.routerService == "" || usesWorkerService && o.workerService == "" {
		return "", o, errors.New("expected named options, nonempty targets, and a positive timeout")
	}
	if o.binary != "" && o.source != "." {
		return "", o, errors.New("--source and --binary are mutually exclusive")
	}
	if mode == "worker-config" && o.models == "" && o.prompts == "" {
		return "", o, errors.New("worker-config requires --models, --prompts, or both")
	}
	if mode == "orchestrator-config" && len(o.tuning) == 0 {
		return "", o, errors.New("orchestrator-config requires at least one tuning option")
	}
	return mode, o, nil
}

func runUpdate(ctx context.Context, args []string, out, stderr io.Writer) error {
	mode, o, err := parseUpdate(args, stderr)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, o.timeout)
	defer cancel()
	credential := (installer.CredentialDetector{}).Detect()
	if credential.Token == "" {
		fmt.Fprintf(stderr, "Set FLY_API_TOKEN to a Sprites management token for %s. For example, using Fly's CLI to create the token:\n  export FLY_API_TOKEN=\"$(fly tokens create sprites --org %s --name mylca)\"\n", o.org, o.org)
		return errors.New("FLY_API_TOKEN is required")
	}
	// Use the rollout context for streaming operations; a checkpoint can take
	// longer than the installer's default API request timeout.
	client, err := installer.NewFlyClient(installer.FlyClientOptions{
		Token: credential.Token, DisableSpritesTokenMinting: true, HTTPClient: &http.Client{},
	})
	if err != nil {
		return err
	}
	u := updater{o: o, fly: flyTarget{newSDKSprites(client, o.org)}, out: out}
	if (mode == "orchestrator" || mode == "worker") && o.binary == "" {
		dir, err := os.MkdirTemp("", "mylca-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(dir)
		u.buildDir = dir
	}
	return u.update(ctx, mode)
}

func buildBinary(ctx context.Context, o options, name, arch, dir string, logs io.Writer) (string, error) {
	path := o.binary
	if path == "" {
		path = filepath.Join(dir, name+"-"+arch)
		cmd := exec.CommandContext(ctx, "go", "build", "-o", path, "./cmd/"+name)
		cmd.Dir = o.source
		cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH="+arch, "CGO_ENABLED=0")
		cmd.Stdout, cmd.Stderr = logs, logs
		fmt.Fprintf(logs, "Building %s for linux/%s\n", name, arch)
		if err := cmd.Run(); err != nil {
			return "", fmt.Errorf("build %s: %w", name, err)
		}
	}
	f, err := elf.Open(path)
	if err != nil {
		return "", fmt.Errorf("open %s ELF binary: %w", name, err)
	}
	defer f.Close()
	machine := map[string]elf.Machine{"amd64": elf.EM_X86_64, "arm64": elf.EM_AARCH64}[arch]
	if f.Machine != machine || f.Type != elf.ET_EXEC && f.Type != elf.ET_DYN {
		return "", fmt.Errorf("%s is not a linux/%s executable", path, arch)
	}
	return path, nil
}
