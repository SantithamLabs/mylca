// Command mylca provisions, updates and inspects a mylca installation on
// Fly.io Sprites.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"syscall"
)

const usage = `Usage: mylca <command> [options]

  install  Run the local Fly.io provisioning web application.
  update   Update an existing installation.
           mylca update <orchestrator|worker|worker-config|orchestrator-config|credentials> [options]
  status   Read the orchestrator's database and report recent events and totals.

For update and status, --org overrides MYLCA_ORG.
Run "mylca <command> --help" for command options. Authentication: FLY_API_TOKEN.
`

var errOrgRequired = errors.New("set --org or MYLCA_ORG")

func addOrgFlag(fs *flag.FlagSet, org *string) {
	fs.StringVar(org, "org", os.Getenv("MYLCA_ORG"), "Fly organization slug (or set MYLCA_ORG)")
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "mylca:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out, stderr io.Writer) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		fmt.Fprint(stderr, usage)
		if len(args) == 0 {
			return errors.New("command required")
		}
		return flag.ErrHelp
	}
	switch args[0] {
	case "install":
		return runInstall(ctx, args[1:], cliDeps{
			stdout:    out,
			logger:    log.New(stderr, "", 0),
			openURL:   openBrowser,
			lookupEnv: os.LookupEnv,
		})
	case "update":
		return runUpdate(ctx, args[1:], out, stderr)
	case "status":
		return runStatus(ctx, args[1:], out, stderr)
	default:
		fmt.Fprint(stderr, usage)
		return fmt.Errorf("unknown command %q", args[0])
	}
}
