// Command mylca-installer runs the local Fly.io provisioning web application.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"strings"
	"syscall"

	"github.com/dkh/mylca/internal/installer"
)

type cliDeps struct {
	stdout    io.Writer
	logger    *log.Logger
	openURL   func(string) error
	lookupEnv func(string) (string, bool)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	deps := cliDeps{
		stdout:    os.Stdout,
		logger:    log.Default(),
		openURL:   openBrowser,
		lookupEnv: os.LookupEnv,
	}
	if err := run(ctx, os.Args[1:], deps); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, args []string, deps cliDeps) error {
	fs := flag.NewFlagSet("mylca-installer", flag.ContinueOnError)
	port := fs.Int("port", installer.DefaultPort, "loopback TCP port on 127.0.0.1 (0 picks an available port)")
	noOpen := fs.Bool("no-open", false, "do not automatically open the installer in a browser")
	if err := fs.Parse(args); err != nil {
		return err
	}

	if deps.stdout == nil {
		deps.stdout = io.Discard
	}
	if deps.logger == nil {
		deps.logger = log.Default()
	}
	if deps.lookupEnv == nil {
		deps.lookupEnv = os.LookupEnv
	}

	if raw, ok := deps.lookupEnv("FLY_API_TOKEN"); !ok || strings.TrimSpace(raw) == "" {
		fmt.Fprintln(deps.stdout, "FLY_API_TOKEN is not set. To create a short-lived organization token and pass it to the installer (replace ORG with your organization slug):")
		fmt.Fprintln(deps.stdout, `  export FLY_API_TOKEN="$(fly tokens create org --org ORG --expiry 1h)"`)
		fmt.Fprintln(deps.stdout, "  mylca-installer")
	}

	srv, err := installer.NewServer(installer.Options{
		Port:   *port,
		Logger: deps.logger,
	})
	if err != nil {
		return err
	}

	localURL, err := srv.Listen()
	if err != nil {
		return err
	}
	fmt.Fprintf(deps.stdout, "mylca installer listening at %s\n", localURL)

	if !*noOpen && deps.openURL != nil {
		if err := deps.openURL(localURL); err != nil {
			deps.logger.Printf("could not open browser automatically: %v", err)
		}
	}

	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- srv.Serve()
	}()

	select {
	case err := <-serveErrCh:
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), installer.DefaultShutdownTimeout)
		defer cancel()
		shutdownErr := srv.Shutdown(shutdownCtx)
		serveErr := <-serveErrCh
		if shutdownErr != nil {
			return shutdownErr
		}
		return serveErr
	}
}

func openBrowser(rawURL string) error {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "darwin":
		cmd = exec.Command("open", rawURL)
	case "windows":
		cmd = exec.Command("rundll32", "url.dll,FileProtocolHandler", rawURL)
	default:
		cmd = exec.Command("xdg-open", rawURL)
	}
	return cmd.Start()
}
