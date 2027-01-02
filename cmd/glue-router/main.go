package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/dkh/mylca/internal/billing"
	"github.com/dkh/mylca/internal/config"
	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/lease"
	"github.com/dkh/mylca/internal/scheduler"
	"github.com/dkh/mylca/internal/sidecar"
	"github.com/dkh/mylca/internal/sprites"
	"github.com/dkh/mylca/internal/store"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	// dbdump reads the state database for operators; it needs no configuration
	// and must not start the router.
	if len(os.Args) > 1 && os.Args[1] == "dbdump" {
		return runDBDump(context.Background(), os.Args[2:], os.Stdout)
	}

	sweepOnce := flag.Bool("sweep-once", false, "run one recovery, inbox drain and admission pass then exit")
	flag.Parse()

	ctx := context.Background()
	var cfg config.Config
	var err error
	if *sweepOnce {
		// Finish before the Automation's five-minute exec deadline.
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 4*time.Minute)
		defer cancel()
		cfg, err = config.LoadSweep(config.DefaultSweepConfigPath)
	} else {
		cfg, err = config.Load()
	}
	if err != nil {
		return err
	}
	state, err := store.Open(ctx, cfg.StateDBPath)
	if err != nil {
		return err
	}
	defer state.Close()

	owner := buildScheduler(state, cfg, log.Default())
	if *sweepOnce {
		return owner.Drain(ctx)
	}
	schedulerWake := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		owner.Run(ctx, schedulerWake, log.Default())
	}()
	defer func() {
		cancel()
		<-done
	}()

	callbackServer := &http.Server{
		Addr:              ":8081",
		Handler:           newCallbackHandler(owner.NotifyTurn, log.Default()),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if err := callbackServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("callback server stopped: %v", err)
		}
	}()
	defer callbackServer.Close()

	server := &http.Server{
		Addr:              ":8080",
		Handler:           newPublicHandler(cfg, state.RecordDelivery, schedulerWake, log.Default()),
		ReadHeaderTimeout: 5 * time.Second,
	}
	return server.ListenAndServe()
}

func buildScheduler(state *store.Store, cfg config.Config, logger *log.Logger) *scheduler.Scheduler {
	sc := sidecar.NewClient(nil, sidecar.DefaultTimeout)
	var bill billing.Evaluator
	if cfg.FlyOrg != "" && cfg.FlyBillingURL != "" {
		if src, err := billing.NewHTTPSource(cfg.FlyBillingURL, cfg.FlyBillingToken, nil); err == nil {
			bill = billing.New(billing.Options{
				Organization:   cfg.FlyOrg,
				ThresholdCents: cfg.FlyMonthlyBudgetCents,
				Source:         src,
			})
		} else if logger != nil {
			logger.Printf("billing adapter disabled: %v", err)
		}
	}
	var prov scheduler.WorkerProvisioner
	var destroyWorker func(context.Context, string) error
	if cfg.SpritesAPIToken != "" && cfg.WorkerTemplateCheckpointID != "" {
		if p, err := sprites.NewProvisioner(sprites.Options{
			APIToken:         cfg.SpritesAPIToken,
			WorkerReadToken:  cfg.SpritesWorkerReadToken,
			Organization:     cfg.FlyOrg,
			OrchestratorName: cfg.OrchestratorSpriteName,
			TemplateName:     cfg.WorkerTemplateName,
			CheckpointID:     cfg.WorkerTemplateCheckpointID,
			Sidecar:          sc,
		}); err == nil {
			prov = p
			destroyWorker = p.DestroyWorker
		} else if logger != nil {
			logger.Printf("sprites provisioner disabled: %v", err)
		}
	}
	leases, _ := lease.New(lease.Options{
		TTL:        cfg.LeaseTTL,
		RenewEvery: cfg.LeaseRenewEvery,
	})
	return scheduler.NewWithOptions(state, cfg, scheduler.Options{
		Gateway:       connectors.Gateway{},
		Billing:       bill,
		Provisioner:   prov,
		DestroyWorker: destroyWorker,
		Sidecar:       sc,
		Leases:        leases,
	})
}
