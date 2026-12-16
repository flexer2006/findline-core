package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"slices"

	"go.uber.org/fx"
	"golang.org/x/sys/unix"

	"github.com/flexer2006/findline-core/internal/app"
	"github.com/flexer2006/findline-core/internal/config"
)

const exitCodeFatal = 1

func main() {
	if err := run(); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "fatal: %v\n", err)
		os.Exit(exitCodeFatal)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), unix.SIGTERM, unix.SIGINT)
	defer stop()
	return runContext(ctx)
}

func runContext(ctx context.Context, extraOpts ...fx.Option) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	srvCfg := config.LoadServerTimeouts()
	var cfg *config.Config
	opts := slices.Concat(
		[]fx.Option{
			fx.StartTimeout(srvCfg.StartupTimeout),
			fx.StopTimeout(srvCfg.ShutdownTimeout),
		},
		extraOpts,
		[]fx.Option{fx.Populate(&cfg)},
	)
	application := app.New(opts...)

	startCtx, cancelStart := context.WithTimeout(context.WithoutCancel(ctx), srvCfg.StartupTimeout)
	defer cancelStart()
	if err := application.Start(startCtx); err != nil {
		return fmt.Errorf("application failed to start: %w", err)
	}
	if cfg != nil {
		srvCfg = cfg.Server.WithDefaults()
	}

	<-ctx.Done()

	stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), srvCfg.ShutdownTimeout)
	defer cancel()

	if err := application.Stop(stopCtx); err != nil {
		return fmt.Errorf("application graceful shutdown failed: %w", err)
	}
	return nil
}
