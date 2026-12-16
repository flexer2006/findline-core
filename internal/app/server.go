package app

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/go-chi/chi/v5"
	"go.uber.org/fx"
	"go.uber.org/zap"

	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/ingest"
	"github.com/flexer2006/findline-core/internal/platform"
	"github.com/flexer2006/findline-core/internal/query"
)

const (
	listenNetworkTCP    = "tcp"
	httpIOTimeoutMargin = 2 * time.Second
)

type startupState struct{ ready atomic.Bool }

func newStartupState() *startupState {
	return new(startupState)
}

type RouterParams struct {
	fx.In
	PG      Pinger `name:"pg"`
	ES      Pinger `name:"es"`
	Ingest  *ingest.Handler
	Query   *query.Handler
	Cfg     *config.Config
	Logger  *zap.Logger
	Startup *startupState
}

func newHTTPRouter(p RouterParams) chi.Router {
	return buildRouter(p.PG, p.ES, p.Ingest, p.Query, p.Cfg, p.Logger, p.Startup)
}

func HTTPServer(lc fx.Lifecycle, router chi.Router, cfg *config.Config, logger *zap.Logger, startup *startupState) *http.Server {
	srvCfg := cfg.Server.WithDefaults()
	ioTimeout := max(cfg.IngestLimits.WithDefaults().RequestTimeout, cfg.SearchLimits.WithDefaults().QueryTimeout) + httpIOTimeoutMargin
	server := new(http.Server{
		Addr:              fmt.Sprintf(":%d", srvCfg.Port),
		Handler:           router,
		ReadHeaderTimeout: srvCfg.ReadHeaderTimeout,
		ReadTimeout:       ioTimeout,
		WriteTimeout:      ioTimeout,
		IdleTimeout:       srvCfg.IdleTimeout,
	})

	var listener net.Listener
	serveDone := make(chan struct{})

	lc.Append(fx.StartStopHook(
		func(ctx context.Context) error {
			ln, err := platform.Listen(ctx, listenNetworkTCP, server.Addr)
			if err != nil {
				return fmt.Errorf("failed to listen on %s: %w", server.Addr, err)
			}
			listener = ln

			platform.WithContext(ctx, logger).Info("HTTP server listening",
				zap.String("addr", listener.Addr().String()),
				zap.Int("port", srvCfg.Port),
			)

			go func() {
				defer close(serveDone)
				if serveErr := server.Serve(listener); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
					logger.Error("HTTP server serve failure", zap.Error(serveErr))
				}
			}()
			if startup != nil {
				startup.ready.Store(true)
			}
			return nil
		},
		func(ctx context.Context) error {
			if startup != nil {
				startup.ready.Store(false)
			}
			shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), srvCfg.ShutdownTimeout)
			defer cancel()

			platform.WithContext(ctx, logger).Info("draining HTTP listener with timeout", zap.Duration("timeout", srvCfg.ShutdownTimeout))
			err := server.Shutdown(shutdownCtx)
			if listener != nil {
				if closeErr := listener.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
					err = errors.Join(err, fmt.Errorf("close HTTP listener: %w", closeErr))
				}
				select {
				case <-serveDone:
				case <-shutdownCtx.Done():
				}
			}
			return err
		},
	))

	return server
}

var RouterModule = fx.Module("router",
	fx.Provide(
		newStartupState,
		IngestService,
		IngestHandler,
		AuthResolver,
		QueryService,
		QueryHandler,
		newHTTPRouter,
	),
)

var ServerModule = fx.Module("server",
	fx.Provide(HTTPServer),
	fx.Invoke(func(*http.Server) {}),
)
