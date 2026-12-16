package app

import (
	"context"
	"fmt"

	"go.uber.org/fx"
	"go.uber.org/zap"

	"github.com/flexer2006/findline-core/internal/auth"
	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/ingest"
	"github.com/flexer2006/findline-core/internal/platform"
	esStorage "github.com/flexer2006/findline-core/internal/storage/elasticsearch"
	"github.com/flexer2006/findline-core/internal/storage/postgres"
)

func Postgres(lc fx.Lifecycle, cfg *config.Config, logger *zap.Logger) (*postgres.Store, error) {
	pgCfg := cfg.Postgres.WithDefaults()
	client, err := postgres.NewLazy(pgCfg)
	if err != nil {
		return nil, fmt.Errorf("failed to parse postgres configuration: %w", err)
	}
	client.SetRequireMigration(true)

	lc.Append(fx.StartStopHook(
		func(ctx context.Context) error {
			dialCtx, cancel := context.WithTimeout(ctx, pgCfg.DialTimeout)
			defer cancel()

			if errConn := client.Connect(dialCtx); errConn != nil {
				platform.WithContext(ctx, logger).Warn("PostgreSQL startup dial failed; server booting in degraded mode (readyz will report 503)",
					zap.Error(errConn),
				)
				return nil
			}
			platform.WithContext(ctx, logger).Info("PostgreSQL connection pool established")

			migCtx, migCancel := context.WithTimeout(ctx, pgCfg.DialTimeout)
			defer migCancel()
			if errMig := client.MigrateEmbedded(migCtx); errMig != nil {
				platform.WithContext(ctx, logger).Warn("PostgreSQL embedded migration failed at startup; server booting in degraded mode (readyz will retry)",
					zap.Error(errMig),
				)
				return nil
			}
			platform.WithContext(ctx, logger).Info("PostgreSQL embedded migrations verified")
			return nil
		},
		func(ctx context.Context) error {
			platform.WithContext(ctx, logger).Info("closing PostgreSQL connection pool")
			client.Close()
			return nil
		},
	))
	return client, nil
}

func Elasticsearch(lc fx.Lifecycle, cfg *config.Config, logger *zap.Logger) (*esStorage.Client, error) {
	esCfg := cfg.Elasticsearch.WithDefaults()
	client, err := esStorage.New(esCfg)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize elasticsearch client: %w", err)
	}
	client.SetRequireBootstrap(true)

	lc.Append(fx.StartStopHook(
		func(ctx context.Context) error {
			bootCtx, cancel := context.WithTimeout(ctx, esCfg.Timeout)
			defer cancel()

			if errBoot := client.BootstrapEmbedded(bootCtx); errBoot != nil {
				platform.WithContext(ctx, logger).Warn("Elasticsearch embedded bootstrap failed at startup; server booting in degraded mode (readyz will retry)",
					zap.Error(errBoot),
				)
				return nil
			}
			platform.WithContext(ctx, logger).Info("Elasticsearch embedded templates and ILM policy verified")
			return nil
		},
		client.Close,
	))
	return client, nil
}

func PostgresPinger(store *postgres.Store) Pinger {
	if store == nil {
		return nil
	}
	return store
}

func ElasticsearchPinger(client *esStorage.Client) Pinger {
	if client == nil {
		return nil
	}
	return client
}

var StorageModule = fx.Module("storage",
	fx.Provide(
		fx.Annotate(
			Postgres,
			fx.As(fx.Self()),
			fx.As(new(auth.GrantStore)),
			fx.As(new(ingest.AccessValidator)),
		),
		Elasticsearch,
		fx.Annotate(PostgresPinger, fx.ResultTags(`name:"pg"`)),
		fx.Annotate(ElasticsearchPinger, fx.ResultTags(`name:"es"`)),
		BulkClient,
		QueryESClient,
	),
)
