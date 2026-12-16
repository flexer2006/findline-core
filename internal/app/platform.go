package app

import (
	"go.uber.org/fx"
	"go.uber.org/fx/fxevent"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/platform"
)

func Logger(cfg *config.Config) (*zap.Logger, error) {
	level := ""
	if cfg != nil {
		level = cfg.Server.WithDefaults().LogLevel
	}
	return platform.NewLogger(level)
}

var PlatformModule = fx.Module("platform",
	fx.Provide(
		config.Load,
		Logger,
	),
	fx.WithLogger(func(logger *zap.Logger) fxevent.Logger {
		zl := new(fxevent.ZapLogger{Logger: logger})
		zl.UseLogLevel(zapcore.DebugLevel)
		return zl
	}),
	fx.Invoke(func(lc fx.Lifecycle, logger *zap.Logger) {
		calibrated, err := platform.CalibrateMemoryLimit()
		if err != nil {
			logger.Warn("cgroup v2 memory limit calibration skipped", zap.Error(err))
		} else if calibrated > 0 {
			logger.Info("calibrated runtime memory limit from cgroup v2", zap.Int64("limit_bytes", calibrated))
		}
		lc.Append(fx.StopHook(func() {
			platform.Sync(logger)
		}))
	}),
)
