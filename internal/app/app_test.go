package app

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"go.uber.org/fx"
	"go.uber.org/fx/fxtest"

	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/platform"
	"github.com/flexer2006/findline-core/internal/storage/postgres"
	"github.com/flexer2006/findline-core/tests/testutil"
)

const (
	testUnreachablePGHost = "127.0.0.1:54329"
	testStartTimeout      = 5 * time.Second
	testStopTimeout       = 2 * time.Second
	testPingTimeout       = 500 * time.Millisecond
	testStmtTimeout       = 100 * time.Millisecond
)

func TestMain(m *testing.M) { testutil.VerifyTestMain(m) }

func TestApp_ValidateGraph(t *testing.T) {
	t.Parallel()

	if err := fx.ValidateApp(BaseModules, fx.NopLogger); err != nil {
		t.Fatalf("fx.ValidateApp failed: %v", err)
	}
}

func TestLogger_Variants(t *testing.T) {
	t.Parallel()

	invalidCfg := config.Default()
	invalidCfg.Server.LogLevel = "invalid"

	tests := [...]struct {
		cfg     *config.Config
		name    string
		wantErr bool
	}{
		{
			name:    "with default config",
			cfg:     config.Default(),
			wantErr: false,
		},
		{
			name:    "with nil config",
			cfg:     nil,
			wantErr: false,
		},
		{
			name:    "with invalid log level",
			cfg:     invalidCfg,
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			logger, err := Logger(tc.cfg)
			if (err != nil) != tc.wantErr {
				t.Fatalf("Logger() error = %v, wantErr %v", err, tc.wantErr)
			}
			if !tc.wantErr && logger == nil {
				t.Fatal("expected non-nil logger")
			}
		})
	}
}

func TestPostgres_UnreachableDB_NonBlockingStartup(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.Postgres.DSN = new(url.URL{
		Scheme:   "postgres",
		Host:     testUnreachablePGHost,
		Path:     "/tok_db",
		RawQuery: "sslmode=disable&connect_timeout=1",
	}).String()
	cfg.Postgres.StatementTimeout = testStmtTimeout
	logger := platform.NopLogger()

	var capturedClient *postgres.Store
	application := fxtest.New(t,
		fx.StartTimeout(testStartTimeout),
		fx.StopTimeout(testStopTimeout),
		fx.Supply(cfg, logger),
		fx.Provide(Postgres),
		fx.Populate(&capturedClient),
	)

	application.RequireStart()
	t.Cleanup(application.RequireStop)

	if capturedClient == nil {
		t.Fatal("Expected non-nil *postgres.Store")
	}

	pingCtx, pingCancel := context.WithTimeout(t.Context(), testPingTimeout)
	defer pingCancel()
	if err := capturedClient.Ping(pingCtx); err == nil {
		t.Error("Expected Ping to fail for unreachable database, got nil")
	}
}

func TestHTTPServer_StartupzLifecycleTransition(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.Server.Port = 0
	logger := platform.NopLogger()
	startup := newStartupState()
	router := buildRouter(nil, nil, nil, nil, cfg, logger, startup)

	checkStartupz := func(wantStatus int) {
		t.Helper()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, routeStartupz, http.NoBody)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != wantStatus {
			t.Fatalf("%s status = %d, want %d (body=%s)", routeStartupz, rec.Code, wantStatus, rec.Body.String())
		}
	}

	checkStartupz(http.StatusServiceUnavailable)

	var capturedSrv *http.Server
	application := fxtest.New(t,
		fx.StartTimeout(testStartTimeout),
		fx.StopTimeout(testStopTimeout),
		fx.Supply(cfg, logger, startup, fx.Annotate(router, fx.As(new(chi.Router)))),
		fx.Provide(HTTPServer),
		fx.Populate(&capturedSrv),
	)

	wantIOTimeout := max(cfg.IngestLimits.WithDefaults().RequestTimeout, cfg.SearchLimits.WithDefaults().QueryTimeout) + httpIOTimeoutMargin
	if capturedSrv.ReadTimeout != wantIOTimeout {
		t.Errorf("ReadTimeout = %v, want %v", capturedSrv.ReadTimeout, wantIOTimeout)
	}
	if capturedSrv.WriteTimeout != wantIOTimeout {
		t.Errorf("WriteTimeout = %v, want %v", capturedSrv.WriteTimeout, wantIOTimeout)
	}

	application.RequireStart()
	checkStartupz(http.StatusOK)

	application.RequireStop()
	checkStartupz(http.StatusServiceUnavailable)
}
