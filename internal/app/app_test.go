package app

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync"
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
	if capturedSrv.ReadHeaderTimeout != cfg.Server.WithDefaults().ReadHeaderTimeout {
		t.Errorf("ReadHeaderTimeout = %v, want %v", capturedSrv.ReadHeaderTimeout, cfg.Server.WithDefaults().ReadHeaderTimeout)
	}
	if capturedSrv.IdleTimeout != cfg.Server.WithDefaults().IdleTimeout {
		t.Errorf("IdleTimeout = %v, want %v", capturedSrv.IdleTimeout, cfg.Server.WithDefaults().IdleTimeout)
	}

	application.RequireStart()
	checkStartupz(http.StatusOK)

	application.RequireStop()
	checkStartupz(http.StatusServiceUnavailable)
}

type captureLifecycle struct {
	hooks []fx.Hook
}

func (l *captureLifecycle) Append(h fx.Hook) {
	l.hooks = append(l.hooks, h)
}

func TestHTTPServer_ShutdownSurvivesCanceledParentContext(t *testing.T) {
	t.Parallel()

	var lc net.ListenConfig
	probeLn, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve ephemeral port: %v", err)
	}
	tcpAddr, ok := probeLn.Addr().(*net.TCPAddr)
	if !ok {
		_ = probeLn.Close()
		t.Fatalf("expected *net.TCPAddr, got %T", probeLn.Addr())
	}
	port := tcpAddr.Port
	if err = probeLn.Close(); err != nil {
		t.Fatalf("release ephemeral port: %v", err)
	}

	cfg := config.Default()
	cfg.Server.Port = port
	cfg.Server.ShutdownTimeout = 3 * time.Second
	logger := platform.NopLogger()
	startup := newStartupState()
	router := buildRouter(nil, nil, nil, nil, cfg, logger, startup)

	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseHandler := func() { releaseOnce.Do(func() { close(release) }) }
	router.Get("/tok_slow", func(w http.ResponseWriter, _ *http.Request) {
		close(started)
		<-release
		w.WriteHeader(http.StatusOK)
	})

	fxLC := &captureLifecycle{}
	_ = HTTPServer(fxLC, router, cfg, logger, startup)
	if len(fxLC.hooks) != 1 {
		t.Fatalf("expected 1 fx hook, got %d", len(fxLC.hooks))
	}
	if startErr := fxLC.hooks[0].OnStart(t.Context()); startErr != nil {
		t.Fatalf("OnStart failed: %v", startErr)
	}
	var stopOnce sync.Once
	var stopErr error
	stopServer := func(ctx context.Context) error {
		stopOnce.Do(func() {
			stopErr = fxLC.hooks[0].OnStop(ctx)
		})
		return stopErr
	}
	t.Cleanup(func() {
		releaseHandler()
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), testStopTimeout)
		defer cleanupCancel()
		if cleanupErr := stopServer(cleanupCtx); cleanupErr != nil {
			t.Errorf("cleanup OnStop failed: %v", cleanupErr)
		}
	})

	client := &http.Client{Timeout: 5 * time.Second}
	t.Cleanup(client.CloseIdleConnections)

	respCh := make(chan int, 1)
	reqErrCh := make(chan error, 1)
	go func() {
		req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://127.0.0.1:"+strconv.Itoa(port)+"/tok_slow", http.NoBody)
		if reqErr != nil {
			reqErrCh <- reqErr
			return
		}
		resp, doErr := client.Do(req)
		if doErr != nil {
			reqErrCh <- doErr
			return
		}
		_ = resp.Body.Close()
		respCh <- resp.StatusCode
	}()

	select {
	case <-started:
	case reqErr := <-reqErrCh:
		t.Fatalf("in-flight request failed before reaching handler: %v", reqErr)
	case <-time.After(testStartTimeout):
		t.Fatal("timed out waiting for in-flight request to reach handler")
	}

	stopErrCh := make(chan error, 1)
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	go func() {
		stopErrCh <- stopServer(canceledCtx)
	}()

	time.Sleep(100 * time.Millisecond)
	releaseHandler()

	select {
	case code := <-respCh:
		if code != http.StatusOK {
			t.Fatalf("in-flight response status = %d, want 200", code)
		}
	case reqErr := <-reqErrCh:
		t.Fatalf("in-flight request failed during shutdown with canceled parent ctx: %v", reqErr)
	case <-time.After(testStartTimeout):
		t.Fatal("timed out waiting for in-flight response")
	}

	if err = <-stopErrCh; err != nil {
		t.Fatalf("OnStop with already-canceled parent ctx failed: %v", err)
	}
}

func TestApp_NilStorageHelpers(t *testing.T) {
	t.Parallel()

	if BulkClient(nil) != nil {
		t.Error("expected BulkClient(nil) == nil")
	}
	if QueryESClient(nil) != nil {
		t.Error("expected QueryESClient(nil) == nil")
	}
	if PostgresPinger(nil) != nil {
		t.Error("expected PostgresPinger(nil) == nil")
	}
	if ElasticsearchPinger(nil) != nil {
		t.Error("expected ElasticsearchPinger(nil) == nil")
	}
}
