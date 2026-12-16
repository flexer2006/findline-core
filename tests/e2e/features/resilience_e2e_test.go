package features_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/elastic/go-elasticsearch/v9/esapi"
	"github.com/go-chi/chi/v5"
	"go.uber.org/fx"

	"github.com/flexer2006/findline-core/internal/app"
	"github.com/flexer2006/findline-core/internal/auth"
	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/ingest"
	"github.com/flexer2006/findline-core/internal/platform"
	"github.com/flexer2006/findline-core/internal/query"
	"github.com/flexer2006/findline-core/tests/e2e/harness"
	"github.com/flexer2006/findline-core/tests/testutil"
)

type blockingBulkES struct {
	*harness.MockES
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingBulkES) Bulk(ctx context.Context, body io.Reader, waitForActiveShards, refresh string) (*esapi.Response, error) {
	b.once.Do(func() {
		close(b.started)
	})
	select {
	case <-b.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return b.MockES.Bulk(ctx, body, waitForActiveShards, refresh)
}

func TestE2E_ConcurrentStormZeroDataLoss(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)

	const (
		ingestWorkers = 8
		batchWorkers  = 4
		searchWorkers = 4
		probeWorkers  = 4
		eventsPerReq  = 5
	)

	var (
		wg          sync.WaitGroup
		ingestedCnt atomic.Int64
		errCh       = make(chan error, ingestWorkers+batchWorkers+searchWorkers+probeWorkers)
	)

	for w := range ingestWorkers {
		wg.Go(func() {
			eventJSON := harness.MakeEventJSON(
				uuid.New().String(),
				harness.IdxTok01,
				harness.TenantTok01,
				harness.SvcTok01,
				string(domain.SeverityInfo),
				harness.EvtCodeX01,
				fmt.Sprintf("storm_single_%d", w),
			)
			resp, err := server.Client().PostEvent(t.Context(), harness.SubPipeline, eventJSON)
			if err != nil {
				errCh <- fmt.Errorf("single ingest worker %d: %w", w, err)
				return
			}
			if resp.StatusCode != http.StatusCreated {
				errCh <- fmt.Errorf("single ingest worker %d status = %d, body = %s", w, resp.StatusCode, resp.String())
				return
			}
			ingestedCnt.Add(1)
		})
	}

	for w := range batchWorkers {
		wg.Go(func() {
			lines := make([]string, 0, eventsPerReq)
			for i := range eventsPerReq {
				lines = append(lines, harness.MakeEventJSON(
					uuid.New().String(),
					harness.IdxTok01,
					harness.TenantTok01,
					harness.SvcTok01,
					string(domain.SeverityInfo),
					harness.EvtCodeX02,
					fmt.Sprintf("storm_batch_%d_%d", w, i),
				))
			}
			resp, err := server.Client().PostBatch(t.Context(), harness.SubPipeline, harness.BuildNDJSON(lines...), platform.MediaTypeXNDJSON, "")
			if err != nil {
				errCh <- fmt.Errorf("batch worker %d: %w", w, err)
				return
			}
			if resp.StatusCode != http.StatusOK {
				errCh <- fmt.Errorf("batch worker %d status = %d, body = %s", w, resp.StatusCode, resp.String())
				return
			}
			var res ingest.BatchResult
			if decErr := resp.DecodeJSON(&res); decErr != nil {
				errCh <- fmt.Errorf("batch worker %d decode: %w", w, decErr)
				return
			}
			if res.SuccessfulItems != eventsPerReq || res.FailedItems != 0 {
				errCh <- fmt.Errorf("batch worker %d counts succ=%d fail=%d", w, res.SuccessfulItems, res.FailedItems)
				return
			}
			ingestedCnt.Add(int64(res.SuccessfulItems))
		})
	}

	for w := range searchWorkers {
		wg.Go(func() {
			resp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, query.SearchRequest{Query: harness.QueryWildcard})
			if err != nil {
				errCh <- fmt.Errorf("search worker %d: %w", w, err)
				return
			}
			if resp.StatusCode != http.StatusOK {
				errCh <- fmt.Errorf("search worker %d status = %d, body = %s", w, resp.StatusCode, resp.String())
			}
		})
	}

	for w := range probeWorkers {
		wg.Go(func() {
			resp, err := server.Client().Get(t.Context(), harness.RouteReadyz)
			if err != nil {
				errCh <- fmt.Errorf("probe worker %d: %w", w, err)
				return
			}
			if resp.StatusCode != http.StatusOK {
				errCh <- fmt.Errorf("probe worker %d status = %d, body = %s", w, resp.StatusCode, resp.String())
			}
		})
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}

	wantTotal := int64(ingestWorkers + batchWorkers*eventsPerReq)
	if got := ingestedCnt.Load(); got != wantTotal {
		t.Fatalf("ingested count = %d, want %d", got, wantTotal)
	}

	server.Refresh()
	resp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, query.SearchRequest{
		Query: harness.QueryWildcard,
		Pagination: new(query.PageRequest{
			Size: int(wantTotal) + 10,
		}),
	})
	searchRes := harness.MustDecode[query.SearchResponse](t, resp, err, http.StatusOK)
	if searchRes.Total.Value != wantTotal {
		t.Fatalf("search total after refresh = %d, want %d (zero data loss)", searchRes.Total.Value, wantTotal)
	}
}

func TestE2E_MidFlightGracefulShutdownDrain(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.Security.CursorHMACSecret = testutil.NewEphemeralSecret(t)

	pg := harness.NewMockPG()
	harness.SeedDefaultAuthority(pg)
	baseES := harness.NewMockES()
	blockingES := new(blockingBulkES{
		MockES:  baseES,
		started: make(chan struct{}),
		release: make(chan struct{}),
	})

	var router chi.Router
	fxApp := fx.New(
		fx.NopLogger,
		app.PlatformModule,
		app.RouterModule,
		fx.Decorate(func() *config.Config { return cfg }),
		fx.Provide(
			fx.Annotate(func() *harness.MockPG { return pg },
				fx.As(new(auth.GrantStore)),
				fx.As(new(ingest.AccessValidator)),
			),
			fx.Annotate(func() app.Pinger { return pg }, fx.ResultTags(`name:"pg"`)),
			fx.Annotate(func() *blockingBulkES { return blockingES },
				fx.As(new(ingest.BulkClient)),
			),
			fx.Annotate(func() *harness.MockES { return baseES },
				fx.As(new(query.ESClient)),
			),
			fx.Annotate(func() app.Pinger { return baseES }, fx.ResultTags(`name:"es"`)),
		),
		fx.Populate(&router),
	)
	if err := fxApp.Err(); err != nil {
		t.Fatalf("fx.New failed: %v", err)
	}

	ln, err := platform.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("platform.Listen failed: %v", err)
	}

	srv := new(http.Server{
		Handler:           router,
		ReadHeaderTimeout: cfg.Server.WithDefaults().ReadHeaderTimeout,
	})
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- srv.Serve(ln)
	}()

	httpClient := new(http.Client{Timeout: 5 * time.Second})
	t.Cleanup(httpClient.CloseIdleConnections)
	client := harness.NewClient("http://"+ln.Addr().String(), httpClient)

	eventID := uuid.New().String()
	eventJSON := harness.MakeEventJSON(
		eventID,
		harness.IdxTok01,
		harness.TenantTok01,
		harness.SvcTok01,
		string(domain.SeverityInfo),
		harness.EvtCodeX01,
		"mid_flight_drain_event",
	)

	type ingestOutcome struct {
		resp *harness.Response
		err  error
	}
	outcomeCh := make(chan ingestOutcome, 1)
	go func() {
		resp, postErr := client.PostEvent(t.Context(), harness.SubPipeline, eventJSON)
		outcomeCh <- ingestOutcome{resp: resp, err: postErr}
	}()

	select {
	case <-blockingES.started:
	case <-time.After(3 * time.Second):
		close(blockingES.release)
		t.Fatal("timed out waiting for in-flight bulk request to reach ES")
	}

	shutdownEntered := make(chan struct{})
	srv.RegisterOnShutdown(func() {
		close(shutdownEntered)
	})

	shutdownErrCh := make(chan error, 1)
	go func() {
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		shutdownErrCh <- srv.Shutdown(shutdownCtx)
	}()

	// Wait until Shutdown enters drain (listener closed, onShutdown hooks invoked) before releasing ES.
	select {
	case <-shutdownEntered:
	case <-time.After(3 * time.Second):
		close(blockingES.release)
		t.Fatal("timed out waiting for http.Server.Shutdown to enter drain")
	}
	close(blockingES.release)

	select {
	case out := <-outcomeCh:
		if out.err != nil {
			t.Fatalf("in-flight PostEvent failed during shutdown drain: %v", out.err)
		}
		if out.resp.StatusCode != http.StatusCreated {
			t.Fatalf("in-flight PostEvent status = %d, want 201 (body=%s)", out.resp.StatusCode, out.resp.String())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for in-flight PostEvent response")
	}

	if shutdownErr := <-shutdownErrCh; shutdownErr != nil {
		t.Fatalf("http.Server.Shutdown returned error: %v", shutdownErr)
	}
	if serveErr := <-serveErrCh; serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		t.Fatalf("http.Server.Serve returned unexpected error: %v", serveErr)
	}

	baseES.Refresh()
	if calls := baseES.BulkCalls(); calls != 1 {
		t.Fatalf("expected 1 persisted bulk call after drain, got %d", calls)
	}
}

func TestE2E_HandlerPanicIsolation(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)

	eventJSON := harness.MakeEventJSON(
		uuid.New().String(),
		harness.IdxTok01,
		harness.TenantTok01,
		harness.SvcTok01,
		string(domain.SeverityInfo),
		harness.EvtCodeX01,
		"before_and_after_isolation",
	)

	resp, err := server.Client().PostEvent(t.Context(), harness.SubPipeline, eventJSON)
	harness.MustStatus(t, resp, err, http.StatusCreated)
	server.Refresh()

	var panicked atomic.Bool
	server.ES().SetSearchInterceptor(func(_ context.Context, _ map[string]any) error {
		if panicked.CompareAndSwap(false, true) {
			panic("simulated handler panic")
		}
		return nil
	})

	panicResp, panicErr := server.Client().PostSearch(t.Context(), harness.SubTok01, query.SearchRequest{Query: harness.QueryWildcard})
	harness.MustStatus(t, panicResp, panicErr, http.StatusInternalServerError)

	searchResp, searchErr := server.Client().PostSearch(t.Context(), harness.SubTok01, query.SearchRequest{Query: harness.QueryWildcard})
	res := harness.MustDecode[query.SearchResponse](t, searchResp, searchErr, http.StatusOK)
	if res.Total.Value != 1 {
		t.Fatalf("expected 1 hit after panic recovery, got %d", res.Total.Value)
	}
}
