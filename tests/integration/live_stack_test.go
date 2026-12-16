//go:build integration

package integration_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
	"uuid"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/fx"

	"github.com/flexer2006/findline-core/internal/app"
	"github.com/flexer2006/findline-core/internal/auth"
	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/ingest"
	"github.com/flexer2006/findline-core/internal/query"
	esStorage "github.com/flexer2006/findline-core/internal/storage/elasticsearch"
	"github.com/flexer2006/findline-core/internal/storage/postgres"
	"github.com/flexer2006/findline-core/tests/e2e/harness"
	"github.com/flexer2006/findline-core/tests/testutil"
)

const (
	envTestPGDSN = "FINDLINE_TEST_PG_DSN"
	envTestESURL = "FINDLINE_TEST_ES_URL"
)

func TestMain(m *testing.M) {
	testutil.VerifyTestMain(m)
}

func TestLiveStack_EndToEnd(t *testing.T) {
	pgDSN := os.Getenv(envTestPGDSN)
	esURL := os.Getenv(envTestESURL)
	if pgDSN == "" || esURL == "" {
		t.Skipf("skipping live-stack integration test: set %s and %s", envTestPGDSN, envTestESURL)
	}

	cfg := config.Default()
	cfg.Postgres.DSN = pgDSN
	cfg.Elasticsearch.Addresses = []string{esURL}
	cfg.Security.CursorHMACSecret = testutil.NewEphemeralSecret(t)

	pgStore, err := postgres.NewLazy(cfg.Postgres)
	if err != nil {
		t.Fatalf("postgres.NewLazy failed: %v", err)
	}
	pgStore.SetRequireMigration(true)
	if err = pgStore.Connect(t.Context()); err != nil {
		t.Fatalf("pgStore.Connect failed: %v", err)
	}
	t.Cleanup(pgStore.Close)
	if err = pgStore.MigrateEmbedded(t.Context()); err != nil {
		t.Fatalf("pgStore.MigrateEmbedded failed: %v", err)
	}

	esClient, err := esStorage.New(cfg.Elasticsearch)
	if err != nil {
		t.Fatalf("esStorage.New failed: %v", err)
	}
	esClient.SetRequireBootstrap(true)
	t.Cleanup(func() { _ = esClient.Close(t.Context()) })
	if err = esClient.BootstrapEmbedded(t.Context()); err != nil {
		t.Fatalf("esClient.BootstrapEmbedded failed: %v", err)
	}

	pool, err := pgxpool.New(t.Context(), pgDSN)
	if err != nil {
		t.Fatalf("pgxpool.New failed: %v", err)
	}
	t.Cleanup(pool.Close)

	suffix := uuid.New().String()[:8]
	tenantID := "it_t_" + suffix
	indexID := "it_idx_" + suffix
	pipelineSub := "it_pipe_" + suffix
	readerSub := "it_read_" + suffix

	if _, err = pool.Exec(t.Context(),
		`INSERT INTO findline_auth.tenants (tenant_id, name, status) VALUES ($1, $2, 'ACTIVE')`,
		tenantID, "Integration Tenant "+suffix,
	); err != nil {
		t.Fatalf("seed tenant: %v", err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(t.Context(), `DELETE FROM findline_auth.subject_grants WHERE logical_index_id = $1`, indexID)
		_, _ = pool.Exec(t.Context(), `DELETE FROM findline_auth.subjects WHERE subject_id IN ($1, $2)`, pipelineSub, readerSub)
		_, _ = pool.Exec(t.Context(), `DELETE FROM findline_auth.logical_indexes WHERE logical_index_id = $1`, indexID)
		_, _ = pool.Exec(t.Context(), `DELETE FROM findline_auth.tenants WHERE tenant_id = $1`, tenantID)
	})

	if _, err = pool.Exec(t.Context(),
		`INSERT INTO findline_auth.logical_indexes (logical_index_id, tenant_id, name, status) VALUES ($1, $2, $3, 'ACTIVE')`,
		indexID, tenantID, "Integration Index "+suffix,
	); err != nil {
		t.Fatalf("seed logical index: %v", err)
	}
	if _, err = pool.Exec(t.Context(),
		`INSERT INTO findline_auth.subjects (subject_id, tenant_id, subject_type, display_name, status) VALUES ($1, $2, 'SYSTEM_PIPELINE', $3, 'ACTIVE'), ($4, $2, 'SERVICE_ACCOUNT', $5, 'ACTIVE')`,
		pipelineSub, tenantID, "Pipeline "+suffix, readerSub, "Reader "+suffix,
	); err != nil {
		t.Fatalf("seed subjects: %v", err)
	}
	if _, err = pool.Exec(t.Context(),
		`INSERT INTO findline_auth.subject_grants (subject_id, logical_index_id, status, granted_by) VALUES ($1, $2, 'ACTIVE', 'integration-test')`,
		readerSub, indexID,
	); err != nil {
		t.Fatalf("seed grant: %v", err)
	}

	var router chi.Router
	fxApp := fx.New(
		fx.NopLogger,
		app.PlatformModule,
		app.RouterModule,
		fx.Decorate(func() *config.Config { return cfg }),
		fx.Provide(
			fx.Annotate(func() *postgres.Store { return pgStore },
				fx.As(new(auth.GrantStore)),
				fx.As(new(ingest.AccessValidator)),
			),
			fx.Annotate(func() app.Pinger { return pgStore }, fx.ResultTags(`name:"pg"`)),
			fx.Annotate(func() *esStorage.Client { return esClient },
				fx.As(fx.Self()),
			),
			fx.Annotate(func() app.Pinger { return esClient }, fx.ResultTags(`name:"es"`)),
			app.BulkClient,
			app.QueryESClient,
		),
		fx.Populate(&router),
	)
	if fxErr := fxApp.Err(); fxErr != nil {
		t.Fatalf("fx.New failed: %v", fxErr)
	}

	ts := httptest.NewServer(router)
	t.Cleanup(ts.Close)
	client := harness.NewClient(ts.URL, ts.Client())

	readyResp, err := client.Get(t.Context(), harness.RouteReadyz)
	harness.MustStatus(t, readyResp, err, http.StatusOK)

	eventID := uuid.New().String()
	needle := "it_live_needle_" + suffix
	eventJSON := harness.MakeEventAtJSON(
		eventID, time.Now().UTC().Format(time.RFC3339Nano),
		indexID, tenantID, harness.SvcTok01, string(domain.SeverityInfo), harness.EvtCodeX01, needle,
	)
	ingResp, err := client.PostEvent(t.Context(), pipelineSub, eventJSON)
	harness.MustStatus(t, ingResp, err, http.StatusCreated)

	streamName := domain.EventIndexPrefix + indexID
	refRes, err := esClient.Client().Indices.Refresh(esClient.Client().Indices.Refresh.WithIndex(streamName))
	if err != nil {
		t.Fatalf("ES refresh failed: %v", err)
	}
	if refRes != nil && refRes.Body != nil {
		_ = refRes.Body.Close()
	}
	t.Cleanup(func() {
		delRes, _ := esClient.Client().Indices.Delete([]string{streamName})
		if delRes != nil && delRes.Body != nil {
			_ = delRes.Body.Close()
		}
	})

	searchResp, err := client.PostSearch(t.Context(), readerSub, query.SearchRequest{
		Query:      needle,
		Pagination: new(query.PageRequest{Size: 10}),
	})
	res := harness.MustDecode[query.SearchResponse](t, searchResp, err, http.StatusOK)
	if res.Total.Value != 1 || len(res.Hits) != 1 || res.Hits[0].EventID != eventID {
		t.Fatalf("unexpected live search response: total=%d hits=%+v", res.Total.Value, res.Hits)
	}
	if res.Pagination == nil || res.Pagination.HasMore {
		t.Errorf("expected single-page has_more=false, got %+v", res.Pagination)
	}

	eventID2 := uuid.New().String()
	eventJSON2 := harness.MakeEventAtJSON(
		eventID2, time.Now().UTC().Format(time.RFC3339Nano),
		indexID, tenantID, harness.SvcTok01, string(domain.SeverityInfo), harness.EvtCodeX01, needle,
	)
	ingResp2, err := client.PostEvent(t.Context(), pipelineSub, eventJSON2)
	harness.MustStatus(t, ingResp2, err, http.StatusCreated)
	refRes2, err := esClient.Client().Indices.Refresh(esClient.Client().Indices.Refresh.WithIndex(streamName))
	if err == nil && refRes2 != nil && refRes2.Body != nil {
		_ = refRes2.Body.Close()
	}

	p1Resp, err := client.PostSearch(t.Context(), readerSub, query.SearchRequest{
		Query:      needle,
		Pagination: new(query.PageRequest{Size: 1}),
	})
	p1 := harness.MustDecode[query.SearchResponse](t, p1Resp, err, http.StatusOK)
	if p1.Pagination == nil || !p1.Pagination.HasMore || p1.Pagination.CursorToken == "" {
		t.Fatalf("expected has_more=true with cursor_token, got %+v", p1.Pagination)
	}
	delResp, err := client.DeletePIT(t.Context(), readerSub, map[string]string{"cursor_token": p1.Pagination.CursorToken})
	closeRes := harness.MustDecode[query.ClosePITResponse](t, delResp, err, http.StatusOK)
	if !closeRes.Closed {
		t.Errorf("expected closed=true, got %+v", closeRes)
	}
	_ = fmt.Sprintf("verified live stack %s", suffix)
}
