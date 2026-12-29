package app

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/elastic/go-elasticsearch/v9/esapi"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"go.uber.org/zap"

	"github.com/flexer2006/findline-core/internal/auth"
	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/ingest"
	"github.com/flexer2006/findline-core/internal/platform"
	"github.com/flexer2006/findline-core/internal/query"
)

const (
	testEphemeralKeyBytes = 32
	testSubject01         = "tok_s01"
	testTenant01          = "tok_t01"
	testIndex01           = "tok_idx_01"
	testEventID01         = "018e2c34-5678-7000-8000-000000000001"
	testPITID01           = "tok_pit_01"
	testStormConcurrency  = 50
	testValidEventJSON    = `{"event_id":"018e2c34-5678-7000-8000-000000000001","timestamp":"2000-01-01T00:00:00Z",` +
		`"logical_index_id":"tok_idx_01","tenant_id":"tok_t01","service":"tok_svc_01","severity":"INFO","event_code":"EVT_X01","message":"tok_msg_01","host":"h01.synth.invalid","trace_id":"tr_0001","payload":{"k01":"v01"}}`
)

type stubBulkClient struct{}

func (s *stubBulkClient) Bulk(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
	body := `{"took":1,"errors":false,"items":[{"create":{"_id":"` + testEventID01 + `","status":201,"result":"created"}}]}`
	return new(esapi.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader(body)),
	}), nil
}

type mockPinger struct {
	pingErr error
	delay   time.Duration
	calls   atomic.Int64
}

func (m *mockPinger) Ping(ctx context.Context) error {
	m.calls.Add(1)
	if m.delay > 0 {
		select {
		case <-time.After(m.delay):
			return m.pingErr
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return m.pingErr
}

type mockGrantStore struct{}

func (mockGrantStore) GetActiveGrants(context.Context, string) ([]domain.ActiveGrant, error) {
	return []domain.ActiveGrant{
		{LogicalIndexID: testIndex01, TenantID: testTenant01},
	}, nil
}

type stubQueryESClient struct{}

func (s *stubQueryESClient) Search(_ context.Context, _ io.Reader, _ []string, _ time.Duration) (*esapi.Response, error) {
	const emptyESBody = `{"took":1,"timed_out":false,"hits":{"total":{"value":0,"relation":"eq"},"hits":[]}}`
	return new(esapi.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader(emptyESBody)),
	}), nil
}

func (s *stubQueryESClient) OpenPointInTime(_ context.Context, _ []string, _ time.Duration) (string, error) {
	return testPITID01, nil
}

func (s *stubQueryESClient) ClosePointInTime(_ context.Context, _ string) error {
	return nil
}

func setupTestServerMux(
	pg, es Pinger,
	ingestHandler *ingest.Handler,
	queryHandler *query.Handler,
	subjectHeader string,
) chi.Router {
	cfg := config.Default()
	if subjectHeader != "" {
		cfg.Security.SubjectHeader = subjectHeader
	}
	return buildRouter(pg, es, ingestHandler, queryHandler, cfg, platform.NopLogger(), nil)
}

func TestRouter_Probes(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		pg, es                                         Pinger
		name, path, wantStatus, wantPGDiag, wantESDiag string
		wantCode                                       int
		checkDetail                                    bool
	}{
		{
			name:       "Healthz_Decoupled_Healthy",
			path:       routeHealthz,
			wantStatus: probeStatusOK,
			pg:         new(mockPinger{pingErr: errors.New("tok_pg_err")}),
			es:         new(mockPinger{pingErr: errors.New("tok_es_err")}),
			wantCode:   http.StatusOK,
		},
		{
			name:       "Livez_Decoupled_Healthy",
			path:       routeLivez,
			wantStatus: probeStatusOK,
			pg:         new(mockPinger{pingErr: errors.New("tok_pg_err")}),
			es:         new(mockPinger{pingErr: errors.New("tok_es_err")}),
			wantCode:   http.StatusOK,
		},
		{
			name:       "Startupz_Healthy",
			path:       routeStartupz,
			wantStatus: probeStatusStarted,
			wantCode:   http.StatusOK,
		},
		{
			name:        "Readyz_Healthy",
			path:        routeReadyz,
			wantStatus:  probeStatusReady,
			wantPGDiag:  probeStatusOK,
			wantESDiag:  probeStatusOK,
			pg:          new(mockPinger),
			es:          new(mockPinger),
			wantCode:    http.StatusOK,
			checkDetail: true,
		},
		{
			name:        "Readyz_PostgresDown",
			path:        routeReadyz,
			wantStatus:  probeStatusNotReady,
			wantPGDiag:  "tok_pg_refused",
			wantESDiag:  probeStatusOK,
			pg:          new(mockPinger{pingErr: errors.New("tok_pg_refused")}),
			es:          new(mockPinger),
			wantCode:    http.StatusServiceUnavailable,
			checkDetail: true,
		},
		{
			name:        "Readyz_ElasticsearchDown",
			path:        routeReadyz,
			wantStatus:  probeStatusNotReady,
			wantPGDiag:  probeStatusOK,
			wantESDiag:  "tok_es_timeout",
			pg:          new(mockPinger),
			es:          new(mockPinger{pingErr: errors.New("tok_es_timeout")}),
			wantCode:    http.StatusServiceUnavailable,
			checkDetail: true,
		},
		{
			name:        "Readyz_BothUninitialized",
			path:        routeReadyz,
			wantStatus:  probeStatusNotReady,
			wantPGDiag:  "postgres client uninitialized",
			wantESDiag:  "elasticsearch client uninitialized",
			pg:          nil,
			es:          nil,
			wantCode:    http.StatusServiceUnavailable,
			checkDetail: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mux := setupTestServerMux(tc.pg, tc.es, nil, nil, "")
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, tc.path, http.NoBody)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			if rec.Code != tc.wantCode {
				t.Fatalf("%s returned status %d, want %d", tc.path, rec.Code, tc.wantCode)
			}

			var resp readinessResponse
			if err := jsonv2.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("Failed to decode JSON: %v", err)
			}
			if resp.Status != tc.wantStatus {
				t.Errorf("%s status = %q, want %q", tc.path, resp.Status, tc.wantStatus)
			}
			if resp.Timestamp == "" {
				t.Errorf("%s missing timestamp", tc.path)
			}
			if tc.checkDetail {
				if resp.Details[depNamePostgres] != tc.wantPGDiag {
					t.Errorf("pg detail = %q, want %q", resp.Details[depNamePostgres], tc.wantPGDiag)
				}
				if resp.Details[depNameElasticsearch] != tc.wantESDiag {
					t.Errorf("es detail = %q, want %q", resp.Details[depNameElasticsearch], tc.wantESDiag)
				}
			}
		})
	}
}

func TestRouter_Routes(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.Security.CursorHMACSecret = newEphemeralTestKey(t)
	pg := new(mockPinger)
	es := new(mockPinger)
	ingestSvc := ingest.NewService(new(stubBulkClient), cfg.IngestLimits)
	ingestH := ingest.NewHandler(ingestSvc, cfg.IngestLimits)
	querySvc, err := query.NewService(auth.NewPGResolver(mockGrantStore{}), new(stubQueryESClient), cfg.SearchLimits, cfg.Security)
	if err != nil {
		t.Fatalf("query.NewService failed: %v", err)
	}
	queryH := query.NewHandler(querySvc)

	codec, err := query.NewCursorCodec(cfg.Security.CursorHMACSecret, cfg.Security.CursorLifetime)
	if err != nil {
		t.Fatalf("query.NewCursorCodec failed: %v", err)
	}
	validCursor, err := codec.GenerateCursor(new(query.CursorPayload{
		PITID:       testPITID01,
		SubjectID:   testSubject01,
		ScopeHash:   auth.ScopeHash([]string{testIndex01}),
		SearchAfter: []any{"2000-01-01T00:00:00Z", testEventID01},
	}))
	if err != nil {
		t.Fatalf("GenerateCursor failed: %v", err)
	}
	closePITBody := `{"cursor_token":"` + validCursor + `"}`

	mux := setupTestServerMux(pg, es, ingestH, queryH, config.DefaultSubjectHeader)

	tests := [...]struct {
		name, method, endpoint, contentType, body, subjectHdr string
		wantCode                                              int
	}{
		{
			name:        "Ingest_SingleEvent_MissingSubjectHeader_Returns401",
			method:      http.MethodPost,
			endpoint:    routePrefixV1 + "/events",
			contentType: platform.MediaTypeJSON,
			body:        testValidEventJSON,
			wantCode:    http.StatusUnauthorized,
		},
		{
			name:        "Ingest_SingleEvent",
			method:      http.MethodPost,
			endpoint:    routePrefixV1 + "/events",
			contentType: platform.MediaTypeJSON,
			body:        testValidEventJSON,
			subjectHdr:  testSubject01,
			wantCode:    http.StatusCreated,
		},
		{
			name:        "Ingest_SingleEvent_Alias_MissingSubjectHeader_Returns401",
			method:      http.MethodPost,
			endpoint:    routePrefixAPIV1 + "/events",
			contentType: platform.MediaTypeJSON,
			body:        testValidEventJSON,
			wantCode:    http.StatusUnauthorized,
		},
		{
			name:        "Ingest_SingleEvent_Alias",
			method:      http.MethodPost,
			endpoint:    routePrefixAPIV1 + "/events",
			contentType: platform.MediaTypeJSON,
			body:        testValidEventJSON,
			subjectHdr:  testSubject01,
			wantCode:    http.StatusCreated,
		},
		{
			name:        "Ingest_BatchNDJSON_MissingSubjectHeader_Returns401",
			method:      http.MethodPost,
			endpoint:    routePrefixV1 + "/events/batch",
			contentType: platform.MediaTypeXNDJSON,
			body:        testValidEventJSON + "\n",
			wantCode:    http.StatusUnauthorized,
		},
		{
			name:        "Ingest_BatchNDJSON",
			method:      http.MethodPost,
			endpoint:    routePrefixV1 + "/events/batch",
			contentType: platform.MediaTypeXNDJSON,
			body:        testValidEventJSON + "\n",
			subjectHdr:  testSubject01,
			wantCode:    http.StatusOK,
		},
		{
			name:        "Ingest_BatchNDJSON_Alias_MissingSubjectHeader_Returns401",
			method:      http.MethodPost,
			endpoint:    routePrefixAPIV1 + "/events/batch",
			contentType: platform.MediaTypeXNDJSON,
			body:        testValidEventJSON + "\n",
			wantCode:    http.StatusUnauthorized,
		},
		{
			name:        "Ingest_BatchNDJSON_Alias",
			method:      http.MethodPost,
			endpoint:    routePrefixAPIV1 + "/events/batch",
			contentType: platform.MediaTypeXNDJSON,
			body:        testValidEventJSON + "\n",
			subjectHdr:  testSubject01,
			wantCode:    http.StatusOK,
		},
		{
			name:        "Search_MissingSubjectHeader_Returns401",
			method:      http.MethodPost,
			endpoint:    routePrefixV1 + "/search",
			contentType: platform.MediaTypeJSON,
			body:        "{}",
			subjectHdr:  "",
			wantCode:    http.StatusUnauthorized,
		},
		{
			name:        "Search_WithSubjectHeader_Returns200",
			method:      http.MethodPost,
			endpoint:    routePrefixV1 + "/search",
			contentType: platform.MediaTypeJSON,
			body:        "{}",
			subjectHdr:  testSubject01,
			wantCode:    http.StatusOK,
		},
		{
			name:        "Search_Alias_MissingSubjectHeader_Returns401",
			method:      http.MethodPost,
			endpoint:    routePrefixAPIV1 + "/search",
			contentType: platform.MediaTypeJSON,
			body:        "{}",
			subjectHdr:  "",
			wantCode:    http.StatusUnauthorized,
		},
		{
			name:        "Search_Alias_WithSubjectHeader_Returns200",
			method:      http.MethodPost,
			endpoint:    routePrefixAPIV1 + "/search",
			contentType: platform.MediaTypeJSON,
			body:        "{}",
			subjectHdr:  testSubject01,
			wantCode:    http.StatusOK,
		},
		{
			name:        "ClosePIT_MissingSubjectHeader_Returns401",
			method:      http.MethodDelete,
			endpoint:    routePrefixV1 + "/search/pit",
			contentType: platform.MediaTypeJSON,
			body:        closePITBody,
			subjectHdr:  "",
			wantCode:    http.StatusUnauthorized,
		},
		{
			name:        "ClosePIT_WithSubjectHeader_Returns200",
			method:      http.MethodDelete,
			endpoint:    routePrefixV1 + "/search/pit",
			contentType: platform.MediaTypeJSON,
			body:        closePITBody,
			subjectHdr:  testSubject01,
			wantCode:    http.StatusOK,
		},
		{
			name:        "ClosePIT_Alias_MissingSubjectHeader_Returns401",
			method:      http.MethodDelete,
			endpoint:    routePrefixAPIV1 + "/search/pit",
			contentType: platform.MediaTypeJSON,
			body:        closePITBody,
			subjectHdr:  "",
			wantCode:    http.StatusUnauthorized,
		},
		{
			name:        "ClosePIT_Alias_WithSubjectHeader_Returns200",
			method:      http.MethodDelete,
			endpoint:    routePrefixAPIV1 + "/search/pit",
			contentType: platform.MediaTypeJSON,
			body:        closePITBody,
			subjectHdr:  testSubject01,
			wantCode:    http.StatusOK,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.endpoint, strings.NewReader(tc.body))
			if tc.contentType != "" {
				req.Header.Set(platform.HeaderContentType, tc.contentType)
			}
			if tc.subjectHdr != "" {
				req.Header.Set(config.DefaultSubjectHeader, tc.subjectHdr)
			}
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != tc.wantCode {
				t.Fatalf("%s status = %d, want %d", tc.endpoint, rec.Code, tc.wantCode)
			}
		})
	}
}

func newEphemeralTestKey(t *testing.T) string {
	t.Helper()
	var buf [testEphemeralKeyBytes]byte
	if _, err := rand.Read(buf[:]); err != nil {
		t.Fatalf("rand.Read failed: %v", err)
	}
	return base64.RawURLEncoding.EncodeToString(buf[:])
}

func assertErrorResponse(t *testing.T, mux http.Handler, req *http.Request, wantStatus int, wantCode domain.ErrorCode) {
	t.Helper()
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != wantStatus {
		t.Fatalf("%s %s status = %d, want %d (body=%s)", req.Method, req.URL.Path, rec.Code, wantStatus, rec.Body.String())
	}
	if ct := rec.Header().Get(platform.HeaderContentType); !strings.HasPrefix(ct, platform.MediaTypeJSON) {
		t.Errorf("%s %s Content-Type = %q, want %s", req.Method, req.URL.Path, ct, platform.MediaTypeJSON)
	}

	var errResp query.ErrorResponse
	if err := jsonv2.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("%s %s invalid JSON body %q: %v", req.Method, req.URL.Path, rec.Body.String(), err)
	}
	if errResp.Code != wantCode {
		t.Errorf("%s %s code = %q, want %q", req.Method, req.URL.Path, errResp.Code, wantCode)
	}
	if errResp.Message == "" || errResp.Error == "" {
		t.Errorf("%s %s expected non-empty message and error, got %+v", req.Method, req.URL.Path, errResp)
	}
	if errResp.Message != errResp.Error {
		t.Errorf("%s %s message %q != error %q", req.Method, req.URL.Path, errResp.Message, errResp.Error)
	}
}

func TestRouter_OpenAPIContractErrors(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.Security.CursorHMACSecret = newEphemeralTestKey(t)
	pg := new(mockPinger)
	es := new(mockPinger)
	ingestSvc := ingest.NewService(new(stubBulkClient), cfg.IngestLimits)
	ingestH := ingest.NewHandler(ingestSvc, cfg.IngestLimits)
	querySvc, err := query.NewService(auth.NewPGResolver(mockGrantStore{}), nil, cfg.SearchLimits, cfg.Security)
	if err != nil {
		t.Fatalf("query.NewService failed: %v", err)
	}
	queryH := query.NewHandler(querySvc)

	mux := setupTestServerMux(pg, es, ingestH, queryH, cfg.Security.SubjectHeader)

	tests := [...]struct {
		name, method, endpoint, body, subjectHdr string
		wantCode                                 domain.ErrorCode
		wantStatus                               int
	}{
		{
			name:       "GET_unknown_root_returns_404_JSON",
			method:     http.MethodGet,
			endpoint:   "/tok_missing",
			wantStatus: http.StatusNotFound,
			wantCode:   codeNotFound,
		},
		{
			name:       "GET_unknown_v1_returns_404_JSON",
			method:     http.MethodGet,
			endpoint:   routePrefixV1 + "/tok_missing",
			wantStatus: http.StatusNotFound,
			wantCode:   codeNotFound,
		},
		{
			name:       "GET_v1_search_returns_405_JSON",
			method:     http.MethodGet,
			endpoint:   routePrefixV1 + "/search",
			wantStatus: http.StatusMethodNotAllowed,
			wantCode:   domain.CodeMethodNotAllowed,
		},
		{
			name:       "GET_api_v1_search_returns_405_JSON",
			method:     http.MethodGet,
			endpoint:   routePrefixAPIV1 + "/search",
			wantStatus: http.StatusMethodNotAllowed,
			wantCode:   domain.CodeMethodNotAllowed,
		},
		{
			name:       "POST_v1_search_pit_returns_405_JSON",
			method:     http.MethodPost,
			endpoint:   routePrefixV1 + "/search/pit",
			wantStatus: http.StatusMethodNotAllowed,
			wantCode:   domain.CodeMethodNotAllowed,
		},
		{
			name:       "POST_api_v1_search_pit_returns_405_JSON",
			method:     http.MethodPost,
			endpoint:   routePrefixAPIV1 + "/search/pit",
			wantStatus: http.StatusMethodNotAllowed,
			wantCode:   domain.CodeMethodNotAllowed,
		},
		{
			name:       "DELETE_v1_search_pit_empty_params_returns_400_JSON",
			method:     http.MethodDelete,
			endpoint:   routePrefixV1 + "/search/pit",
			subjectHdr: testSubject01,
			wantStatus: http.StatusBadRequest,
			wantCode:   domain.CodeInvalidQuery,
		},
		{
			name:       "DELETE_api_v1_search_pit_empty_params_returns_400_JSON",
			method:     http.MethodDelete,
			endpoint:   routePrefixAPIV1 + "/search/pit",
			subjectHdr: testSubject01,
			wantStatus: http.StatusBadRequest,
			wantCode:   domain.CodeInvalidQuery,
		},
		{
			name:       "DELETE_v1_search_pit_whitespace_body_returns_400_JSON",
			method:     http.MethodDelete,
			endpoint:   routePrefixV1 + "/search/pit",
			body:       `{"pit_id":"   ","cursor_token":"  "}`,
			subjectHdr: testSubject01,
			wantStatus: http.StatusBadRequest,
			wantCode:   domain.CodeInvalidQuery,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var bodyReader io.Reader = http.NoBody
			if tc.body != "" {
				bodyReader = strings.NewReader(tc.body)
			}
			req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.endpoint, bodyReader)
			if tc.body != "" {
				req.Header.Set(platform.HeaderContentType, platform.MediaTypeJSON)
			}
			if tc.subjectHdr != "" {
				req.Header.Set(cfg.Security.SubjectHeader, tc.subjectHdr)
			}

			assertErrorResponse(t, mux, req, tc.wantStatus, tc.wantCode)
		})
	}
}

func TestRouter_Readiness_Resilience_Synctest(t *testing.T) {
	tests := [...]struct {
		pgClient     *mockPinger
		esClient     *mockPinger
		wantDetails  map[string]string
		name         string
		wantReady    string
		wantCode     int
		concurrency  int
		checkElapsed bool
	}{
		{
			name:         "Timeout_BothHanging",
			wantReady:    probeStatusNotReady,
			pgClient:     new(mockPinger{delay: 10 * time.Second}),
			esClient:     new(mockPinger{delay: 10 * time.Second}),
			wantDetails:  map[string]string{depNamePostgres: "context deadline exceeded", depNameElasticsearch: "context deadline exceeded"},
			wantCode:     http.StatusServiceUnavailable,
			checkElapsed: true,
		},
		{
			name:         "Timeout_ESHanging_PGHealthy",
			wantReady:    probeStatusNotReady,
			pgClient:     new(mockPinger{delay: 20 * time.Millisecond}),
			esClient:     new(mockPinger{delay: 10 * time.Second}),
			wantDetails:  map[string]string{depNamePostgres: probeStatusOK, depNameElasticsearch: "context deadline exceeded"},
			wantCode:     http.StatusServiceUnavailable,
			checkElapsed: true,
		},
		{
			name:        "ConcurrentStorm_50RequestsCoalescedUnderFailure",
			wantReady:   probeStatusNotReady,
			pgClient:    new(mockPinger{delay: 10 * time.Millisecond, pingErr: errors.New("tok_pg_down")}),
			esClient:    new(mockPinger{delay: 15 * time.Millisecond, pingErr: errors.New("tok_es_down")}),
			concurrency: testStormConcurrency,
			wantCode:    http.StatusServiceUnavailable,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mux := buildRouter(
					tc.pgClient,
					tc.esClient,
					nil,
					nil,
					config.Default(),
					platform.NopLogger(),
					nil,
				)

				if tc.concurrency > 0 {
					var wg sync.WaitGroup
					statusCodes := make([]int, tc.concurrency)

					for i := range tc.concurrency {
						wg.Go(func() {
							req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, routeReadyz, http.NoBody)
							rec := httptest.NewRecorder()
							mux.ServeHTTP(rec, req)
							statusCodes[i] = rec.Code
						})
					}

					wg.Wait()

					for i, code := range statusCodes {
						if code != tc.wantCode {
							t.Fatalf("Request %d returned status %d, want %d", i, code, tc.wantCode)
						}
					}
					if pgCalls := tc.pgClient.calls.Load(); pgCalls >= int64(tc.concurrency) {
						t.Errorf("expected singleflight coalescing on readyz, got %d PG pings for %d requests", pgCalls, tc.concurrency)
					}
					return
				}

				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, routeReadyz, http.NoBody)
				rec := httptest.NewRecorder()

				start := time.Now()
				mux.ServeHTTP(rec, req)
				elapsed := time.Since(start)

				if rec.Code != tc.wantCode {
					t.Fatalf("Expected status %d, got %d", tc.wantCode, rec.Code)
				}
				if tc.checkElapsed && elapsed != config.DefaultReadinessTimeout {
					t.Fatalf("Expected deterministic virtual timeout of %v, got %v", config.DefaultReadinessTimeout, elapsed)
				}

				var resp readinessResponse
				if err := jsonv2.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
					t.Fatalf("Failed to decode JSON: %v", err)
				}
				if resp.Status != tc.wantReady {
					t.Errorf("Status = %s, want %s", resp.Status, tc.wantReady)
				}
				if !maps.Equal(resp.Details, tc.wantDetails) {
					t.Errorf("Details = %v, want %v", resp.Details, tc.wantDetails)
				}
			})
		})
	}
}

func TestRouter_PanicRoutesThroughZapLogger(t *testing.T) {
	t.Parallel()

	var logBuf bytes.Buffer
	logger, err := platform.NewLoggerWithOptions(platform.LogOptions{Writer: &logBuf, Level: "info"})
	if err != nil {
		t.Fatalf("NewLoggerWithOptions failed: %v", err)
	}

	mux := buildRouter(new(mockPinger), new(mockPinger), nil, nil, config.Default(), logger, nil)
	mux.Get("/tok_panic", func(http.ResponseWriter, *http.Request) {
		panic("tok_panic_boom")
	})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/tok_panic", http.NoBody)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}

	lines := strings.Split(strings.TrimSpace(logBuf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 structured JSON log lines (panic + access), got %d:\n%s", len(lines), logBuf.String())
	}

	var panicEntry map[string]any
	if uErr := jsonv2.Unmarshal([]byte(lines[0]), &panicEntry); uErr != nil {
		t.Fatalf("unmarshal panic log line: %v", uErr)
	}
	if panicEntry["msg"] != "http_panic_recovered" {
		t.Errorf("first log msg = %v, want http_panic_recovered", panicEntry["msg"])
	}
	if panicEntry["panic"] != "tok_panic_boom" {
		t.Errorf("panic field = %v, want tok_panic_boom", panicEntry["panic"])
	}

	var accessEntry map[string]any
	if uErr := jsonv2.Unmarshal([]byte(lines[1]), &accessEntry); uErr != nil {
		t.Fatalf("unmarshal access log line: %v", uErr)
	}
	if accessEntry["msg"] != "http_access" {
		t.Errorf("second log msg = %v, want http_access", accessEntry["msg"])
	}
}

func TestRouter_ClientIPFromRemoteAddr(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		headers      map[string]string
		name         string
		remoteAddr   string
		wantClientIP string
	}{
		{
			name:         "ignores_spoofed_xff_and_real_ip_headers",
			remoteAddr:   "203.0.113.42:54321",
			headers:      map[string]string{"X-Forwarded-For": "198.51.100.1", "X-Real-IP": "198.51.100.2"},
			wantClientIP: "203.0.113.42",
		},
		{
			name:         "folds_ipv4_mapped_ipv6_remote_addr",
			remoteAddr:   "[::ffff:192.0.2.10]:12345",
			headers:      map[string]string{"X-Forwarded-For": "127.0.0.1"},
			wantClientIP: "192.0.2.10",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var logBuf bytes.Buffer
			logger, lErr := platform.NewLoggerWithOptions(platform.LogOptions{Writer: &logBuf, Level: "info"})
			if lErr != nil {
				t.Fatalf("NewLoggerWithOptions failed: %v", lErr)
			}

			mux := buildRouter(
				new(mockPinger),
				new(mockPinger),
				nil,
				nil,
				config.Default(),
				logger,
				nil,
			)

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, routeHealthz, http.NoBody)
			req.RemoteAddr = tc.remoteAddr
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}

			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200", rec.Code)
			}
			if req.RemoteAddr != tc.remoteAddr {
				t.Fatalf("RemoteAddr mutated from %q to %q", tc.remoteAddr, req.RemoteAddr)
			}

			lines := strings.Split(strings.TrimSpace(logBuf.String()), "\n")
			if len(lines) != 1 || lines[0] == "" {
				t.Fatalf("expected 1 http_access log entry, got %d (%q)", len(lines), logBuf.String())
			}
			var fields map[string]any
			if uErr := jsonv2.Unmarshal([]byte(lines[0]), &fields); uErr != nil {
				t.Fatalf("unmarshal log line: %v", uErr)
			}
			if fields["msg"] != "http_access" {
				t.Fatalf("expected msg http_access, got %v", fields["msg"])
			}
			gotIP, ok := fields["client_ip"].(string)
			if !ok || gotIP != tc.wantClientIP {
				t.Errorf("client_ip = %q, want %q", gotIP, tc.wantClientIP)
			}
			gotRemote, ok := fields["remote_addr"].(string)
			if !ok || gotRemote != tc.remoteAddr {
				t.Errorf("remote_addr = %q, want %q", gotRemote, tc.remoteAddr)
			}
			if reqID, hasID := fields["request_id"].(string); !hasID || reqID == "" {
				t.Errorf("expected non-empty request_id field, got %v", fields["request_id"])
			}
		})
	}
}

func TestRouter_Readiness_ClientCanceledReturns503(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pg := new(mockPinger{delay: 5 * time.Second})
		es := new(mockPinger{delay: 5 * time.Second})
		mux := buildRouter(pg, es, nil, nil, config.Default(), platform.NopLogger(), nil)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, routeReadyz, http.NoBody)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503", rec.Code)
		}
		var resp readinessResponse
		if err := jsonv2.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("unmarshal readyz response: %v", err)
		}
		if resp.Status != probeStatusNotReady {
			t.Errorf("status = %q, want %q", resp.Status, probeStatusNotReady)
		}
		if resp.Details[depNamePostgres] != context.Canceled.Error() || resp.Details[depNameElasticsearch] != context.Canceled.Error() {
			t.Errorf("unexpected details: %v", resp.Details)
		}

		time.Sleep(config.DefaultReadinessTimeout)
		synctest.Wait()
	})
}

func TestZapLogFormatter_NewLogEntryBranches(t *testing.T) {
	t.Parallel()

	t.Run("nil logger falls back to nop without panicking", func(t *testing.T) {
		t.Parallel()
		f := &zapLogFormatter{logger: nil}
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, routeHealthz, http.NoBody)
		entry := f.NewLogEntry(req)
		entry.Write(http.StatusOK, 0, nil, time.Millisecond, nil)
		entry.Panic("tok_panic", []byte("stack"))
	})

	t.Run("subject_id, chi GetReqID fallback, and redactingCore parity on Write and Panic", func(t *testing.T) {
		t.Parallel()
		var buf bytes.Buffer
		baseLogger, err := platform.NewLoggerWithOptions(platform.LogOptions{Writer: &buf, Level: "info"})
		if err != nil {
			t.Fatalf("NewLoggerWithOptions failed: %v", err)
		}
		logger := baseLogger.With(zap.String("password", "tok_secret_pw"), zap.String("api_key", "tok_secret_key"))

		ctx := context.WithValue(t.Context(), middleware.RequestIDKey, "tok_chi_req_01")
		ctx = platform.ContextWithSubjectID(ctx, testSubject01)
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, routePrefixV1+"/search", http.NoBody)
		req.RemoteAddr = "198.51.100.5:4000"

		f := &zapLogFormatter{logger: logger}
		entry := f.NewLogEntry(req)
		entry.Write(http.StatusCreated, 42, nil, 2*time.Millisecond, nil)
		entry.Panic("tok_panic_val", []byte("tok_stack"))

		lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
		if len(lines) != 2 {
			t.Fatalf("expected 2 log lines (access + panic), got %d:\n%s", len(lines), buf.String())
		}
		for i, wantMsg := range [...]string{"http_access", "http_panic_recovered"} {
			var parsed map[string]any
			if uErr := jsonv2.Unmarshal([]byte(lines[i]), &parsed); uErr != nil {
				t.Fatalf("unmarshal line %d: %v", i, uErr)
			}
			if parsed["msg"] != wantMsg {
				t.Errorf("line %d msg = %v, want %q", i, parsed["msg"], wantMsg)
			}
			if parsed["request_id"] != "tok_chi_req_01" {
				t.Errorf("line %d request_id = %v, want tok_chi_req_01", i, parsed["request_id"])
			}
			if parsed["subject_id"] != testSubject01 {
				t.Errorf("line %d subject_id = %v, want %s", i, parsed["subject_id"], testSubject01)
			}
			if parsed["password"] != platform.RedactedValue {
				t.Errorf("line %d password = %v, want %q", i, parsed["password"], platform.RedactedValue)
			}
			if parsed["api_key"] != platform.RedactedValue {
				t.Errorf("line %d api_key = %v, want %q", i, parsed["api_key"], platform.RedactedValue)
			}
		}
	})

	t.Run("platform request_id takes precedence over chi GetReqID", func(t *testing.T) {
		t.Parallel()
		var buf bytes.Buffer
		logger, err := platform.NewLoggerWithOptions(platform.LogOptions{Writer: &buf, Level: "info"})
		if err != nil {
			t.Fatalf("NewLoggerWithOptions failed: %v", err)
		}

		ctx := context.WithValue(t.Context(), middleware.RequestIDKey, "tok_chi_req_02")
		ctx = platform.ContextWithRequestID(ctx, "tok_plat_req_02")
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, routeHealthz, http.NoBody)

		entry := (&zapLogFormatter{logger: logger}).NewLogEntry(req)
		entry.Write(http.StatusOK, 10, nil, time.Millisecond, nil)

		var parsed map[string]any
		if uErr := jsonv2.Unmarshal(bytes.TrimSpace(buf.Bytes()), &parsed); uErr != nil {
			t.Fatalf("unmarshal log line: %v", uErr)
		}
		if parsed["request_id"] != "tok_plat_req_02" {
			t.Errorf("request_id = %v, want tok_plat_req_02", parsed["request_id"])
		}
		if _, hasSubj := parsed["subject_id"]; hasSubj {
			t.Errorf("expected no subject_id when absent from ctx, got %v", parsed["subject_id"])
		}
	})
}

func BenchmarkProbeHealthz(b *testing.B) {
	mux := buildRouter(new(mockPinger), new(mockPinger), nil, nil, config.Default(), platform.NopLogger(), nil)
	req := httptest.NewRequestWithContext(b.Context(), http.MethodGet, routeHealthz, http.NoBody)
	b.ReportAllocs()
	for range b.N {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
	}
}

func BenchmarkRequestLogger(b *testing.B) {
	logger, err := platform.NewLoggerWithOptions(platform.LogOptions{Writer: io.Discard, Level: "info"})
	if err != nil {
		b.Fatalf("NewLoggerWithOptions failed: %v", err)
	}
	mux := buildRouter(new(mockPinger), new(mockPinger), nil, nil, config.Default(), logger, nil)
	req := httptest.NewRequestWithContext(b.Context(), http.MethodGet, routeHealthz, http.NoBody)
	b.ReportAllocs()
	for range b.N {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
	}
}
