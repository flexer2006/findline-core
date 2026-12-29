package query

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/elastic/go-elasticsearch/v9/esapi"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/flexer2006/findline-core/internal/auth"
	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
)

type mockAuthResolver struct {
	resolveFn func(ctx context.Context, subjectID string) (*auth.Scope, error)
}

func (m *mockAuthResolver) ResolveGrants(ctx context.Context, subjectID string) (*auth.Scope, error) {
	if m.resolveFn != nil {
		return m.resolveFn(ctx, subjectID)
	}
	return nil, nil
}

type mockESClient struct {
	searchFn                                func(ctx context.Context, body io.Reader, index []string, timeout time.Duration) (*esapi.Response, error)
	openPITFn                               func(ctx context.Context, index []string, keepAlive time.Duration) (string, error)
	closePITFn                              func(ctx context.Context, pitID string) error
	searchCalls, openPITCalls, closePITCall atomic.Int64
}

func (m *mockESClient) Search(ctx context.Context, body io.Reader, index []string, timeout time.Duration) (*esapi.Response, error) {
	m.searchCalls.Add(1)
	if m.searchFn != nil {
		return m.searchFn(ctx, body, index, timeout)
	}
	return new(esapi.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(bytes.NewReader([]byte(`{"took": 5, "hits": {"total": {"value": 0, "relation": "eq"}, "hits": []}}`))),
	}), nil
}

func (m *mockESClient) OpenPointInTime(ctx context.Context, index []string, keepAlive time.Duration) (string, error) {
	m.openPITCalls.Add(1)
	if m.openPITFn != nil {
		return m.openPITFn(ctx, index, keepAlive)
	}
	return "tok_pit_01", nil
}

func (m *mockESClient) ClosePointInTime(ctx context.Context, pitID string) error {
	m.closePITCall.Add(1)
	if m.closePITFn != nil {
		return m.closePITFn(ctx, pitID)
	}
	return nil
}

func mustNewTestService(
	t *testing.T,
	resolver auth.Resolver,
	esClient ESClient,
	limits config.SearchLimits,
	secCfg config.Security,
	loggers ...*zap.Logger,
) *Service {
	t.Helper()
	svc, err := NewService(resolver, esClient, limits, secCfg, loggers...)
	if err != nil {
		t.Fatalf("NewService failed: %v", err)
	}
	return svc
}

func defaultSingleIndexResolver() *mockAuthResolver {
	return new(mockAuthResolver{
		resolveFn: func(_ context.Context, subjectID string) (*auth.Scope, error) {
			return new(auth.Scope{
				SubjectID:       subjectID,
				LogicalIndexIDs: []string{"tok_idx_01"},
				TenantID:        "tok_t01",
				ScopeHash:       auth.ScopeHash([]string{"tok_idx_01"}),
			}), nil
		},
	})
}

func TestNewService_FailClosedOnInvalidCursorSecret(t *testing.T) {
	t.Parallel()
	cfg := config.Default()
	if _, err := NewService(new(mockAuthResolver), new(mockESClient), cfg.SearchLimits, cfg.Security); err == nil {
		t.Fatal("expected NewService to fail closed when CursorHMACSecret is empty")
	}
}

func TestService_SearchAuthorizationAndFailClosed(t *testing.T) {
	t.Parallel()
	limits := config.Default().SearchLimits
	secCfg := config.Security{
		CursorHMACSecret: newEphemeralTestKey(t),
		CursorLifetime:   config.DefaultCursorLifetime,
		PITKeepAlive:     config.DefaultPITKeepAlive,
	}

	t.Run("missing subject identity returns ErrMissingSubject", func(t *testing.T) {
		t.Parallel()
		mockES := new(mockESClient)
		svc := mustNewTestService(t, new(mockAuthResolver), mockES, limits, secCfg)

		_, err := svc.Search(t.Context(), new(SearchRequest))
		if !errors.Is(err, domain.ErrMissingSubject) {
			t.Errorf("expected ErrMissingSubject, got %v", err)
		}
		if mockES.searchCalls.Load() > 0 {
			t.Errorf("zero ES queries expected, got %d", mockES.searchCalls.Load())
		}
	})

	t.Run("database error or timeout fails closed with zero ES calls", func(t *testing.T) {
		t.Parallel()
		mockResolver := new(mockAuthResolver{
			resolveFn: func(_ context.Context, _ string) (*auth.Scope, error) {
				return nil, context.DeadlineExceeded
			},
		})
		mockES := new(mockESClient)
		svc := mustNewTestService(t, mockResolver, mockES, limits, secCfg)

		ctx := auth.ContextWithSubject(t.Context(), "tok_s01")
		_, err := svc.Search(ctx, new(SearchRequest))
		if !errors.Is(err, domain.ErrAuthLookupFailed) {
			t.Errorf("expected ErrAuthLookupFailed, got %v", err)
		}
		if mockES.searchCalls.Load() > 0 {
			t.Fatalf("CRITICAL SECURITY VIOLATION: ES query was dispatched despite DB failure (%d calls)", mockES.searchCalls.Load())
		}
	})

	t.Run("ErrMissingSubject from ResolveGrants is preserved without masking", func(t *testing.T) {
		t.Parallel()
		mockResolver := new(mockAuthResolver{
			resolveFn: func(_ context.Context, _ string) (*auth.Scope, error) {
				return nil, domain.ErrMissingSubject
			},
		})
		mockES := new(mockESClient)
		svc := mustNewTestService(t, mockResolver, mockES, limits, secCfg)

		ctx := auth.ContextWithSubject(t.Context(), "tok_s01")
		_, err := svc.Search(ctx, new(SearchRequest))
		if !errors.Is(err, domain.ErrMissingSubject) {
			t.Errorf("expected ErrMissingSubject, got %v", err)
		}
		if errors.Is(err, domain.ErrAuthLookupFailed) {
			t.Errorf("ErrMissingSubject must not be masked with ErrAuthLookupFailed: %v", err)
		}
		if mockES.searchCalls.Load() > 0 {
			t.Fatalf("zero ES queries expected, got %d", mockES.searchCalls.Load())
		}
	})

	t.Run("ErrAuthLookupFailed from ResolveGrants is not double-wrapped", func(t *testing.T) {
		t.Parallel()
		sentinel := fmt.Errorf("%w: db timeout", domain.ErrAuthLookupFailed)
		mockResolver := new(mockAuthResolver{
			resolveFn: func(_ context.Context, _ string) (*auth.Scope, error) {
				return nil, sentinel
			},
		})
		mockES := new(mockESClient)
		svc := mustNewTestService(t, mockResolver, mockES, limits, secCfg)

		ctx := auth.ContextWithSubject(t.Context(), "tok_s01")
		_, err := svc.Search(ctx, new(SearchRequest))
		if !errors.Is(err, domain.ErrAuthLookupFailed) {
			t.Errorf("expected ErrAuthLookupFailed, got %v", err)
		}
		if err.Error() != sentinel.Error() {
			t.Errorf("expected unwrapped sentinel %q, got double-wrapped %q", sentinel, err)
		}
	})

	t.Run("zero active grants returns empty response with zero ES calls", func(t *testing.T) {
		t.Parallel()
		mockResolver := new(mockAuthResolver{
			resolveFn: func(_ context.Context, subjectID string) (*auth.Scope, error) {
				return new(auth.Scope{
					SubjectID:       subjectID,
					LogicalIndexIDs: []string{},
					TenantID:        "",
					ScopeHash:       auth.ScopeHash(nil),
				}), nil
			},
		})
		mockES := new(mockESClient)
		svc := mustNewTestService(t, mockResolver, mockES, limits, secCfg)

		ctx := auth.ContextWithSubject(t.Context(), "tok_s01")
		resp, err := svc.Search(ctx, new(SearchRequest))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if resp.Total.Value != 0 || len(resp.Hits) != 0 {
			t.Errorf("expected 0 hits, got total=%d, hits=%d", resp.Total.Value, len(resp.Hits))
		}
		if mockES.searchCalls.Load() > 0 {
			t.Fatalf("CRITICAL SECURITY VIOLATION: ES query was dispatched for subject with 0 grants (%d calls)", mockES.searchCalls.Load())
		}
		raw, mErr := jsonv2.Marshal(resp)
		if mErr != nil {
			t.Fatalf("jsonv2.Marshal(emptySearchResponse) failed: %v", mErr)
		}
		if !bytes.Contains(raw, []byte(`"hits":[]`)) {
			t.Errorf("expected empty hits array in JSON, got %s", raw)
		}
		if !bytes.Contains(raw, []byte(`"total":{"relation":"eq","value":0}`)) {
			t.Errorf("expected zero total in JSON, got %s", raw)
		}
		for _, omitted := range [...]string{`"facets"`, `"timeline"`, `"suggestions"`} {
			if bytes.Contains(raw, []byte(omitted)) {
				t.Errorf("expected %s to be omitted from empty response JSON, got %s", omitted, raw)
			}
		}
	})

	t.Run("unpermitted index filter returns ErrAccessDenied with zero ES calls", func(t *testing.T) {
		t.Parallel()
		mockES := new(mockESClient)
		svc := mustNewTestService(t, defaultSingleIndexResolver(), mockES, limits, secCfg)

		ctx := auth.ContextWithSubject(t.Context(), "tok_s01")
		req := new(SearchRequest{
			Filters: SearchFilters{
				LogicalIndexID: "tok_idx_02",
			},
		})
		_, err := svc.Search(ctx, req)
		if !errors.Is(err, domain.ErrAccessDenied) {
			t.Errorf("expected ErrAccessDenied, got %v", err)
		}
		if mockES.searchCalls.Load() > 0 {
			t.Fatalf("CRITICAL SECURITY VIOLATION: ES query was dispatched for forbidden index (%d calls)", mockES.searchCalls.Load())
		}
	})

	t.Run("invalid query bounds rejected before opening PIT (zero PIT leak)", func(t *testing.T) {
		t.Parallel()
		mockES := new(mockESClient)
		svc := mustNewTestService(t, defaultSingleIndexResolver(), mockES, limits, secCfg)

		ctx := auth.ContextWithSubject(t.Context(), "tok_s01")
		req := new(SearchRequest{
			Timeline:   new(TimelineSpec{Interval: "2h"}),
			Pagination: new(PageRequest{Size: 10}),
		})
		_, err := svc.Search(ctx, req)
		if !errors.Is(err, domain.ErrInvalidTimeline) {
			t.Errorf("expected ErrInvalidTimeline, got %v", err)
		}
		if mockES.openPITCalls.Load() != 0 {
			t.Fatalf("expected 0 OpenPointInTime calls on invalid bounds, got %d", mockES.openPITCalls.Load())
		}
		if mockES.searchCalls.Load() != 0 {
			t.Fatalf("expected 0 Search calls on invalid bounds, got %d", mockES.searchCalls.Load())
		}
	})

	t.Run("successful search with hits, facets, timeline, shards, and collate-filtered suggestions", func(t *testing.T) {
		t.Parallel()
		rawJSON := `{
			"took": 12,
			"timed_out": false,
			"_shards": {"total": 3, "successful": 2, "skipped": 0, "failed": 1},
			"hits": {
				"total": {"value": 1, "relation": "eq"},
				"hits": [
					{
						"_id": "tok_evt_01",
						"_score": 4.5,
						"_source": {
							"@timestamp": "2000-01-01T14:30:00Z",
							"event_id": "tok_evt_01",
							"logical_index_id": "tok_idx_01",
							"tenant_id": "tok_t01",
							"service": "tok_svc_01",
							"severity": "ERROR",
							"event_code": "EVT_X01",
							"message": "tok_msg_01",
							"payload": {"addr": "198.51.100.1"},
							"host": "h01.synth.invalid",
							"trace_id": "tok_tr_01"
						},
						"highlight": {
							"message": ["<em>tok_msg</em>_01"]
						},
						"sort": [946684800000, "tok_evt_01"]
					}
				]
			},
			"aggregations": {
				"service_facet": {
					"buckets": [{"key": "tok_svc_01", "doc_count": 1}]
				},
				"timeline": {
					"buckets": [{"key_as_string": "2000-01-01T14:00:00Z", "doc_count": 1}]
				}
			},
			"suggest": {
				"message_suggest": [
					{
						"text": "tok_m",
						"options": [
							{"text": "tok_msg", "score": 0.9, "collate_match": true},
							{"text": "tok_secret_drop_false", "score": 0.99, "collate_match": false},
							{"text": "tok_secret_drop_nil", "score": 0.99}
						]
					}
				]
			}
		}`

		var capturedDSL map[string]any
		var capturedPITStreams []string
		var hasSearchDeadline bool
		mockES := new(mockESClient{
			openPITFn: func(_ context.Context, index []string, _ time.Duration) (string, error) {
				capturedPITStreams = index
				return "tok_pit_01", nil
			},
			searchFn: func(ctx context.Context, body io.Reader, _ []string, _ time.Duration) (*esapi.Response, error) {
				_, hasSearchDeadline = ctx.Deadline()
				if err := jsonv2.UnmarshalRead(body, &capturedDSL); err != nil {
					t.Errorf("failed to decode ES request body: %v", err)
				}
				return new(esapi.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewReader([]byte(rawJSON))),
				}), nil
			},
		})

		svc := mustNewTestService(t, defaultSingleIndexResolver(), mockES, limits, secCfg)
		ctx := auth.ContextWithSubject(t.Context(), "tok_s01")

		req := new(SearchRequest{
			Query: "tok_m",
			Filters: SearchFilters{
				TimeRange: new(TimeRange{From: testRangeStart, To: testRangeEnd}),
			},
			Facets:      []string{esFieldService},
			Timeline:    new(TimelineSpec{Interval: string(domain.TimelineInterval1h)}),
			Highlight:   true,
			Suggestions: true,
			Pagination:  new(PageRequest{Size: 1}),
		})

		resp, err := svc.Search(ctx, req)
		if err != nil {
			t.Fatalf("unexpected search error: %v", err)
		}
		if !hasSearchDeadline {
			t.Error("expected Search context to carry QueryTimeout deadline")
		}
		if len(capturedPITStreams) != 1 || capturedPITStreams[0] != domain.EventIndexPrefix+"tok_idx_01" {
			t.Errorf("OpenPointInTime streams = %v, want [%s]", capturedPITStreams, domain.EventIndexPrefix+"tok_idx_01")
		}

		if pitBlock, ok := capturedDSL["pit"].(map[string]any); !ok || pitBlock["id"] != "tok_pit_01" || pitBlock["keep_alive"] != "2m" {
			t.Errorf("capturedDSL.pit = %v, want id=tok_pit_01 keep_alive=2m", capturedDSL["pit"])
		}
		if queryBlock, ok := capturedDSL["query"].(map[string]any); !ok {
			t.Fatalf("capturedDSL.query missing: %v", capturedDSL)
		} else if boolBlock, bOK := queryBlock["bool"].(map[string]any); !bOK || boolBlock["filter"] == nil {
			t.Fatalf("capturedDSL.query.bool.filter missing: %v", queryBlock)
		}

		if resp.ShardStatus == nil || resp.ShardStatus.Total != 3 || resp.ShardStatus.Failed != 1 || !resp.IsPartial {
			t.Errorf("unexpected shard status / partial flag: shard=%+v, isPartial=%v", resp.ShardStatus, resp.IsPartial)
		}
		if resp.Total.Value != 1 || len(resp.Hits) != 1 {
			t.Fatalf("expected 1 hit, got total=%d, hits=%d", resp.Total.Value, len(resp.Hits))
		}
		hit := resp.Hits[0]
		if hit.EventID != "tok_evt_01" || hit.Service != "tok_svc_01" || hit.Score != 4.5 {
			t.Errorf("unexpected hit content: %+v", hit)
		}
		if len(hit.Highlights[esFieldMessage]) == 0 {
			t.Errorf("expected highlights, got none")
		}
		if buckets := resp.Facets[esFieldService]; len(buckets) != 1 || buckets[0].Key != "tok_svc_01" {
			t.Errorf("facets = %v, want tok_svc_01", resp.Facets)
		}
		if len(resp.Timeline) != 1 || resp.Timeline[0].Count != 1 {
			t.Errorf("timeline = %v, want 1 bucket", resp.Timeline)
		}
		if len(resp.Suggestions) != 1 || resp.Suggestions[0].SuggestedTerm != "tok_msg" {
			t.Errorf("suggestions = %v, want only collate_match=true tok_msg", resp.Suggestions)
		}
		if resp.Pagination == nil || resp.Pagination.CursorToken == "" || !resp.Pagination.HasMore {
			t.Fatalf("expected non-empty cursor token and HasMore=true, got %+v", resp.Pagination)
		}
	})

	t.Run("non-paginated search targets narrowed stream without opening PIT", func(t *testing.T) {
		t.Parallel()
		var capturedSearchIndices []string
		mockES := new(mockESClient{
			searchFn: func(_ context.Context, _ io.Reader, index []string, _ time.Duration) (*esapi.Response, error) {
				capturedSearchIndices = index
				return new(esapi.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(strings.NewReader(`{"took":1,"hits":{"total":{"value":0,"relation":"eq"},"hits":[]}}`)),
				}), nil
			},
		})
		svc := mustNewTestService(t, defaultSingleIndexResolver(), mockES, limits, secCfg)
		ctx := auth.ContextWithSubject(t.Context(), "tok_s01")
		if _, err := svc.Search(ctx, new(SearchRequest{Query: "tok_q01"})); err != nil {
			t.Fatalf("Search failed: %v", err)
		}
		if mockES.openPITCalls.Load() != 0 {
			t.Errorf("expected 0 OpenPointInTime calls for non-paginated search, got %d", mockES.openPITCalls.Load())
		}
		if len(capturedSearchIndices) != 1 || capturedSearchIndices[0] != domain.EventIndexPrefix+"tok_idx_01" {
			t.Errorf("Search indices = %v, want [%s]", capturedSearchIndices, domain.EventIndexPrefix+"tok_idx_01")
		}
	})

	t.Run("paginated search closes PIT on error or when HasMore is false", func(t *testing.T) {
		t.Parallel()
		var closedOnErr string
		mockESErr := new(mockESClient{
			openPITFn: func(_ context.Context, _ []string, _ time.Duration) (string, error) {
				return "tok_pit_leak_check", nil
			},
			searchFn: func(_ context.Context, _ io.Reader, _ []string, _ time.Duration) (*esapi.Response, error) {
				return new(esapi.Response{
					StatusCode: http.StatusServiceUnavailable,
					Body:       io.NopCloser(strings.NewReader(`{"error":"node down"}`)),
				}), nil
			},
			closePITFn: func(ctx context.Context, pitID string) error {
				if ctx.Err() != nil {
					t.Errorf("cleanup context should not be canceled: %v", ctx.Err())
				}
				closedOnErr = pitID
				return nil
			},
		})
		svcErr := mustNewTestService(t, defaultSingleIndexResolver(), mockESErr, limits, secCfg)
		ctx := auth.ContextWithSubject(t.Context(), "tok_s01")
		_, err := svcErr.Search(ctx, new(SearchRequest{Pagination: new(PageRequest{Size: 10})}))
		if !errors.Is(err, domain.ErrStorageUnavailable) {
			t.Fatalf("expected ErrStorageUnavailable, got %v", err)
		}
		if closedOnErr != "tok_pit_leak_check" {
			t.Errorf("expected best-effort PIT close on error, got %q", closedOnErr)
		}

		var closedOnLastPage string
		mockESDone := new(mockESClient{
			openPITFn: func(_ context.Context, _ []string, _ time.Duration) (string, error) {
				return "tok_pit_single_page", nil
			},
			searchFn: func(_ context.Context, _ io.Reader, _ []string, _ time.Duration) (*esapi.Response, error) {
				return new(esapi.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(strings.NewReader(`{"took":1,"hits":{"total":{"value":0,"relation":"eq"},"hits":[]}}`)),
				}), nil
			},
			closePITFn: func(_ context.Context, pitID string) error {
				closedOnLastPage = pitID
				return nil
			},
		})
		svcDone := mustNewTestService(t, defaultSingleIndexResolver(), mockESDone, limits, secCfg)
		resp, err := svcDone.Search(ctx, new(SearchRequest{Pagination: new(PageRequest{Size: 10})}))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if closedOnLastPage != "tok_pit_single_page" {
			t.Errorf("expected PIT close when !HasMore, got %q", closedOnLastPage)
		}
		if resp.Pagination == nil || resp.Pagination.HasMore || resp.Pagination.PITID != "" {
			t.Errorf("expected HasMore=false and cleared PITID, got %+v", resp.Pagination)
		}
	})

	t.Run("follow-up search using valid cursor token", func(t *testing.T) {
		t.Parallel()
		scope := new(auth.Scope{
			SubjectID:       "tok_s01",
			LogicalIndexIDs: []string{"tok_idx_01"},
			TenantID:        "tok_t01",
			ScopeHash:       auth.ScopeHash([]string{"tok_idx_01"}),
		})
		mockResolver := new(mockAuthResolver{
			resolveFn: func(_ context.Context, _ string) (*auth.Scope, error) {
				return scope, nil
			},
		})

		mockES := new(mockESClient{
			searchFn: func(_ context.Context, _ io.Reader, _ []string, _ time.Duration) (*esapi.Response, error) {
				return new(esapi.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewReader([]byte(`{"took": 2, "hits": {"total": {"value": 0, "relation": "eq"}, "hits": []}}`))),
				}), nil
			},
		})

		svc := mustNewTestService(t, mockResolver, mockES, limits, secCfg)

		cursorToken, err := svc.cursorEngine.GenerateCursor(new(CursorPayload{
			PITID:       "tok_pit_02",
			SearchAfter: []any{testSortTSMillis, "tok_evt_01"},
			SubjectID:   "tok_s01",
			ScopeHash:   scope.ScopeHash,
			QueryHash:   Fingerprint(new(SearchRequest)),
		}))
		if err != nil {
			t.Fatalf("failed to generate cursor: %v", err)
		}

		ctx := auth.ContextWithSubject(t.Context(), "tok_s01")
		req := new(SearchRequest{
			Pagination: new(PageRequest{
				CursorToken: cursorToken,
			}),
		})

		resp, err := svc.Search(ctx, req)
		if err != nil {
			t.Fatalf("unexpected search error on cursor follow-up: %v", err)
		}
		if resp.Pagination == nil || resp.Pagination.PITID != "tok_pit_02" {
			t.Errorf("expected tok_pit_02, got %+v", resp.Pagination)
		}
	})

	t.Run("ES error codes map to canonical domain errors without leaking ES body", func(t *testing.T) {
		t.Parallel()
		ctx := auth.ContextWithSubject(t.Context(), "tok_s01")
		secretMarker := "secret_es_internal_lucene_exception"

		statusCases := [...]struct {
			wantErr           error
			name, body, pitID string
			statusCode        int
		}{
			{name: "429 backpressure", statusCode: http.StatusTooManyRequests, body: secretMarker, wantErr: domain.ErrESBackpressure},
			{name: "408 timeout", statusCode: http.StatusRequestTimeout, body: secretMarker, wantErr: domain.ErrQueryTimeout},
			{name: "504 timeout", statusCode: http.StatusGatewayTimeout, body: secretMarker, wantErr: domain.ErrQueryTimeout},
			{name: "400 invalid query", statusCode: http.StatusBadRequest, body: secretMarker, wantErr: domain.ErrInvalidQuery},
			{name: "503 unavailable", statusCode: http.StatusServiceUnavailable, body: secretMarker, wantErr: domain.ErrStorageUnavailable},
			{name: "502 unavailable", statusCode: http.StatusBadGateway, body: secretMarker, wantErr: domain.ErrStorageUnavailable},
			{name: "404 search_context_missing_exception", statusCode: http.StatusNotFound, body: `{"error":{"type":"search_context_missing_exception"}}`, wantErr: domain.ErrCursorExpired},
			{name: "404 without pit context maps to unavailable", statusCode: http.StatusNotFound, body: secretMarker, wantErr: domain.ErrStorageUnavailable},
		}

		for _, tc := range statusCases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				core, observed := observer.New(zapcore.WarnLevel)
				mockES := new(mockESClient{
					searchFn: func(_ context.Context, _ io.Reader, _ []string, _ time.Duration) (*esapi.Response, error) {
						return new(esapi.Response{
							StatusCode: tc.statusCode,
							Body:       io.NopCloser(strings.NewReader(tc.body)),
						}), nil
					},
				})
				svc := mustNewTestService(t, defaultSingleIndexResolver(), mockES, limits, secCfg, zap.New(core))
				_, err := svc.Search(ctx, new(SearchRequest))
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("got %v, want %v", err, tc.wantErr)
				}
				if strings.Contains(err.Error(), secretMarker) {
					t.Fatalf("SECURITY VIOLATION: raw ES error body leaked into returned error: %v", err)
				}
				if observed.FilterLevelExact(zapcore.WarnLevel).Len() == 0 {
					t.Errorf("expected internal warn log for ES status %d", tc.statusCode)
				}
			})
		}

		mockESNet := new(mockESClient{
			searchFn: func(_ context.Context, _ io.Reader, _ []string, _ time.Duration) (*esapi.Response, error) {
				return nil, errors.New("connection refused")
			},
		})
		svcNet := mustNewTestService(t, defaultSingleIndexResolver(), mockESNet, limits, secCfg)
		if _, err := svcNet.Search(ctx, new(SearchRequest)); !errors.Is(err, domain.ErrStorageUnavailable) {
			t.Errorf("expected ErrStorageUnavailable, got %v", err)
		}

		mockESNil := new(mockESClient{
			searchFn: func(_ context.Context, _ io.Reader, _ []string, _ time.Duration) (*esapi.Response, error) {
				return nil, nil
			},
		})
		svcNil := mustNewTestService(t, defaultSingleIndexResolver(), mockESNil, limits, secCfg)
		if _, err := svcNil.Search(ctx, new(SearchRequest)); !errors.Is(err, domain.ErrStorageUnavailable) {
			t.Errorf("expected ErrStorageUnavailable on nil ES response, got %v", err)
		}
	})

	t.Run("ClosePIT enforces PG ACL, ownership, scope hash, and error mapping", func(t *testing.T) {
		t.Parallel()
		closedID := ""
		mockES := new(mockESClient{
			closePITFn: func(_ context.Context, pitID string) error {
				closedID = pitID
				return nil
			},
		})

		svc := mustNewTestService(t, defaultSingleIndexResolver(), mockES, limits, secCfg)
		ctx := auth.ContextWithSubject(t.Context(), "tok_s01")
		validToken, err := svc.cursorEngine.GenerateCursor(new(CursorPayload{
			PITID:     "tok_pit_01",
			SubjectID: "tok_s01",
			ScopeHash: auth.ScopeHash([]string{"tok_idx_01"}),
			QueryHash: Fingerprint(new(SearchRequest)),
		}))
		if err != nil {
			t.Fatalf("GenerateCursor failed: %v", err)
		}

		resp, err := svc.ClosePIT(ctx, new(ClosePITRequest{CursorToken: validToken}))
		if err != nil || !resp.Closed || closedID != "tok_pit_01" {
			t.Errorf("ClosePIT failed: resp=%+v, closedID=%q, err=%v", resp, closedID, err)
		}

		if _, err = svc.ClosePIT(t.Context(), new(ClosePITRequest{CursorToken: validToken})); !errors.Is(err, domain.ErrMissingSubject) {
			t.Errorf("expected ErrMissingSubject, got %v", err)
		}
		if _, err = svc.ClosePIT(ctx, nil); !errors.Is(err, domain.ErrInvalidQuery) {
			t.Errorf("expected ErrInvalidQuery for nil request, got %v", err)
		}
		if _, err = svc.ClosePIT(ctx, new(ClosePITRequest{PITID: "tok_raw_pit"})); !errors.Is(err, domain.ErrCursorInvalid) {
			t.Errorf("expected ErrCursorInvalid for raw pit_id, got %v", err)
		}

		otherCtx := auth.ContextWithSubject(t.Context(), "tok_s02")
		if _, err = svc.ClosePIT(otherCtx, new(ClosePITRequest{CursorToken: validToken})); !errors.Is(err, domain.ErrCrossUserCursorReplay) {
			t.Errorf("expected ErrCrossUserCursorReplay for cross-subject close, got %v", err)
		}

		pgFailResolver := new(mockAuthResolver{
			resolveFn: func(_ context.Context, _ string) (*auth.Scope, error) {
				return nil, errors.New("pg down")
			},
		})
		esBefore := new(mockESClient)
		svcPGFail := mustNewTestService(t, pgFailResolver, esBefore, limits, secCfg)
		if _, err = svcPGFail.ClosePIT(ctx, new(ClosePITRequest{CursorToken: validToken})); !errors.Is(err, domain.ErrAuthLookupFailed) {
			t.Errorf("expected ErrAuthLookupFailed, got %v", err)
		}
		if esBefore.closePITCall.Load() != 0 {
			t.Fatalf("SECURITY VIOLATION: ClosePointInTime called despite PG failure")
		}

		revokedResolver := new(mockAuthResolver{
			resolveFn: func(_ context.Context, subjectID string) (*auth.Scope, error) {
				return new(auth.Scope{
					SubjectID:       subjectID,
					LogicalIndexIDs: []string{},
					ScopeHash:       auth.ScopeHash(nil),
				}), nil
			},
		})
		esRevoked := new(mockESClient)
		svcRevoked := mustNewTestService(t, revokedResolver, esRevoked, limits, secCfg)
		if _, err = svcRevoked.ClosePIT(ctx, new(ClosePITRequest{CursorToken: validToken})); !errors.Is(err, domain.ErrAuthRevokedMidSession) {
			t.Errorf("expected ErrAuthRevokedMidSession, got %v", err)
		}
		if esRevoked.closePITCall.Load() != 0 {
			t.Fatalf("SECURITY VIOLATION: ClosePointInTime called after grant revocation")
		}

		mockESFail := new(mockESClient{
			closePITFn: func(_ context.Context, _ string) error {
				return errors.New("elastic 503 down")
			},
		})
		svcFail := mustNewTestService(t, defaultSingleIndexResolver(), mockESFail, limits, secCfg)
		if _, err = svcFail.ClosePIT(ctx, new(ClosePITRequest{CursorToken: validToken})); !errors.Is(err, domain.ErrStorageUnavailable) {
			t.Errorf("expected ErrStorageUnavailable on 5xx, got %v", err)
		}

		mockES404 := new(mockESClient{
			closePITFn: func(_ context.Context, _ string) error {
				return errors.New("failed to close PIT (404): search_context_missing_exception")
			},
		})
		svc404 := mustNewTestService(t, defaultSingleIndexResolver(), mockES404, limits, secCfg)
		if _, err = svc404.ClosePIT(ctx, new(ClosePITRequest{CursorToken: validToken})); !errors.Is(err, domain.ErrCursorExpired) {
			t.Errorf("expected ErrCursorExpired for 404/search_context_missing_exception, got %v", err)
		}
	})

	t.Run("mid-session total grant revocation with cursor returns ErrAuthRevokedMidSession", func(t *testing.T) {
		t.Parallel()
		initialScope := new(auth.Scope{
			SubjectID:       "tok_s01",
			LogicalIndexIDs: []string{"tok_idx_01"},
			TenantID:        "tok_t01",
			ScopeHash:       auth.ScopeHash([]string{"tok_idx_01"}),
		})

		mockES := new(mockESClient)
		svc := mustNewTestService(t, new(mockAuthResolver), mockES, limits, secCfg)

		cursorToken, err := svc.cursorEngine.GenerateCursor(new(CursorPayload{
			PITID:       "tok_pit_01",
			SearchAfter: []any{testSortTSMillis, "tok_evt_01"},
			SubjectID:   "tok_s01",
			ScopeHash:   initialScope.ScopeHash,
			QueryHash:   Fingerprint(new(SearchRequest)),
		}))
		if err != nil {
			t.Fatalf("failed to generate cursor: %v", err)
		}

		revokedResolver := new(mockAuthResolver{
			resolveFn: func(_ context.Context, subjectID string) (*auth.Scope, error) {
				return new(auth.Scope{
					SubjectID:       subjectID,
					LogicalIndexIDs: []string{},
					TenantID:        "",
					ScopeHash:       auth.ScopeHash(nil),
				}), nil
			},
		})
		svcRevoked := mustNewTestService(t, revokedResolver, mockES, limits, secCfg)

		ctx := auth.ContextWithSubject(t.Context(), "tok_s01")
		req := new(SearchRequest{
			Pagination: new(PageRequest{
				CursorToken: cursorToken,
			}),
		})

		_, err = svcRevoked.Search(ctx, req)
		if !errors.Is(err, domain.ErrAuthRevokedMidSession) {
			t.Errorf("expected ErrAuthRevokedMidSession on mid-session revocation, got %v", err)
		}
		if mockES.searchCalls.Load() > 0 {
			t.Fatalf("CRITICAL SECURITY VIOLATION: ES query was dispatched after grant revocation (%d calls)", mockES.searchCalls.Load())
		}
	})
}

func TestESClient_NilClientErrors(t *testing.T) {
	t.Parallel()
	adapter := NewESClient(nil)
	ctx := t.Context()

	tests := [...]struct {
		call func() error
		name string
	}{
		{
			name: "Search nil client returns errNilESClient",
			call: func() error {
				_, err := adapter.Search(ctx, nil, nil, 0)
				return err
			},
		},
		{
			name: "OpenPointInTime nil client returns errNilESClient",
			call: func() error {
				_, err := adapter.OpenPointInTime(ctx, nil, 0)
				return err
			},
		},
		{
			name: "ClosePointInTime nil client returns errNilESClient",
			call: func() error {
				return adapter.ClosePointInTime(ctx, "tok_pit_01")
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if err := tc.call(); !errors.Is(err, errNilESClient) {
				t.Errorf("%s: got %v, want %v", tc.name, err, errNilESClient)
			}
		})
	}
}

func TestService_PITKeepAliveDurationAndErrors(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name                      string
		configured, wantKeepAlive time.Duration
	}{
		{
			name:          "30s duration passed directly",
			configured:    30 * time.Second,
			wantKeepAlive: 30 * time.Second,
		},
		{
			name:          "45s duration passed directly",
			configured:    45 * time.Second,
			wantKeepAlive: 45 * time.Second,
		},
		{
			name:          "2m duration passed directly",
			configured:    config.DefaultPITKeepAlive,
			wantKeepAlive: config.DefaultPITKeepAlive,
		},
		{
			name:          "zero duration defaults to DefaultPITKeepAlive",
			configured:    0,
			wantKeepAlive: config.DefaultPITKeepAlive,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var capturedKeepAlive time.Duration
			mockES := new(mockESClient{
				openPITFn: func(_ context.Context, _ []string, keepAlive time.Duration) (string, error) {
					capturedKeepAlive = keepAlive
					return "tok_pit_opened", nil
				},
			})

			svc := new(Service{
				esClient: mockES,
				secConfig: config.Security{
					PITKeepAlive: tc.configured,
				},
			})

			pit, err := svc.initFirstPagePIT(t.Context(), []string{"findline-events-tok_idx_01"})
			if err != nil {
				t.Fatalf("initFirstPagePIT returned unexpected error: %v", err)
			}
			if pit != "tok_pit_opened" {
				t.Errorf("initFirstPagePIT returned %q, want tok_pit_opened", pit)
			}
			if capturedKeepAlive != tc.wantKeepAlive {
				t.Errorf("capturedKeepAlive = %v, want %v", capturedKeepAlive, tc.wantKeepAlive)
			}
		})
	}

	t.Run("logs warn and propagates ErrStorageUnavailable or ErrQueryTimeout when OpenPointInTime fails", func(t *testing.T) {
		t.Parallel()
		core, observed := observer.New(zapcore.WarnLevel)
		mockES := new(mockESClient{
			openPITFn: func(_ context.Context, _ []string, _ time.Duration) (string, error) {
				return "", errors.New("pit_err")
			},
		})
		svc := new(Service{
			esClient: mockES,
			logger:   zap.New(core),
		})
		if _, err := svc.initFirstPagePIT(t.Context(), []string{"findline-events-tok_idx_01"}); !errors.Is(err, domain.ErrStorageUnavailable) {
			t.Errorf("expected ErrStorageUnavailable on failure, got %v", err)
		}
		if observed.FilterLevelExact(zapcore.WarnLevel).Len() != 1 {
			t.Errorf("expected 1 warn log on OpenPointInTime error, got %d", observed.FilterLevelExact(zapcore.WarnLevel).Len())
		}

		mockESTimeout := new(mockESClient{
			openPITFn: func(_ context.Context, _ []string, _ time.Duration) (string, error) {
				return "", context.DeadlineExceeded
			},
		})
		svcTO := new(Service{esClient: mockESTimeout, logger: zap.New(core)})
		if _, err := svcTO.initFirstPagePIT(t.Context(), []string{"findline-events-tok_idx_01"}); !errors.Is(err, domain.ErrQueryTimeout) {
			t.Errorf("expected ErrQueryTimeout on timeout, got %v", err)
		}
	})
}

func TestResolveCursor_FingerprintIntegrity(t *testing.T) {
	t.Parallel()

	engine, err := NewCursorCodec(newEphemeralTestKey(t), config.DefaultCursorLifetime)
	if err != nil {
		t.Fatalf("NewCursorCodec failed: %v", err)
	}
	svc := new(Service{
		cursorEngine: engine,
	})

	origReq := new(SearchRequest{
		Query:     "tok_q01",
		QueryMode: queryModeFuzzy,
		Filters:   SearchFilters{Severity: []string{"ERROR"}},
	})
	qHashOriginal := Fingerprint(origReq)
	now := time.Now()
	cursorWithQuery, err := engine.GenerateCursor(new(CursorPayload{
		PITID:       "tok_pit_01",
		SearchAfter: []any{"tok_sort_01"},
		SubjectID:   "tok_s01",
		ScopeHash:   "tok_hash_01",
		QueryHash:   qHashOriginal,
		Query:       origReq.Query,
		QueryMode:   origReq.QueryMode,
		Filters:     &origReq.Filters,
		CreatedAt:   now.Unix(),
		ExpiresAt:   now.Add(config.DefaultCursorLifetime).Unix(),
	}))
	if err != nil {
		t.Fatalf("GenerateCursor failed: %v", err)
	}

	cursorWithoutQuery, err := engine.GenerateCursor(new(CursorPayload{
		PITID:       "tok_pit_01",
		SearchAfter: []any{"tok_sort_01"},
		SubjectID:   "tok_s01",
		ScopeHash:   "tok_hash_01",
		QueryHash:   qHashOriginal,
		CreatedAt:   now.Unix(),
		ExpiresAt:   now.Add(config.DefaultCursorLifetime).Unix(),
	}))
	if err != nil {
		t.Fatalf("GenerateCursor failed: %v", err)
	}

	cursorEmptyHash, err := engine.GenerateCursor(new(CursorPayload{
		PITID:       "tok_pit_01",
		SearchAfter: []any{"tok_sort_01"},
		SubjectID:   "tok_s01",
		ScopeHash:   "tok_hash_01",
		QueryHash:   "",
		CreatedAt:   now.Unix(),
		ExpiresAt:   now.Add(config.DefaultCursorLifetime).Unix(),
	}))
	if err != nil {
		t.Fatalf("GenerateCursor failed: %v", err)
	}

	tests := [...]struct {
		reqFilters     SearchFilters
		wantErr        error
		name           string
		token          string
		reqQuery       string
		wantQuery      string
		reqMode        string
		reqPITID       string
		reqSearchAfter []any
	}{
		{
			name:      "continuation with empty fields restores cursor query, mode, and filters",
			token:     cursorWithQuery,
			reqQuery:  "",
			wantQuery: "tok_q01",
			wantErr:   nil,
		},
		{
			name:       "continuation with matching query, mode, and filters succeeds",
			token:      cursorWithQuery,
			reqQuery:   "tok_q01",
			reqMode:    queryModeFuzzy,
			reqFilters: SearchFilters{Severity: []string{"ERROR"}},
			wantQuery:  "tok_q01",
			wantErr:    nil,
		},
		{
			name:       "continuation with altered query is rejected",
			token:      cursorWithQuery,
			reqQuery:   "tok_q02",
			reqMode:    queryModeFuzzy,
			reqFilters: SearchFilters{Severity: []string{"ERROR"}},
			wantErr:    domain.ErrCursorInvalid,
		},
		{
			name:       "continuation with altered query_mode is rejected",
			token:      cursorWithQuery,
			reqQuery:   "tok_q01",
			reqMode:    queryModePrefix,
			reqFilters: SearchFilters{Severity: []string{"ERROR"}},
			wantErr:    domain.ErrCursorInvalid,
		},
		{
			name:       "continuation with altered severity filter is rejected",
			token:      cursorWithQuery,
			reqQuery:   "tok_q01",
			reqMode:    queryModeFuzzy,
			reqFilters: SearchFilters{Severity: []string{"INFO"}},
			wantErr:    domain.ErrCursorInvalid,
		},
		{
			name:     "cursor without query payload replayed with empty query is rejected",
			token:    cursorWithoutQuery,
			reqQuery: "",
			wantErr:  domain.ErrCursorInvalid,
		},
		{
			name:     "cursor with empty QueryHash is rejected",
			token:    cursorEmptyHash,
			reqQuery: "",
			wantErr:  domain.ErrCursorInvalid,
		},
		{
			name:     "raw pit_id without cursor_token returns ErrInvalidQuery",
			reqPITID: "tok_raw_pit",
			wantErr:  domain.ErrInvalidQuery,
		},
		{
			name:           "raw search_after without cursor_token returns ErrInvalidQuery",
			reqSearchAfter: []any{testSortTSMillis, "tok_evt_01"},
			wantErr:        domain.ErrInvalidQuery,
		},
		{
			name:     "cursor_token combined with pit_id returns ErrInvalidQuery",
			token:    cursorWithQuery,
			reqPITID: "tok_raw_pit",
			wantErr:  domain.ErrInvalidQuery,
		},
		{
			name:           "cursor_token combined with search_after returns ErrInvalidQuery",
			token:          cursorWithQuery,
			reqSearchAfter: []any{testSortTSMillis, "tok_evt_01"},
			wantErr:        domain.ErrInvalidQuery,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := new(SearchRequest{
				Query:     tc.reqQuery,
				QueryMode: tc.reqMode,
				Filters:   tc.reqFilters,
				Pagination: new(PageRequest{
					CursorToken: tc.token,
					PITID:       tc.reqPITID,
					SearchAfter: tc.reqSearchAfter,
				}),
			})
			pit, _, resolveErr := svc.resolveCursor(req, "tok_s01", "tok_hash_01")
			if tc.wantErr != nil {
				if !errors.Is(resolveErr, tc.wantErr) {
					t.Fatalf("resolveCursor() error = %v, wantErr = %v", resolveErr, tc.wantErr)
				}
			} else {
				if resolveErr != nil {
					t.Fatalf("resolveCursor() unexpected error = %v", resolveErr)
				}
				if pit != "tok_pit_01" {
					t.Errorf("resolveCursor() pit = %q, want tok_pit_01", pit)
				}
				if req.Query != tc.wantQuery {
					t.Errorf("req.Query = %q, want %q", req.Query, tc.wantQuery)
				}
			}
		})
	}
}
