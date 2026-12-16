package features_test

import (
	"net/http"
	"testing"
	"uuid"

	"github.com/flexer2006/findline-core/internal/auth"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/query"
	"github.com/flexer2006/findline-core/tests/e2e/harness"
)

func TestAuth_MissingSubjectHeader(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		headers    map[string]string
		name       string
		wantStatus int
	}{
		{
			name:       "missing subject header returns 401",
			headers:    nil,
			wantStatus: http.StatusUnauthorized,
		},
		{
			name:       "empty subject header returns 401",
			headers:    map[string]string{auth.DefaultSubjectHeader: ""},
			wantStatus: http.StatusUnauthorized,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := harness.NewServer(t)

			resp, err := server.Client().Post(
				t.Context(),
				harness.RouteSearchAPIV1,
				query.SearchRequest{Query: harness.QueryWildcard},
				tc.headers,
			)
			harness.MustStatus(t, resp, err, tc.wantStatus)
		})
	}
}

func TestAuth_UnknownSubjectZeroAccess(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)

	esCallsBefore := server.ES().SearchCalls()

	resp, err := server.Client().PostSearch(t.Context(), harness.SubTok99, query.SearchRequest{Query: harness.QueryWildcard})
	searchResp := harness.MustDecode[query.SearchResponse](t, resp, err, http.StatusOK)

	if searchResp.Total.Value != 0 || len(searchResp.Hits) != 0 {
		t.Errorf("expected 0 hits for unknown subject, got total=%d hits=%d", searchResp.Total.Value, len(searchResp.Hits))
	}

	if diff := server.ES().SearchCalls() - esCallsBefore; diff != 0 {
		t.Errorf("INV-AUTH-002 violation: ES calls increased by %d, want 0", diff)
	}
}

func newSeededTwoIndexServer(t *testing.T) *harness.Server {
	t.Helper()
	server := harness.NewServer(t)
	harness.MustSeedBatch(t, server,
		harness.MakeEventJSON(uuid.New().String(), harness.IdxTok01, harness.TenantTok01, harness.SvcTok01, string(domain.SeverityInfo), harness.EvtCodeX01, "synth_msg_01"),
		harness.MakeEventJSON(uuid.New().String(), harness.IdxTok02, harness.TenantTok01, harness.SvcTok02, string(domain.SeverityInfo), harness.EvtCodeX02, "synth_msg_02"),
	)
	return server
}

func TestAuth_SingleGrantIsolation(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name, subjectID, wantIndex string
		wantHits                   int64
	}{
		{
			name:      "tok_s01 sees only tok_idx_01",
			subjectID: harness.SubTok01,
			wantIndex: harness.IdxTok01,
			wantHits:  1,
		},
		{
			name:      "tok_s02 sees only tok_idx_02",
			subjectID: harness.SubTok02,
			wantIndex: harness.IdxTok02,
			wantHits:  1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := newSeededTwoIndexServer(t)

			resp, err := server.Client().PostSearch(t.Context(), tc.subjectID, query.SearchRequest{Query: harness.QueryWildcard})
			result := harness.MustDecode[query.SearchResponse](t, resp, err, http.StatusOK)

			if result.Total.Value != tc.wantHits || int64(len(result.Hits)) != tc.wantHits {
				t.Fatalf("expected %s to see %d hit, got total=%d hits=%d", tc.subjectID, tc.wantHits, result.Total.Value, len(result.Hits))
			}
			if result.Hits[0].LogicalIndexID != tc.wantIndex {
				t.Errorf("INV-AUTH-003 violation: %s saw index %s, want %s", tc.subjectID, result.Hits[0].LogicalIndexID, tc.wantIndex)
			}
		})
	}
}

func TestAuth_CrossTenantIsolation(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name, subjectID, disallowedTenant, wantIndex string
	}{
		{
			name:             "tok_t01 subject cannot see tok_t02 data",
			subjectID:        harness.SubTok01,
			disallowedTenant: harness.TenantTok02,
			wantIndex:        harness.IdxTok01,
		},
		{
			name:             "tok_t02 subject cannot see tok_t01 data",
			subjectID:        harness.SubTok03,
			disallowedTenant: harness.TenantTok01,
			wantIndex:        harness.IdxTok04,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := harness.NewServer(t)

			harness.MustSeedBatch(t, server,
				harness.MakeEventJSON(uuid.New().String(), harness.IdxTok01, harness.TenantTok01, harness.SvcTok01, string(domain.SeverityInfo), harness.EvtCodeX01, "synth_msg_t01"),
				harness.MakeEventJSON(uuid.New().String(), harness.IdxTok04, harness.TenantTok02, harness.SvcTok03, string(domain.SeverityInfo), harness.EvtCodeX02, "synth_msg_t02"),
			)

			resp, err := server.Client().PostSearch(t.Context(), tc.subjectID, query.SearchRequest{Query: harness.QueryWildcard})
			res := harness.MustDecode[query.SearchResponse](t, resp, err, http.StatusOK)

			if len(res.Hits) != 1 {
				t.Fatalf("expected 1 authorized hit for %s, got %d", tc.subjectID, len(res.Hits))
			}
			for _, hit := range res.Hits {
				if hit.TenantID == tc.disallowedTenant || hit.LogicalIndexID != tc.wantIndex {
					t.Fatalf("INV-AUTH-003 violation: %s saw disallowed tenant %s or index %s",
						tc.subjectID, hit.TenantID, hit.LogicalIndexID)
				}
			}
		})
	}
}

func TestAuth_ResponseSurfaceIsolation_FacetsAndTimeline(t *testing.T) {
	t.Parallel()
	server := newSeededTwoIndexServer(t)

	req := query.SearchRequest{
		Query: harness.QueryWildcard,
		Filters: query.SearchFilters{
			TimeRange: new(query.TimeRange{
				From: "2000-01-01T00:00:00Z",
				To:   "2000-01-01T01:00:00Z",
			}),
		},
		Facets: []string{"service", "event_code"},
		Timeline: new(query.TimelineSpec{
			Interval: string(domain.TimelineInterval1h),
		}),
	}
	resp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, req)
	res := harness.MustDecode[query.SearchResponse](t, resp, err, http.StatusOK)

	for _, b := range res.Facets["service"] {
		if b.Key == harness.SvcTok02 {
			t.Errorf("INV-AUTH-005 violation: unauthorized facet %s leaked to %s", b.Key, harness.SubTok01)
		}
	}

	var timelineSum int64
	for _, tb := range res.Timeline {
		timelineSum += tb.Count
	}
	if timelineSum != 1 {
		t.Errorf("INV-AUTH-005 violation: timeline sum = %d, want 1", timelineSum)
	}
}
