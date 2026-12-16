package features_test

import (
	"fmt"
	"maps"
	"net/http"
	"testing"
	"uuid"

	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/query"
	"github.com/flexer2006/findline-core/tests/e2e/harness"
)

func seedAggregationsEvents(t *testing.T, server *harness.Server) {
	t.Helper()

	type spec struct {
		svc, code, ts string
		sev           domain.Severity
	}

	specs := [...]spec{
		{harness.SvcTok01, harness.EvtCodeX01, "2000-01-01T00:05:00Z", domain.SeverityInfo},
		{harness.SvcTok01, harness.EvtCodeX01, "2000-01-01T00:15:00Z", domain.SeverityInfo},
		{harness.SvcTok01, harness.EvtCodeX02, "2000-01-01T00:25:00Z", domain.SeverityInfo},
		{harness.SvcTok01, harness.EvtCodeX03, "2000-01-01T01:05:00Z", domain.SeverityWarn},
		{harness.SvcTok01, harness.EvtCodeX03, "2000-01-01T01:15:00Z", domain.SeverityWarn},
		{harness.SvcTok02, harness.EvtCodeX04, "2000-01-01T01:25:00Z", domain.SeverityInfo},
		{harness.SvcTok02, harness.EvtCodeX04, "2000-01-01T02:05:00Z", domain.SeverityInfo},
		{harness.SvcTok02, harness.EvtCodeX05, "2000-01-01T02:15:00Z", domain.SeverityError},
		{harness.SvcTok03, harness.EvtCodeX06, "2000-01-01T02:25:00Z", domain.SeverityInfo},
		{harness.SvcTok03, harness.EvtCodeX07, "2000-01-01T02:35:00Z", domain.SeverityCritical},
	}

	lines := make([]string, 0, len(specs))
	for i, sp := range &specs {
		lines = append(lines, harness.MakeEventAtJSON(
			uuid.New().String(), sp.ts, harness.IdxTok01, harness.TenantTok01,
			sp.svc, string(sp.sev), sp.code, fmt.Sprintf("synth_agg_%02d", i),
		))
	}

	harness.MustSeedBatch(t, server, lines...)
}

func assertFacetCounts(t *testing.T, buckets []query.FacetBucket, want map[string]int64, facetName string) {
	t.Helper()
	actual := make(map[string]int64, len(buckets))
	for _, b := range buckets {
		actual[b.Key] = b.Count
	}
	if !maps.Equal(actual, want) {
		t.Errorf("facet %q counts = %v, want %v", facetName, actual, want)
	}
}

func TestAggregations_FacetsAndTimeline(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)
	seedAggregationsEvents(t, server)

	timeRange := new(query.TimeRange{
		From: "2000-01-01T00:00:00Z",
		To:   "2000-01-01T03:00:00Z",
	})
	req := query.SearchRequest{
		Query:   harness.QueryWildcard,
		Filters: query.SearchFilters{TimeRange: timeRange},
		Facets:  []string{"service", "severity", "event_code"},
		Timeline: new(query.TimelineSpec{
			Interval: string(domain.TimelineInterval1h),
		}),
		Pagination: new(query.PageRequest{Size: 4}),
	}

	resp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, req)
	page1 := harness.MustDecode[query.SearchResponse](t, resp, err, http.StatusOK)

	wantServices := map[string]int64{
		harness.SvcTok01: 5,
		harness.SvcTok02: 3,
		harness.SvcTok03: 2,
	}
	wantSeverities := map[string]int64{
		string(domain.SeverityInfo):     6,
		string(domain.SeverityWarn):     2,
		string(domain.SeverityError):    1,
		string(domain.SeverityCritical): 1,
	}
	wantEventCodes := map[string]int64{
		harness.EvtCodeX01: 2,
		harness.EvtCodeX02: 1,
		harness.EvtCodeX03: 2,
		harness.EvtCodeX04: 2,
		harness.EvtCodeX05: 1,
		harness.EvtCodeX06: 1,
		harness.EvtCodeX07: 1,
	}

	assertFacetCounts(t, page1.Facets["service"], wantServices, "service")
	assertFacetCounts(t, page1.Facets["severity"], wantSeverities, "severity")
	assertFacetCounts(t, page1.Facets["event_code"], wantEventCodes, "event_code")

	if len(page1.Timeline) != 3 {
		t.Fatalf("timeline bucket count = %d, want 3", len(page1.Timeline))
	}
	var totalSum int64
	for _, b := range page1.Timeline {
		if b.Count <= 0 {
			t.Errorf("bucket %s count = %d, want > 0", b.Timestamp, b.Count)
		}
		totalSum += b.Count
	}
	if totalSum != 10 {
		t.Errorf("timeline count sum = %d, want 10", totalSum)
	}

	if page1.Pagination == nil || page1.Pagination.CursorToken == "" {
		t.Fatal("expected non-empty pagination cursor on page 1")
	}

	reqPage2 := query.SearchRequest{
		Filters: query.SearchFilters{TimeRange: timeRange},
		Facets:  []string{"service", "severity", "event_code"},
		Timeline: new(query.TimelineSpec{
			Interval: string(domain.TimelineInterval1h),
		}),
		Pagination: new(query.PageRequest{
			Size:        4,
			CursorToken: page1.Pagination.CursorToken,
		}),
	}
	resp2, err := server.Client().PostSearch(t.Context(), harness.SubTok01, reqPage2)
	page2 := harness.MustDecode[query.SearchResponse](t, resp2, err, http.StatusOK)
	assertFacetCounts(t, page2.Facets["service"], wantServices, "service_page2")
}

func TestAggregations_EmptyFilterYieldsEmptyBuckets(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)
	seedAggregationsEvents(t, server)

	facets := [...]string{"service", "severity"}
	req := query.SearchRequest{
		Query: "tok_nomatch_zz99",
		Filters: query.SearchFilters{
			TimeRange: new(query.TimeRange{
				From: "2000-01-01T00:00:00Z",
				To:   "2000-01-01T03:00:00Z",
			}),
		},
		Facets: facets[:],
		Timeline: new(query.TimelineSpec{
			Interval: string(domain.TimelineInterval1h),
		}),
	}
	resp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, req)
	searchResp := harness.MustDecode[query.SearchResponse](t, resp, err, http.StatusOK)

	if searchResp.Total.Value != 0 {
		t.Errorf("total hits = %d, want 0", searchResp.Total.Value)
	}
	if len(searchResp.Hits) != 0 {
		t.Errorf("hits = %d, want 0", len(searchResp.Hits))
	}
	for _, facetName := range facets {
		if buckets := searchResp.Facets[facetName]; len(buckets) != 0 {
			t.Errorf("facet %q buckets = %d, want 0", facetName, len(buckets))
		}
	}
	if len(searchResp.Timeline) != 0 {
		t.Errorf("timeline buckets = %d, want 0", len(searchResp.Timeline))
	}
}
