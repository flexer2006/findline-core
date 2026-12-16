package features_test

import (
	"net/http"
	"testing"
	"uuid"

	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/query"
	"github.com/flexer2006/findline-core/tests/e2e/harness"
)

func TestSearch_IngestRefreshQueryRoundtrip(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)

	eventID := uuid.New().String()
	const needle = "synth_term_rt01"
	eventJSON := harness.MakeEventAtJSON(
		eventID, harness.SynthEpochTS, harness.IdxTok01, harness.TenantTok01,
		harness.SvcTok01, string(domain.SeverityInfo), harness.EvtCodeX01, needle,
	)

	resp, err := server.Client().PostEvent(t.Context(), harness.SubPipeline, eventJSON)
	harness.MustStatus(t, resp, err, http.StatusCreated)
	server.Refresh()

	searchResp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, query.SearchRequest{Query: needle})
	res := harness.MustDecode[query.SearchResponse](t, searchResp, err, http.StatusOK)

	if res.Total.Value != 1 || len(res.Hits) != 1 {
		t.Fatalf("expected 1 match, got total=%d hits=%d", res.Total.Value, len(res.Hits))
	}
	if res.Hits[0].EventID != eventID {
		t.Errorf("hit event_id = %q, want %q", res.Hits[0].EventID, eventID)
	}
}

func TestSearch_DefaultQuery(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)

	const totalSeeded = config.DefaultSearchPageSize + 5
	harness.MustSeedSequencedEvents(t, server, totalSeeded, harness.EvtCodeX01, "synth_search")

	resp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, query.SearchRequest{Query: harness.QueryWildcard})
	searchResp := harness.MustDecode[query.SearchResponse](t, resp, err, http.StatusOK)

	if searchResp.Total.Value != totalSeeded {
		t.Errorf("total = %d, want %d", searchResp.Total.Value, totalSeeded)
	}
	if len(searchResp.Hits) != config.DefaultSearchPageSize {
		t.Errorf("default page hits = %d, want %d", len(searchResp.Hits), config.DefaultSearchPageSize)
	}
}

func TestSearch_PageSizeLimit(t *testing.T) {
	t.Parallel()

	const seededCount = 10
	tests := [...]struct {
		name                           string
		pageSize, wantHits, wantStatus int
	}{
		{
			name:       "page size 5 returns 5 hits",
			pageSize:   5,
			wantHits:   5,
			wantStatus: http.StatusOK,
		},
		{
			name:       "max page size bound accepted",
			pageSize:   config.DefaultSearchMaxPageSize,
			wantHits:   seededCount,
			wantStatus: http.StatusOK,
		},
		{
			name:       "page size exceeding max bound rejected with 400",
			pageSize:   config.DefaultSearchMaxPageSize + 1,
			wantHits:   0,
			wantStatus: http.StatusBadRequest,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := harness.NewServer(t)
			harness.MustSeedSequencedEvents(t, server, seededCount, harness.EvtCodeX01, "synth_search")

			req := query.SearchRequest{
				Query:      harness.QueryWildcard,
				Pagination: new(query.PageRequest{Size: tc.pageSize}),
			}
			resp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, req)

			if tc.wantStatus != http.StatusOK {
				harness.MustStatus(t, resp, err, tc.wantStatus)
				return
			}

			searchResp := harness.MustDecode[query.SearchResponse](t, resp, err, http.StatusOK)
			if len(searchResp.Hits) != tc.wantHits {
				t.Errorf("hits = %d, want %d", len(searchResp.Hits), tc.wantHits)
			}
		})
	}
}
