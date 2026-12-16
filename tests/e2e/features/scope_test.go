package features_test

import (
	"net/http"
	"testing"
	"uuid"

	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/query"
	"github.com/flexer2006/findline-core/tests/e2e/harness"
)

func seedEventsForScope(t *testing.T, server *harness.Server) {
	t.Helper()
	harness.MustSeedBatch(t, server,
		harness.MakeEventJSON(uuid.New().String(), harness.IdxTok01, harness.TenantTok01, harness.SvcTok01, string(domain.SeverityInfo), harness.EvtCodeX01, "synth_scope_01"),
		harness.MakeEventJSON(uuid.New().String(), harness.IdxTok03, harness.TenantTok01, harness.SvcTok02, string(domain.SeverityInfo), harness.EvtCodeX02, "synth_scope_02"),
		harness.MakeEventJSON(uuid.New().String(), harness.IdxTok02, harness.TenantTok01, harness.SvcTok03, string(domain.SeverityInfo), harness.EvtCodeX03, "synth_scope_03"),
	)
}

func TestScope_IntersectionContract(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name           string
		wantIndex      string
		forbiddenIndex string
		wantErrCode    domain.ErrorCode
		filters        query.SearchFilters
		wantTotal      int64
		wantStatus     int
	}{
		{
			name:       "requested index within grant narrows result",
			filters:    query.SearchFilters{LogicalIndexID: harness.IdxTok01},
			wantStatus: http.StatusOK,
			wantTotal:  1,
			wantIndex:  harness.IdxTok01,
		},
		{
			name:        "requested index outside grant returns 403 ACCESS_DENIED",
			filters:     query.SearchFilters{LogicalIndexID: harness.IdxTok02},
			wantStatus:  http.StatusForbidden,
			wantErrCode: domain.CodeAccessDenied,
		},
		{
			name:           "empty logical_index_id searches all granted indices only",
			filters:        query.SearchFilters{},
			wantStatus:     http.StatusOK,
			wantTotal:      2,
			forbiddenIndex: harness.IdxTok02,
		},
		{
			name:       "matching tenant filter returns all granted tenant events",
			filters:    query.SearchFilters{TenantID: harness.TenantTok01},
			wantStatus: http.StatusOK,
			wantTotal:  2,
		},
		{
			name:        "foreign tenant filter denied with 403 ACCESS_DENIED",
			filters:     query.SearchFilters{TenantID: harness.TenantTok02},
			wantStatus:  http.StatusForbidden,
			wantErrCode: domain.CodeAccessDenied,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := harness.NewServer(t)
			seedEventsForScope(t, server)

			req := query.SearchRequest{
				Query:   harness.QueryWildcard,
				Filters: tc.filters,
			}
			resp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, req)

			if tc.wantStatus != http.StatusOK {
				errResp := harness.MustDecode[query.ErrorResponse](t, resp, err, tc.wantStatus)
				if errResp.Code != tc.wantErrCode {
					t.Errorf("error code = %q, want %q", errResp.Code, tc.wantErrCode)
				}
				return
			}

			res := harness.MustDecode[query.SearchResponse](t, resp, err, http.StatusOK)
			if res.Total.Value != tc.wantTotal {
				t.Fatalf("total hits = %d, want %d", res.Total.Value, tc.wantTotal)
			}
			for _, hit := range res.Hits {
				if tc.wantIndex != "" && hit.LogicalIndexID != tc.wantIndex {
					t.Errorf("hit index = %q, want %q", hit.LogicalIndexID, tc.wantIndex)
				}
				if tc.forbiddenIndex != "" && hit.LogicalIndexID == tc.forbiddenIndex {
					t.Errorf("INV-AUTH-006 violation: disclosed unauthorized index %q", hit.LogicalIndexID)
				}
			}
		})
	}
}
