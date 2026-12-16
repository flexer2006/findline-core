package features_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"uuid"

	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/query"
	"github.com/flexer2006/findline-core/tests/e2e/harness"
)

func TestFailClosed_PostgresFailureOnSearch(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		pgErr error
		name  string
	}{
		{
			name:  "postgres deadline exceeded returns 503 with zero ES calls",
			pgErr: context.DeadlineExceeded,
		},
		{
			name:  "postgres connection error returns 503 with zero ES calls",
			pgErr: errors.New("synth_pg_err_01"),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := harness.NewServer(t)

			server.SetPostgresError(tc.pgErr)
			esCallsBefore := server.ES().SearchCalls()

			resp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, query.SearchRequest{Query: harness.QueryWildcard})
			errResp := harness.MustDecode[query.ErrorResponse](t, resp, err, http.StatusServiceUnavailable)

			if errResp.Code != domain.CodeAuthLookupFailed {
				t.Errorf("error code = %q, want %q", errResp.Code, domain.CodeAuthLookupFailed)
			}
			if esCallsAfter := server.ES().SearchCalls(); esCallsAfter != esCallsBefore {
				t.Errorf("INV-AUTH-007 violation: ES queried during DB failure (calls %d -> %d)", esCallsBefore, esCallsAfter)
			}
		})
	}
}

func TestFailClosed_ElasticsearchOutageOnSearch(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)

	server.ES().SetSearchErr(errors.New("synth_es_err_01"))

	resp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, query.SearchRequest{Query: harness.QueryWildcard})
	errResp := harness.MustDecode[query.ErrorResponse](t, resp, err, http.StatusServiceUnavailable)

	if errResp.Code == "" {
		t.Error("expected structured error code on ES outage")
	}
}

func TestFailClosed_PostgresOutageOnIngest(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)

	server.SetPostgresError(domain.ErrStorageUnavailable)
	eventJSON := harness.MakeEventJSON(
		uuid.New().String(), harness.IdxTok01, harness.TenantTok01, harness.SvcTok01,
		string(domain.SeverityInfo), harness.EvtCodeX01, "synth_msg_01",
	)

	resp, err := server.Client().PostEvent(t.Context(), harness.SubPipeline, eventJSON)
	harness.MustStatus(t, resp, err, http.StatusServiceUnavailable)

	if calls := server.ES().BulkCalls(); calls != 0 {
		t.Errorf("INV-AUTH-007 violation: %d ES bulk calls dispatched during PG outage", calls)
	}
}

func TestFailClosed_InactiveSubject(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)

	server.PG().RevokeGrant(harness.SubTok01, harness.IdxTok01)
	server.PG().RevokeGrant(harness.SubTok01, harness.IdxTok03)
	esCallsBefore := server.ES().SearchCalls()

	resp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, query.SearchRequest{Query: harness.QueryWildcard})
	res := harness.MustDecode[query.SearchResponse](t, resp, err, http.StatusOK)

	if res.Total.Value != 0 || len(res.Hits) != 0 {
		t.Errorf("expected 0 hits for revoked subject, got total=%d hits=%d", res.Total.Value, len(res.Hits))
	}
	if server.ES().SearchCalls() != esCallsBefore {
		t.Error("INV-AUTH-002 violation: ES queried for subject with zero active grants")
	}
}
