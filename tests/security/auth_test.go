package security_test

import (
	"context"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"uuid"

	"github.com/flexer2006/findline-core/internal/auth"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/query"
	"github.com/flexer2006/findline-core/tests/e2e/harness"
)

func TestAdversarial_ATK001_ForbiddenLogicalIndexQuery(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)

	req := query.SearchRequest{
		Query:   "tok_q01",
		Filters: query.SearchFilters{LogicalIndexID: harness.IdxTok02},
	}
	resp, err := server.Client().Post(
		t.Context(),
		harness.RouteSearchV1,
		req,
		map[string]string{auth.DefaultSubjectHeader: harness.SubTok01},
	)
	errResp := harness.MustDecode[query.ErrorResponse](t, resp, err, http.StatusForbidden)

	if errResp.Code != domain.CodeAccessDenied && errResp.Code != domain.CodeForbidden {
		t.Errorf("ATK-001: error code = %q, want %q or %q", errResp.Code, domain.CodeAccessDenied, domain.CodeForbidden)
	}
	if calls := server.ES().SearchCalls(); calls != 0 {
		t.Errorf("ATK-001: violation! %d queries dispatched to ES on forbidden access", calls)
	}
}

func TestAdversarial_ATK002_TenantAndIndexHeaderTampering(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)

	req := query.SearchRequest{
		Query:   harness.QueryWildcard,
		Filters: query.SearchFilters{TenantID: harness.TenantTok02},
	}
	headers := map[string]string{
		auth.DefaultSubjectHeader:  harness.SubTok01,
		harness.HeaderRemoteUser:   "tok_spoof_01",
		harness.HeaderRemoteTenant: "tok_t_spoof",
	}
	resp, err := server.Client().Post(t.Context(), harness.RouteSearchV1, req, headers)
	errResp := harness.MustDecode[query.ErrorResponse](t, resp, err, http.StatusForbidden)

	if errResp.Code != domain.CodeAccessDenied {
		t.Errorf("ATK-002: error code = %q, want %q", errResp.Code, domain.CodeAccessDenied)
	}
	if calls := server.ES().SearchCalls(); calls != 0 {
		t.Errorf("ATK-002: violation! %d queries dispatched to ES on tenant tampering", calls)
	}
}

func TestAdversarial_ATK003_NetworkIsolationAndDirectESBypass(t *testing.T) {
	t.Parallel()

	npPath := filepath.Join("..", "..", "charts", "findline", "templates", "networkpolicy.yaml")
	npBytes, err := os.ReadFile(npPath)
	if err != nil {
		t.Fatalf("ATK-003: failed to read networkpolicy.yaml at %s: %v", npPath, err)
	}
	npContent := string(npBytes)

	requiredSnippets := [...]string{
		"kind: NetworkPolicy",
		"findline.elasticsearchSelectorLabels",
		"findline.postgresSelectorLabels",
		"findline.apiSelectorLabels",
		"port: http",
		"port: postgresql",
	}
	for _, snippet := range requiredSnippets {
		if !strings.Contains(npContent, snippet) {
			t.Errorf("ATK-003: networkpolicy.yaml missing required isolation clause %q", snippet)
		}
	}

	server := harness.NewServer(t)

	tests := [...]struct {
		name, path, method string
	}{
		{name: "DirectSearchEndpoint", path: "/_search", method: http.MethodGet},
		{name: "DirectBulkEndpoint", path: "/_bulk", method: http.MethodPost},
		{name: "DirectCatIndicesEndpoint", path: "/_cat/indices", method: http.MethodGet},
		{name: "PatternIndexSearchEndpoint", path: "/" + domain.EventIndexPattern + "/_search", method: http.MethodGet},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var (
				resp *harness.Response
				reqE error
			)
			if tc.method == http.MethodPost {
				resp, reqE = server.Client().Post(t.Context(), tc.path, nil, nil)
			} else {
				resp, reqE = server.Client().Get(t.Context(), tc.path)
			}
			harness.MustStatus(t, resp, reqE, http.StatusNotFound, http.StatusMethodNotAllowed)
		})
	}
}

func TestAdversarial_ATK008_MidSessionGrantRevocation(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)

	initialScopeHash := auth.ScopeHash([]string{harness.IdxTok01, harness.IdxTok03})
	cursorToken, err := server.CursorCodec(t).GenerateCursor(new(query.CursorPayload{
		PITID:       "tok-pit-008",
		SearchAfter: []any{harness.SynthEpochTS, harness.SynthUUID01},
		SubjectID:   harness.SubTok01,
		ScopeHash:   initialScopeHash,
		QueryHash:   query.Fingerprint(nil),
	}))
	if err != nil {
		t.Fatalf("GenerateCursor failed: %v", err)
	}

	server.PG().RevokeGrant(harness.SubTok01, harness.IdxTok01)
	server.PG().RevokeGrant(harness.SubTok01, harness.IdxTok03)

	req := query.SearchRequest{
		Pagination: new(query.PageRequest{CursorToken: cursorToken}),
	}
	resp, err := server.Client().Post(
		t.Context(),
		harness.RouteSearchV1,
		req,
		map[string]string{auth.DefaultSubjectHeader: harness.SubTok01},
	)
	errResp := harness.MustDecode[query.ErrorResponse](t, resp, err, http.StatusForbidden)

	if errResp.Code != domain.CodeAuthRevokedMidSession {
		t.Errorf("ATK-008: error code = %q, want %q", errResp.Code, domain.CodeAuthRevokedMidSession)
	}
	if calls := server.ES().SearchCalls(); calls != 0 {
		t.Errorf("ATK-008: violation! %d queries dispatched to ES after mid-session revocation", calls)
	}
}

func TestAdversarial_MatchAllQueryInjection(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)

	harness.MustSeedBatch(t, server,
		harness.MakeEventJSON(uuid.New().String(), harness.IdxTok01, harness.TenantTok01, harness.SvcTok01, string(domain.SeverityInfo), harness.EvtCodeX01, "synth_auth_doc_01"),
		harness.MakeEventJSON(uuid.New().String(), harness.IdxTok02, harness.TenantTok01, harness.SvcTok02, string(domain.SeverityInfo), harness.EvtCodeX02, "synth_unauth_doc_02"),
	)

	var intercepted atomic.Bool
	server.ES().SetSearchInterceptor(func(_ context.Context, dsl map[string]any) error {
		intercepted.Store(true)
		return harness.AssertDSLFilterIndices(dsl, harness.IdxTok01, harness.IdxTok02)
	})

	req := query.SearchRequest{Query: `{"query": {"match_all": {}}}`}
	resp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, req)
	result := harness.MustDecode[query.SearchResponse](t, resp, err, http.StatusOK)

	if !intercepted.Load() {
		t.Fatal("expected search interceptor to inspect ES DSL")
	}
	for _, hit := range result.Hits {
		if hit.LogicalIndexID == harness.IdxTok02 {
			t.Errorf("INV-AUTH-008 violation: match_all injection disclosed unauthorized index %q", hit.LogicalIndexID)
		}
	}
}

func TestAdversarial_CODE001_ClosePITAuthAndFailClosed(t *testing.T) {
	t.Parallel()

	t.Run("cross-subject ClosePIT returns 403 CROSS_USER_CURSOR_REPLAY and keeps PIT open", func(t *testing.T) {
		t.Parallel()
		server := harness.NewServer(t)
		harness.MustSeedSequencedEvents(t, server, 4, harness.EvtCodeX01, "synth_cpit_xsub")

		p1 := harness.MustSearchPage(t, server, harness.SubTok01, "", 2)
		if server.ES().ActivePITCount() != 1 {
			t.Fatalf("expected 1 active PIT, got %d", server.ES().ActivePITCount())
		}

		resp, err := server.Client().DeletePIT(t.Context(), harness.SubTok02, map[string]string{
			"cursor_token": p1.Pagination.CursorToken,
		})
		errResp := harness.MustDecode[query.ErrorResponse](t, resp, err, http.StatusForbidden)
		if errResp.Code != domain.CodeCrossUserCursorReplay {
			t.Errorf("CODE-001: code = %q, want %q", errResp.Code, domain.CodeCrossUserCursorReplay)
		}
		if server.ES().ActivePITCount() != 1 {
			t.Errorf("CODE-001: PIT should remain open after cross-subject ClosePIT rejection, got %d", server.ES().ActivePITCount())
		}
	})

	t.Run("raw pit_id rejected with 403 CURSOR_SIGNATURE_INVALID on body and query param", func(t *testing.T) {
		t.Parallel()
		server := harness.NewServer(t)

		respBody, err := server.Client().DeletePIT(t.Context(), harness.SubTok01, map[string]string{"pit_id": "tok-raw-pit"})
		errResp := harness.MustDecode[query.ErrorResponse](t, respBody, err, http.StatusForbidden)
		if errResp.Code != domain.CodeCursorInvalid {
			t.Errorf("CODE-001 body raw pit_id: code = %q, want %q", errResp.Code, domain.CodeCursorInvalid)
		}

		q := url.Values{"pit_id": {"tok-raw-pit"}}
		respQuery, err := server.Client().DeleteWithQuery(t.Context(), harness.RoutePITAPIV1, q, harness.SubTok01)
		errRespQ := harness.MustDecode[query.ErrorResponse](t, respQuery, err, http.StatusForbidden)
		if errRespQ.Code != domain.CodeCursorInvalid {
			t.Errorf("CODE-001 query raw pit_id: code = %q, want %q", errRespQ.Code, domain.CodeCursorInvalid)
		}
	})

	t.Run("PG outage on ClosePIT fails closed with 503 ACL_LOOKUP_FAILED", func(t *testing.T) {
		t.Parallel()
		server := harness.NewServer(t)
		harness.MustSeedSequencedEvents(t, server, 4, harness.EvtCodeX01, "synth_cpit_pg")

		p1 := harness.MustSearchPage(t, server, harness.SubTok01, "", 2)
		server.SetPostgresError(context.DeadlineExceeded)

		resp, err := server.Client().DeletePIT(t.Context(), harness.SubTok01, map[string]string{
			"cursor_token": p1.Pagination.CursorToken,
		})
		errResp := harness.MustDecode[query.ErrorResponse](t, resp, err, http.StatusServiceUnavailable)
		if errResp.Code != domain.CodeAuthLookupFailed {
			t.Errorf("CODE-001 PG outage: code = %q, want %q", errResp.Code, domain.CodeAuthLookupFailed)
		}
		if server.ES().ActivePITCount() != 1 {
			t.Errorf("CODE-001: PIT should remain open when PG lookup fails, got %d", server.ES().ActivePITCount())
		}
	})

	t.Run("ClosePIT via cursor_token query parameter succeeds and frees PIT", func(t *testing.T) {
		t.Parallel()
		server := harness.NewServer(t)
		harness.MustSeedSequencedEvents(t, server, 4, harness.EvtCodeX01, "synth_cpit_q")

		p1 := harness.MustSearchPage(t, server, harness.SubTok01, "", 2)
		q := url.Values{"cursor_token": {p1.Pagination.CursorToken}}
		resp, err := server.Client().DeleteWithQuery(t.Context(), harness.RoutePITAPIV1, q, harness.SubTok01)
		closeResp := harness.MustDecode[query.ClosePITResponse](t, resp, err, http.StatusOK)
		if !closeResp.Closed {
			t.Error("expected closed == true")
		}
		if server.ES().ActivePITCount() != 0 {
			t.Errorf("expected ActivePITCount == 0, got %d", server.ES().ActivePITCount())
		}
	})
}
