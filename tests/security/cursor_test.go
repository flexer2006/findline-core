package security_test

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/flexer2006/findline-core/internal/auth"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/query"
	"github.com/flexer2006/findline-core/tests/e2e/harness"
)

const (
	expiredCreatedOffset = -15 * time.Minute
	expiredExpiresOffset = -10 * time.Minute
	cursorTokenParts     = 2
)

func TestAdversarial_ATK010_CursorTamperingAndCrossSubjectReplay(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name, subjectID string
		expectedError   domain.ErrorCode
		expectedCode    int
		tamper          bool
	}{
		{
			name:          "cross subject replay returns 403 CROSS_USER_CURSOR_REPLAY",
			subjectID:     harness.SubTok02,
			expectedError: domain.CodeCrossUserCursorReplay,
			expectedCode:  http.StatusForbidden,
			tamper:        false,
		},
		{
			name:          "tampered token returns 403 CURSOR_SIGNATURE_INVALID",
			subjectID:     harness.SubTok01,
			expectedError: domain.CodeCursorInvalid,
			expectedCode:  http.StatusForbidden,
			tamper:        true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := harness.NewServer(t, harness.WithoutDefaultSeeding())
			server.PG().AddTenant(harness.TenantTok01)
			server.PG().AddLogicalIndex(harness.IdxTok01, harness.TenantTok01)
			server.PG().AddGrant(harness.SubTok01, harness.IdxTok01)
			server.PG().AddGrant(harness.SubTok02, harness.IdxTok01)

			sharedScopeHash := auth.ScopeHash([]string{harness.IdxTok01})
			token, err := server.CursorCodec(t).GenerateCursor(new(query.CursorPayload{
				PITID:       "tok-pit-010",
				SearchAfter: []any{harness.SynthEpochTS, harness.SynthUUID01},
				SubjectID:   harness.SubTok01,
				ScopeHash:   sharedScopeHash,
				QueryHash:   query.Fingerprint(nil),
			}))
			if err != nil {
				t.Fatalf("GenerateCursor failed: %v", err)
			}

			if tc.tamper {
				parts := strings.Split(token, ".")
				if len(parts) != cursorTokenParts {
					t.Fatalf("unexpected cursor token format: got %d parts, want %d", len(parts), cursorTokenParts)
				}
				token = parts[0] + "xyz." + parts[1]
			}

			req := query.SearchRequest{
				Pagination: new(query.PageRequest{CursorToken: token}),
			}
			resp, err := server.Client().Post(
				t.Context(),
				harness.RouteSearchV1,
				req,
				map[string]string{auth.DefaultSubjectHeader: tc.subjectID},
			)
			errResp := harness.MustDecode[query.ErrorResponse](t, resp, err, tc.expectedCode)

			if errResp.Code != tc.expectedError {
				t.Errorf("ATK-010: error code = %q, want %q", errResp.Code, tc.expectedError)
			}
			if calls := server.ES().SearchCalls(); calls != 0 {
				t.Errorf("ATK-010: violation! %d queries dispatched to ES on invalid cursor", calls)
			}
		})
	}
}

func TestAdversarial_ATK011_ExpiredCursorReplay(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)

	scopeHash := auth.ScopeHash([]string{harness.IdxTok01, harness.IdxTok03})
	now := time.Now()
	expiredToken, err := server.CursorCodec(t).GenerateCursor(new(query.CursorPayload{
		PITID:       "tok-pit-011",
		SearchAfter: []any{harness.SynthEpochTS, harness.SynthUUID01},
		SubjectID:   harness.SubTok01,
		ScopeHash:   scopeHash,
		CreatedAt:   now.Add(expiredCreatedOffset).Unix(),
		ExpiresAt:   now.Add(expiredExpiresOffset).Unix(),
	}))
	if err != nil {
		t.Fatalf("GenerateCursor failed: %v", err)
	}

	req := query.SearchRequest{
		Pagination: new(query.PageRequest{CursorToken: expiredToken}),
	}
	resp, err := server.Client().Post(
		t.Context(),
		harness.RouteSearchV1,
		req,
		map[string]string{auth.DefaultSubjectHeader: harness.SubTok01},
	)
	errResp := harness.MustDecode[query.ErrorResponse](t, resp, err, http.StatusGone)

	if errResp.Code != domain.CodeCursorExpired {
		t.Errorf("ATK-011: error code = %q, want %q", errResp.Code, domain.CodeCursorExpired)
	}
	if calls := server.ES().SearchCalls(); calls != 0 {
		t.Errorf("ATK-011: violation! %d queries dispatched to ES on expired cursor", calls)
	}
}

func TestAdversarial_CODE002_CursorQueryMutationRejected(t *testing.T) {
	t.Parallel()

	baseReq := func(cursor string) query.SearchRequest {
		return query.SearchRequest{
			Query:     "synth_mut",
			QueryMode: "standard",
			Filters: query.SearchFilters{
				Service: []string{harness.SvcTok01},
				TimeRange: new(query.TimeRange{
					From: "2000-01-01T00:00:00Z",
					To:   "2000-01-01T01:00:00Z",
				}),
			},
			Facets: []string{"service"},
			Timeline: new(query.TimelineSpec{
				Interval: string(domain.TimelineInterval1h),
			}),
			Pagination: new(query.PageRequest{
				Size:        2,
				CursorToken: cursor,
			}),
		}
	}

	tests := [...]struct {
		mutate func(req *query.SearchRequest)
		name   string
	}{
		{
			name: "mutated filters rejected",
			mutate: func(req *query.SearchRequest) {
				req.Filters.Service = []string{harness.SvcTok02}
			},
		},
		{
			name: "mutated query_mode rejected",
			mutate: func(req *query.SearchRequest) {
				req.QueryMode = harness.QueryModeFuzzy
			},
		},
		{
			name: "mutated facets rejected",
			mutate: func(req *query.SearchRequest) {
				req.Facets = []string{"severity"}
			},
		},
		{
			name: "mutated timeline rejected",
			mutate: func(req *query.SearchRequest) {
				req.Timeline = new(query.TimelineSpec{Interval: string(domain.TimelineInterval5m)})
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := harness.NewServer(t)
			harness.MustSeedSequencedEvents(t, server, 4, harness.EvtCodeX01, "synth_mut")

			p1Resp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, baseReq(""))
			p1 := harness.MustDecode[query.SearchResponse](t, p1Resp, err, http.StatusOK)
			if p1.Pagination == nil || p1.Pagination.CursorToken == "" {
				t.Fatal("expected cursor_token on page 1")
			}

			callsBefore := server.ES().SearchCalls()
			mutReq := baseReq(p1.Pagination.CursorToken)
			tc.mutate(&mutReq)

			resp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, mutReq)
			errResp := harness.MustDecode[query.ErrorResponse](t, resp, err, http.StatusForbidden)
			if errResp.Code != domain.CodeCursorInvalid {
				t.Errorf("CODE-002: code = %q, want %q", errResp.Code, domain.CodeCursorInvalid)
			}
			if server.ES().SearchCalls() != callsBefore {
				t.Errorf("CODE-002: ES search executed despite mutated cursor parameters")
			}
		})
	}
}

func TestAdversarial_FUNC002_RawPITOrSearchAfterRejected(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name string
		page query.PageRequest
	}{
		{
			name: "raw pit_id without cursor_token returns 400",
			page: query.PageRequest{PITID: "tok-raw-pit", Size: 5},
		},
		{
			name: "raw search_after without cursor_token returns 400",
			page: query.PageRequest{SearchAfter: []any{harness.SynthEpochTS, harness.SynthUUID01}, Size: 5},
		},
		{
			name: "raw pit_id combined with cursor_token returns 400",
			page: query.PageRequest{PITID: "tok-raw-pit", CursorToken: "tok_cur", Size: 5},
		},
		{
			name: "raw search_after combined with cursor_token returns 400",
			page: query.PageRequest{SearchAfter: []any{harness.SynthEpochTS}, CursorToken: "tok_cur", Size: 5},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := harness.NewServer(t)

			req := query.SearchRequest{
				Query:      harness.QueryWildcard,
				Pagination: new(tc.page),
			}
			resp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, req)
			errResp := harness.MustDecode[query.ErrorResponse](t, resp, err, http.StatusBadRequest)
			if errResp.Code != domain.CodeInvalidQuery {
				t.Errorf("FUNC-002: code = %q, want %q", errResp.Code, domain.CodeInvalidQuery)
			}
			if calls := server.ES().SearchCalls(); calls != 0 {
				t.Errorf("FUNC-002: ES called %d times on raw cursor fields", calls)
			}
		})
	}
}
