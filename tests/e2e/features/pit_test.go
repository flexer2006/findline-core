package features_test

import (
	"net/http"
	"testing"

	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/query"
	"github.com/flexer2006/findline-core/tests/e2e/harness"
)

func TestPIT_FullPaginationWalk(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)
	harness.MustSeedSequencedEvents(t, server, 4, harness.EvtCodeX01, "synth_pit")

	const pageSize = 2
	p1 := harness.MustSearchPage(t, server, harness.SubTok01, "", pageSize)
	if len(p1.Hits) != pageSize {
		t.Fatalf("page 1 hits = %d, want %d", len(p1.Hits), pageSize)
	}
	if !p1.Pagination.HasMore || p1.Pagination.CursorToken == "" {
		t.Fatalf("page 1 expected has_more=true and non-empty cursor_token")
	}

	p1IDs := make(map[string]struct{}, len(p1.Hits))
	for _, h := range p1.Hits {
		p1IDs[h.EventID] = struct{}{}
	}

	p2 := harness.MustSearchPage(t, server, harness.SubTok01, p1.Pagination.CursorToken, pageSize)
	if len(p2.Hits) != pageSize {
		t.Fatalf("page 2 hits = %d, want %d", len(p2.Hits), pageSize)
	}
	for _, h := range p2.Hits {
		if _, dup := p1IDs[h.EventID]; dup {
			t.Errorf("ADR-0007 violation: duplicate document across pages: %s", h.EventID)
		}
	}

	lastP1 := p1.Hits[len(p1.Hits)-1]
	firstP2 := p2.Hits[0]
	if lastP1.Timestamp < firstP2.Timestamp {
		t.Errorf("ADR-0007 ordering violation: p1 %s < p2 %s", lastP1.Timestamp, firstP2.Timestamp)
	} else if lastP1.Timestamp == firstP2.Timestamp && lastP1.EventID >= firstP2.EventID {
		t.Errorf("ADR-0007 tiebreaker violation: p1 %s >= p2 %s", lastP1.EventID, firstP2.EventID)
	}

	if !p2.Pagination.HasMore || p2.Pagination.CursorToken == "" {
		t.Fatalf("page 2 expected has_more=true and non-empty cursor_token")
	}

	p3 := harness.MustSearchPage(t, server, harness.SubTok01, p2.Pagination.CursorToken, pageSize)
	if len(p3.Hits) != 0 {
		t.Errorf("exhausted page hits = %d, want 0", len(p3.Hits))
	}
	if p3.Pagination.HasMore {
		t.Error("expected has_more == false on exhausted page")
	}
}

func TestPIT_DeletePITRelease(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)
	harness.MustSeedSequencedEvents(t, server, 5, harness.EvtCodeX01, "synth_pit")

	p1 := harness.MustSearchPage(t, server, harness.SubTok01, "", 2)
	if p1.Pagination.CursorToken == "" {
		t.Fatal("expected non-empty cursor token")
	}

	closeResult := harness.MustDeletePIT(t, server, harness.SubTok01, p1.Pagination.CursorToken)
	if !closeResult.Closed {
		t.Error("expected closed == true")
	}
	if active := server.ES().ActivePITCount(); active != 0 {
		t.Errorf("expected ActivePITCount == 0 after ClosePIT, got %d", active)
	}

	afterResp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, query.SearchRequest{
		Pagination: new(query.PageRequest{
			Size:        2,
			CursorToken: p1.Pagination.CursorToken,
		}),
	})
	errResp := harness.MustDecode[query.ErrorResponse](t, afterResp, err, http.StatusGone)
	if errResp.Code != domain.CodeCursorExpired {
		t.Errorf("error code = %q, want %q", errResp.Code, domain.CodeCursorExpired)
	}
}

func TestPIT_SinglePageClosesPITImmediately(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)
	harness.MustSeedSequencedEvents(t, server, 3, harness.EvtCodeX01, "synth_pit_single")

	p1 := harness.MustSearchPage(t, server, harness.SubTok01, "", 10)
	if len(p1.Hits) != 3 {
		t.Fatalf("hits = %d, want 3", len(p1.Hits))
	}
	if p1.Pagination.HasMore {
		t.Error("expected has_more == false on single-page result")
	}
	if p1.Pagination.PITID != "" {
		t.Errorf("expected cleared pit_id on single-page result, got %q", p1.Pagination.PITID)
	}
	if active := server.ES().ActivePITCount(); active != 0 {
		t.Errorf("CODE-006 violation: expected ActivePITCount == 0 after single-page HasMore==false search, got %d", active)
	}
}
