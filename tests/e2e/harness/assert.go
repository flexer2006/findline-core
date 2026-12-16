package harness

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"testing"
	"uuid"

	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/platform"
	"github.com/flexer2006/findline-core/internal/query"
)

const minutesPerHour = 60

func MustStatus(tb testing.TB, resp *Response, err error, wantStatuses ...int) *Response {
	tb.Helper()
	if err != nil {
		tb.Fatalf("HTTP request failed: %v", err)
	}
	if resp == nil {
		tb.Fatal("HTTP response is nil")
	}
	if !slices.Contains(wantStatuses, resp.StatusCode) {
		tb.Fatalf("HTTP status = %d, want one of %v (body=%s)", resp.StatusCode, wantStatuses, resp.String())
	}
	return resp
}

func MustDecode[T any](tb testing.TB, resp *Response, err error, wantStatus int) T {
	tb.Helper()
	r := MustStatus(tb, resp, err, wantStatus)
	out := new(T)
	r.MustDecodeJSON(tb, out)
	return *out
}

func MustSearchPage(tb testing.TB, s *Server, subjectID, cursor string, size int) query.SearchResponse {
	tb.Helper()
	req := query.SearchRequest{
		Pagination: new(query.PageRequest{
			Size:        size,
			CursorToken: cursor,
		}),
	}
	if cursor == "" {
		req.Query = QueryWildcard
	}
	resp, err := s.Client().PostSearch(tb.Context(), subjectID, req)
	res := MustDecode[query.SearchResponse](tb, resp, err, http.StatusOK)
	if res.Pagination == nil {
		tb.Fatalf("expected non-nil Pagination in search response (hits=%d)", len(res.Hits))
	}
	return res
}

func MustDeletePIT(tb testing.TB, s *Server, subjectID, cursor string) query.ClosePITResponse {
	tb.Helper()
	resp, err := s.Client().DeletePIT(tb.Context(), subjectID, map[string]string{"cursor_token": cursor})
	return MustDecode[query.ClosePITResponse](tb, resp, err, http.StatusOK)
}

func MustSeedBatch(tb testing.TB, s *Server, lines ...string) {
	tb.Helper()
	resp, err := s.Client().PostBatch(tb.Context(), SubPipeline, BuildNDJSON(lines...), platform.MediaTypeXNDJSON, "")
	MustStatus(tb, resp, err, http.StatusOK)
	s.Refresh()
}

func MustSeedSequencedEvents(tb testing.TB, s *Server, count int, code, msgPrefix string) {
	tb.Helper()
	lines := make([]string, 0, count)
	for i := range count {
		ts := fmt.Sprintf("2000-01-01T00:%02d:00Z", i%minutesPerHour)
		msg := fmt.Sprintf("%s_%02d", msgPrefix, i)
		lines = append(lines, MakeEventAtJSON(
			uuid.New().String(), ts, IdxTok01, TenantTok01, SvcTok01, string(domain.SeverityInfo), code, msg,
		))
	}
	MustSeedBatch(tb, s, lines...)
}

func AssertDSLFilterIndices(dsl map[string]any, expectedIdx, forbiddenIdx string) error {
	queryMap, ok := dsl["query"].(map[string]any)
	if !ok {
		return errors.New("INV-AUTH-004 violation: dsl missing query")
	}
	boolMap, ok := queryMap["bool"].(map[string]any)
	if !ok {
		return errors.New("INV-AUTH-004 violation: dsl.query missing bool")
	}
	filters, ok := boolMap["filter"].([]any)
	if !ok {
		return errors.New("INV-AUTH-004 violation: dsl.query.bool missing filter")
	}

	hasExpected := false
	for _, f := range filters {
		fMap, isMap := f.(map[string]any)
		if !isMap {
			continue
		}
		terms, hasTerms := fMap["terms"].(map[string]any)
		if !hasTerms {
			continue
		}
		idxs, hasIdxs := terms["logical_index_id"].([]any)
		if !hasIdxs {
			continue
		}
		for _, idx := range idxs {
			s := fmt.Sprintf("%v", idx)
			if s == expectedIdx {
				hasExpected = true
			}
			if forbiddenIdx != "" && s == forbiddenIdx {
				return errors.New("INV-AUTH-003 violation: unauthorized index in bool.filter")
			}
		}
	}
	if !hasExpected {
		return errors.New("INV-AUTH-004 violation: bool.filter missing permitted index")
	}
	return nil
}

func MustDSLFuzzyMultiMatch(tb testing.TB, dsl map[string]any) map[string]any {
	tb.Helper()
	if dsl == nil {
		tb.Fatal("no DSL captured by mock ES")
	}
	queryMap, ok := dsl["query"].(map[string]any)
	if !ok {
		tb.Fatal("query missing in DSL")
	}
	boolMap, ok := queryMap["bool"].(map[string]any)
	if !ok {
		tb.Fatal("bool missing in DSL.query")
	}
	mustList, ok := boolMap["must"].([]any)
	if !ok || len(mustList) == 0 {
		tb.Fatal("must clause missing in DSL")
	}
	firstMust, ok := mustList[0].(map[string]any)
	if !ok {
		tb.Fatal("must[0] is not an object")
	}
	innerBool, ok := firstMust["bool"].(map[string]any)
	if !ok {
		tb.Fatal("must[0].bool missing")
	}
	shouldList, ok := innerBool["should"].([]any)
	if !ok {
		tb.Fatal("must[0].bool.should missing")
	}
	for _, s := range shouldList {
		sMap, isMap := s.(map[string]any)
		if !isMap {
			continue
		}
		if mm, isMM := sMap["multi_match"].(map[string]any); isMM && mm["fuzziness"] != nil {
			return mm
		}
	}
	tb.Fatal("multi_match fuzzy clause not found in DSL")
	return nil
}
