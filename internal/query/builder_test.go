package query

import (
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
)

const (
	testRangeStart       = "2000-01-01T00:00:00Z"
	testRangeEnd         = "2000-01-01T23:59:59Z"
	testRangeMid09       = "2000-01-01T09:00:00Z"
	testRangeMid10       = "2000-01-01T10:00:00Z"
	testRangeMid12       = "2000-01-01T12:00:00Z"
	testSortTSMillis     = 946684800000
	testCustomKeepAliveS = 45 * time.Second
)

func TestBuilder_ValidateBounds(t *testing.T) {
	t.Parallel()
	b := NewBuilder(config.Default().SearchLimits)

	tooManyFilters := make([]string, maxFilterTerms+1)
	for i := range tooManyFilters {
		tooManyFilters[i] = fmt.Sprintf("item_%02d", i)
	}

	tests := [...]struct {
		targetErr error
		req       *SearchRequest
		name      string
		expectErr bool
	}{
		{
			name:      "nil request",
			req:       nil,
			targetErr: domain.ErrInvalidQuery,
			expectErr: true,
		},
		{
			name:      "invalid UTF-8 query string",
			req:       new(SearchRequest{Query: "\x00\x01\x02\xff"}),
			targetErr: domain.ErrInvalidQuery,
			expectErr: true,
		},
		{
			name:      "oversized query string (> 1024)",
			req:       new(SearchRequest{Query: strings.Repeat("a", config.DefaultSearchMaxQueryLength+1)}),
			targetErr: domain.ErrInvalidQuery,
			expectErr: true,
		},
		{
			name:      "negative page size returns ErrInvalidQuery",
			req:       new(SearchRequest{Pagination: new(PageRequest{Size: -1})}),
			targetErr: domain.ErrInvalidQuery,
			expectErr: true,
		},
		{
			name:      "exact max page size (100) passes",
			req:       new(SearchRequest{Pagination: new(PageRequest{Size: config.DefaultSearchMaxPageSize})}),
			expectErr: false,
		},
		{
			name:      "oversized page size (> 100)",
			req:       new(SearchRequest{Pagination: new(PageRequest{Size: config.DefaultSearchMaxPageSize + 1})}),
			targetErr: domain.ErrInvalidQuery,
			expectErr: true,
		},
		{
			name:      "cyrillic query 600 runes passes",
			req:       new(SearchRequest{Query: strings.Repeat("ф", 600)}),
			expectErr: false,
		},
		{
			name:      "cyrillic query 1025 runes fails",
			req:       new(SearchRequest{Query: strings.Repeat("ф", config.DefaultSearchMaxQueryLength+1)}),
			targetErr: domain.ErrInvalidQuery,
			expectErr: true,
		},
		{
			name:      "unsupported sort field returns ErrInvalidQuery",
			req:       new(SearchRequest{Sort: []SortField{{Field: esFieldMessage, Order: sortOrderAsc}}}),
			targetErr: domain.ErrInvalidQuery,
			expectErr: true,
		},
		{
			name:      "unsupported sort order returns ErrInvalidQuery",
			req:       new(SearchRequest{Sort: []SortField{{Field: esFieldSeverity, Order: "sideways"}}}),
			targetErr: domain.ErrInvalidQuery,
			expectErr: true,
		},
		{
			name: "more than 3 sort fields returns ErrInvalidQuery",
			req: new(SearchRequest{
				Sort: []SortField{
					{Field: esFieldSeverity, Order: sortOrderAsc},
					{Field: esFieldTimestamp, Order: sortOrderDesc},
					{Field: apiFieldTimestamp, Order: sortOrderAsc},
					{Field: esFieldSeverity, Order: sortOrderDesc},
				},
			}),
			targetErr: domain.ErrInvalidQuery,
			expectErr: true,
		},
		{
			name:      "unknown facet returns ErrInvalidFilterSpec",
			req:       new(SearchRequest{Facets: []string{"tok_unknown_facet"}}),
			targetErr: domain.ErrInvalidFilterSpec,
			expectErr: true,
		},
		{
			name:      "oversized facets count (> 10) returns ErrInvalidFilterSpec",
			req:       new(SearchRequest{Facets: slices.Repeat([]string{esFieldService}, maxFacetFields+1)}),
			targetErr: domain.ErrInvalidFilterSpec,
			expectErr: true,
		},
		{
			name:      "oversized service filter slice (> 20) returns ErrInvalidFilterSpec",
			req:       new(SearchRequest{Filters: SearchFilters{Service: tooManyFilters}}),
			targetErr: domain.ErrInvalidFilterSpec,
			expectErr: true,
		},
		{
			name:      "oversized event_code filter slice (> 20) returns ErrInvalidFilterSpec",
			req:       new(SearchRequest{Filters: SearchFilters{EventCode: tooManyFilters}}),
			targetErr: domain.ErrInvalidFilterSpec,
			expectErr: true,
		},
		{
			name:      "oversized severity filter slice (> 20) returns ErrInvalidFilterSpec",
			req:       new(SearchRequest{Filters: SearchFilters{Severity: tooManyFilters}}),
			targetErr: domain.ErrInvalidFilterSpec,
			expectErr: true,
		},
		{
			name:      "oversized host filter slice (> 20) returns ErrInvalidFilterSpec",
			req:       new(SearchRequest{Filters: SearchFilters{Host: tooManyFilters}}),
			targetErr: domain.ErrInvalidFilterSpec,
			expectErr: true,
		},
		{
			name: "invalid date format in from returns ErrInvalidQuery",
			req: new(SearchRequest{
				Filters: SearchFilters{
					TimeRange: new(TimeRange{From: "tok_bad_ts"}),
				},
			}),
			targetErr: domain.ErrInvalidQuery,
			expectErr: true,
		},
		{
			name: "invalid date format in to returns ErrInvalidQuery",
			req: new(SearchRequest{
				Filters: SearchFilters{
					TimeRange: new(TimeRange{To: "2000-99-99T99:99:99Z"}),
				},
			}),
			targetErr: domain.ErrInvalidQuery,
			expectErr: true,
		},
		{
			name: "invalid timeline interval returns ErrInvalidTimeline",
			req: new(SearchRequest{
				Timeline: new(TimelineSpec{Interval: "2h"}),
			}),
			targetErr: domain.ErrInvalidTimeline,
			expectErr: true,
		},
		{
			name: "invalid timeline time_zone returns ErrInvalidQuery",
			req: new(SearchRequest{
				Timeline: new(TimelineSpec{Interval: string(domain.TimelineInterval1h), TimeZone: "Invalid/Zone"}),
				Filters:  SearchFilters{TimeRange: new(TimeRange{From: testRangeStart, To: testRangeEnd})},
			}),
			targetErr: domain.ErrInvalidQuery,
			expectErr: true,
		},
		{
			name: "unbounded 1h timeline interval rejected with ErrInvalidFilterSpec",
			req: new(SearchRequest{
				Timeline: new(TimelineSpec{Interval: string(domain.TimelineInterval1h)}),
			}),
			targetErr: domain.ErrInvalidFilterSpec,
			expectErr: true,
		},
		{
			name: "unbounded 1d timeline interval rejected with ErrInvalidFilterSpec",
			req: new(SearchRequest{
				Timeline: new(TimelineSpec{Interval: string(domain.TimelineInterval1d)}),
			}),
			targetErr: domain.ErrInvalidFilterSpec,
			expectErr: true,
		},
		{
			name: "time range to before from",
			req: new(SearchRequest{
				Timeline: new(TimelineSpec{Interval: string(domain.TimelineInterval1h)}),
				Filters: SearchFilters{
					TimeRange: new(TimeRange{
						From: testRangeMid12,
						To:   testRangeMid10,
					}),
				},
			}),
			targetErr: domain.ErrInvalidQuery,
			expectErr: true,
		},
		{
			name: "timeline buckets equal maximum 500 passes",
			req: new(SearchRequest{
				Timeline: new(TimelineSpec{Interval: string(domain.TimelineInterval1m)}),
				Filters: SearchFilters{
					TimeRange: new(TimeRange{
						From: "2000-01-01T00:00:00Z",
						To:   "2000-01-01T08:20:00Z",
					}),
				},
			}),
			expectErr: false,
		},
		{
			name: "timeline buckets exceed maximum 500",
			req: new(SearchRequest{
				Timeline: new(TimelineSpec{Interval: string(domain.TimelineInterval1m)}),
				Filters: SearchFilters{
					TimeRange: new(TimeRange{
						From: testRangeStart,
						To:   testRangeMid10,
					}),
				},
			}),
			targetErr: domain.ErrInvalidFilterSpec,
			expectErr: true,
		},
		{
			name: "1h timeline exceeding 500 buckets rejected",
			req: new(SearchRequest{
				Timeline: new(TimelineSpec{Interval: string(domain.TimelineInterval1h)}),
				Filters: SearchFilters{
					TimeRange: new(TimeRange{
						From: "2000-01-01T00:00:00Z",
						To:   "2000-02-01T00:00:00Z",
					}),
				},
			}),
			targetErr: domain.ErrInvalidFilterSpec,
			expectErr: true,
		},
		{
			name: "unbounded 1m interval rejected with ErrInvalidFilterSpec",
			req: new(SearchRequest{
				Query: "*",
				Timeline: new(TimelineSpec{
					Interval: string(domain.TimelineInterval1m),
				}),
			}),
			targetErr: domain.ErrInvalidFilterSpec,
			expectErr: true,
		},
		{
			name: "bounded 1m interval succeeds",
			req: new(SearchRequest{
				Query: "*",
				Timeline: new(TimelineSpec{
					Interval: string(domain.TimelineInterval1m),
				}),
				Filters: SearchFilters{
					TimeRange: new(TimeRange{
						From: testRangeMid09,
						To:   testRangeMid10,
					}),
				},
			}),
			expectErr: false,
		},
		{
			name: "valid parameters pass",
			req: new(SearchRequest{
				Query: "tok_q01 tok_q02",
				Timeline: new(TimelineSpec{
					Interval: string(domain.TimelineInterval1h),
					TimeZone: defaultTimelineTZ,
				}),
				Filters: SearchFilters{
					TimeRange: new(TimeRange{
						From: testRangeStart,
						To:   testRangeEnd,
					}),
				},
				Pagination: new(PageRequest{Size: 50}),
			}),
			expectErr: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := b.ValidateBounds(tc.req)
			if tc.expectErr {
				if !errors.Is(err, tc.targetErr) {
					t.Errorf("%s: expected error %v, got %v", tc.name, tc.targetErr, err)
				}
			} else if err != nil {
				t.Errorf("%s: unexpected error: %v", tc.name, err)
			}
		})
	}
}

func TestBuilder_BuildQueryDSL(t *testing.T) {
	t.Parallel()
	b := NewBuilder(config.SearchLimits{})

	t.Run("empty effective indices returns ErrAccessDenied", func(t *testing.T) {
		t.Parallel()
		req := new(SearchRequest{Query: "tok_q01"})
		_, err := b.BuildQueryDSL(req, nil, "", nil)
		if !errors.Is(err, domain.ErrAccessDenied) {
			t.Errorf("expected ErrAccessDenied, got %v", err)
		}
	})

	t.Run("full search DSL construction with pre-filter and filtered phrase suggest", func(t *testing.T) {
		t.Parallel()
		req := new(SearchRequest{
			Query:     "tok_q01 tok_q02",
			QueryMode: queryModeFuzzy,
			Filters: SearchFilters{
				TimeRange: new(TimeRange{
					From: testRangeStart,
					To:   testRangeEnd,
				}),
				Service:   []string{"tok_svc_01", "tok_svc_02"},
				EventCode: []string{"EVT_X01"},
				Severity:  []string{string(domain.SeverityError)},
				Host:      []string{"h01.synth.invalid"},
				TraceID:   "tok_tr_01",
				TenantID:  "tok_t01",
			},
			Facets:      []string{esFieldService, esFieldEventCode},
			Timeline:    new(TimelineSpec{Interval: string(domain.TimelineInterval1h), TimeZone: defaultTimelineTZ}),
			Highlight:   true,
			Suggestions: true,
			Sort: []SortField{
				{Field: esFieldSeverity, Order: sortOrderAsc},
			},
			Pagination: new(PageRequest{
				Size: 50,
			}),
		})

		effectiveIndices := []string{"tok_idx_02", "tok_idx_01"}
		pitID := "tok_pit_01"
		searchAfter := []any{testSortTSMillis, "tok_evt_01"}

		dsl, err := b.BuildQueryDSL(req, effectiveIndices, pitID, searchAfter)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		pit, ok := dsl["pit"].(map[string]any)
		if !ok || pit["id"] != pitID || pit["keep_alive"] != "2m" {
			t.Errorf("pit = %v, want id %s and keep_alive 2m", dsl["pit"], pitID)
		}
		if dsl["search_after"] == nil {
			t.Errorf("search_after is nil")
		}

		queryBlock, ok := dsl["query"].(map[string]any)
		if !ok {
			t.Fatalf("query block missing: %v", dsl)
		}
		boolBlock, ok := queryBlock["bool"].(map[string]any)
		if !ok {
			t.Fatalf("bool block missing: %v", queryBlock)
		}
		filters, ok := boolBlock["filter"].([]map[string]any)
		if !ok || len(filters) == 0 {
			t.Fatalf("filter clauses missing: %v", boolBlock)
		}

		termsClause, ok := filters[0]["terms"].(map[string]any)
		if !ok {
			t.Fatalf("expected terms filter at index 0, got %v", filters[0])
		}
		indices, ok := termsClause[esFieldLogicalIndexID].([]string)
		if !ok || len(indices) != 2 || indices[0] != "tok_idx_01" || indices[1] != "tok_idx_02" {
			t.Errorf("expected sorted indices [tok_idx_01 tok_idx_02], got %v", termsClause[esFieldLogicalIndexID])
		}

		mustClauses, ok := boolBlock["must"].([]map[string]any)
		if !ok || len(mustClauses) == 0 {
			t.Fatalf("must clauses missing: %v", boolBlock)
		}
		innerBool, ok := mustClauses[0]["bool"].(map[string]any)
		if !ok {
			t.Fatalf("inner bool missing: %v", mustClauses[0])
		}
		shouldClauses, ok := innerBool["should"].([]map[string]any)
		if !ok || len(shouldClauses) != 3 {
			t.Fatalf("expected 3 should clauses, got %v", innerBool)
		}

		eventCodeTerm, ok := shouldClauses[0]["term"].(map[string]any)[esFieldEventCode].(map[string]any)
		if !ok || eventCodeTerm["boost"] != boostExactEventCode {
			t.Errorf("expected event_code boost %v, got %v", boostExactEventCode, shouldClauses[0])
		}
		serviceTerm, ok := shouldClauses[1]["term"].(map[string]any)[esFieldService].(map[string]any)
		if !ok || serviceTerm["boost"] != boostExactService {
			t.Errorf("expected service boost %v, got %v", boostExactService, shouldClauses[1])
		}
		multiMatch, ok := shouldClauses[2]["multi_match"].(map[string]any)
		if !ok || multiMatch["fuzziness"] != fuzzyFuzzinessAuto || multiMatch["prefix_length"] != fuzzyPrefixLength {
			t.Errorf("expected %s fuzziness, got %v", fuzzyFuzzinessAuto, shouldClauses[2])
		}

		aggs, ok := dsl["aggs"].(map[string]any)
		if !ok {
			t.Fatalf("aggs missing: %v", dsl)
		}
		svcFacet, ok := aggs[esFieldService+facetAggSuffix].(map[string]any)
		if !ok {
			t.Errorf("service_facet missing from aggs: %v", aggs)
		} else if termsCfg, tOK := svcFacet["terms"].(map[string]any); !tOK || termsCfg["size"] != config.DefaultSearchMaxFacetBuckets {
			t.Errorf("service_facet.terms.size = %v, want %d", svcFacet["terms"], config.DefaultSearchMaxFacetBuckets)
		}
		if _, has := aggs[esFieldEventCode+facetAggSuffix]; !has {
			t.Errorf("event_code_facet missing from aggs: %v", aggs)
		}
		if _, has := aggs[timelineAggKey]; !has {
			t.Errorf("timeline missing from aggs: %v", aggs)
		}

		if dsl["highlight"] == nil {
			t.Errorf("highlight is nil")
		}
		suggestMap, ok := dsl["suggest"].(map[string]any)
		if !ok {
			t.Fatalf("suggest missing or wrong type: %v", dsl["suggest"])
		}
		msgSuggest, ok := suggestMap["message_suggest"].(map[string]any)
		if !ok {
			t.Fatalf("message_suggest missing: %v", suggestMap)
		}
		if _, hasTerm := msgSuggest["term"]; hasTerm {
			t.Fatal("SECURITY VIOLATION: unfiltered term suggest must never be emitted")
		}
		phraseCfg, ok := msgSuggest["phrase"].(map[string]any)
		if !ok {
			t.Fatalf("phrase suggester missing: %v", msgSuggest)
		}
		collateCfg, ok := phraseCfg["collate"].(map[string]any)
		if !ok || collateCfg["prune"] != true {
			t.Fatalf("phrase.collate missing or prune!=true: %v", phraseCfg)
		}
		collateQuery, ok := collateCfg["query"].(map[string]any)
		if !ok {
			t.Fatalf("collate.query missing: %v", collateCfg)
		}
		collateSource, ok := collateQuery["source"].(map[string]any)
		if !ok {
			t.Fatalf("collate.query.source missing: %v", collateQuery)
		}
		collateBool, ok := collateSource["bool"].(map[string]any)
		if !ok || collateBool["filter"] == nil || collateBool["must"] == nil {
			t.Fatalf("collate.query.source.bool missing filter or must: %v", collateSource)
		}

		sortFields, ok := dsl["sort"].([]map[string]any)
		if !ok || len(sortFields) != 3 {
			t.Fatalf("expected 3 sort fields [severity, @timestamp, event_id], got %v", dsl["sort"])
		}
		if _, hasSev := sortFields[0][esFieldSeverity]; !hasSev {
			t.Errorf("sortFields[0] = %v, want severity first", sortFields[0])
		}
		if _, hasTS := sortFields[1][esFieldTimestamp]; !hasTS {
			t.Errorf("sortFields[1] = %v, want @timestamp tiebreaker second", sortFields[1])
		}
		if order, orderOK := sortFields[2][esFieldEventID].(map[string]any); !orderOK || order["order"] != sortOrderAsc {
			t.Errorf("last sort field must be event_id asc, got %v", sortFields[2])
		}
	})

	t.Run("suggestions boundary at 64 streams", func(t *testing.T) {
		t.Parallel()
		exactIndices := make([]string, maxExplicitStreamTargets)
		for i := range exactIndices {
			exactIndices[i] = fmt.Sprintf("idx_%03d", i)
		}
		req := new(SearchRequest{
			Query:       "tok_q01",
			Suggestions: true,
		})
		dslExact, err := b.BuildQueryDSL(req, exactIndices, "", nil)
		if err != nil {
			t.Fatalf("BuildQueryDSL failed: %v", err)
		}
		if _, hasSuggest := dslExact["suggest"]; !hasSuggest {
			t.Errorf("expected suggest to be present at exactly %d streams", maxExplicitStreamTargets)
		}

		manyIndices := append(slices.Clone(exactIndices), "idx_064")
		dslOver, err := b.BuildQueryDSL(req, manyIndices, "", nil)
		if err != nil {
			t.Fatalf("BuildQueryDSL failed: %v", err)
		}
		if _, hasSuggest := dslOver["suggest"]; hasSuggest {
			t.Errorf("expected suggest to be omitted when > %d streams, got %v", maxExplicitStreamTargets, dslOver["suggest"])
		}
	})

	t.Run("empty query produces no must block", func(t *testing.T) {
		t.Parallel()
		req := new(SearchRequest{
			Query: "",
		})
		dsl, err := b.BuildQueryDSL(req, []string{"tok_idx_01"}, "", nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		queryMap, ok := dsl["query"].(map[string]any)
		if !ok {
			t.Fatalf("expected map[string]any for query")
		}
		queryBlock, ok := queryMap["bool"].(map[string]any)
		if !ok {
			t.Fatalf("expected map[string]any for bool")
		}
		if _, hasMust := queryBlock["must"]; hasMust {
			t.Errorf("empty query should not have must clause: %v", queryBlock)
		}
	})

	t.Run("prefix query mode sets phrase_prefix", func(t *testing.T) {
		t.Parallel()
		req := new(SearchRequest{
			Query:     "tok_pre",
			QueryMode: queryModePrefix,
		})
		dsl, err := b.BuildQueryDSL(req, []string{"tok_idx_01"}, "", nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		queryMap, ok := dsl["query"].(map[string]any)
		if !ok {
			t.Fatalf("expected map[string]any for query")
		}
		queryBlock, ok := queryMap["bool"].(map[string]any)
		if !ok {
			t.Fatalf("expected map[string]any for bool")
		}
		mustList, ok := queryBlock["must"].([]map[string]any)
		if !ok || len(mustList) == 0 {
			t.Fatalf("expected non-empty []map[string]any for must")
		}
		mustBool, ok := mustList[0]["bool"].(map[string]any)
		if !ok {
			t.Fatalf("expected map[string]any for must[0].bool")
		}
		shouldClauses, ok := mustBool["should"].([]map[string]any)
		if !ok || len(shouldClauses) < 3 {
			t.Fatalf("expected []map[string]any for should")
		}
		multiMatch, ok := shouldClauses[2]["multi_match"].(map[string]any)
		if !ok {
			t.Fatalf("expected map[string]any for multi_match")
		}
		if multiMatch["type"] != multiMatchTypePhrasePrefix {
			t.Errorf("expected type: %s, got %v", multiMatchTypePhrasePrefix, multiMatch)
		}
	})

	t.Run("BuildQueryJSON returns valid JSON", func(t *testing.T) {
		t.Parallel()
		req := new(SearchRequest{
			Query:     "tok_q01",
			Highlight: true,
		})
		jsonBytes, err := b.BuildQueryJSON(req, []string{"tok_idx_01"}, "", nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		var parsed map[string]any
		if err = jsonv2.Unmarshal(jsonBytes, &parsed); err != nil {
			t.Fatalf("invalid json generated: %v", err)
		}
		rawJSON := string(jsonBytes)
		for _, snippet := range [...]string{
			`"fields":["message^1.0","message.raw^2.0","message.ru","message.en"]`,
			`"pre_tags":["<em>"]`,
			`"post_tags":["</em>"]`,
		} {
			if !strings.Contains(rawJSON, snippet) {
				t.Errorf("expected JSON array %s in %s", snippet, rawJSON)
			}
		}
	})

	t.Run("explicit @timestamp ascending sort is preserved without descending prepended", func(t *testing.T) {
		t.Parallel()
		req := new(SearchRequest{
			Query: "tok_q01",
			Sort: []SortField{
				{Field: esFieldTimestamp, Order: sortOrderAsc},
			},
		})
		dsl, err := b.BuildQueryDSL(req, []string{"tok_idx_01"}, "", nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		sortList, ok := dsl["sort"].([]map[string]any)
		if !ok {
			t.Fatalf("expected []map[string]any for sort, got %T", dsl["sort"])
		}
		if len(sortList) != 2 {
			t.Fatalf("expected 2 sort clauses, got %d: %v", len(sortList), sortList)
		}
		tsClause, hasTS := sortList[0][esFieldTimestamp].(map[string]any)
		if !hasTS {
			t.Fatalf("expected first sort clause to be @timestamp, got %v", sortList[0])
		}
		if tsClause["order"] != sortOrderAsc {
			t.Errorf("expected @timestamp order %q, got %q", sortOrderAsc, tsClause["order"])
		}
		tieBreaker, hasTie := sortList[1][esFieldEventID].(map[string]any)
		if !hasTie || tieBreaker["order"] != sortOrderAsc {
			t.Errorf("expected tiebreaker event_id asc, got %v", sortList[1])
		}
	})

	t.Run("field timestamp alias is normalized to @timestamp and preserves order", func(t *testing.T) {
		t.Parallel()
		req := new(SearchRequest{
			Query: "tok_q01",
			Sort: []SortField{
				{Field: apiFieldTimestamp, Order: sortOrderAsc},
			},
		})
		dsl, err := b.BuildQueryDSL(req, []string{"tok_idx_01"}, "", nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		sortList, ok := dsl["sort"].([]map[string]any)
		if !ok {
			t.Fatalf("expected []map[string]any for sort")
		}
		if len(sortList) != 2 {
			t.Fatalf("expected 2 sort clauses, got %d: %v", len(sortList), sortList)
		}
		tsClause, hasTS := sortList[0][esFieldTimestamp].(map[string]any)
		if !hasTS {
			t.Fatalf("expected first sort clause to be normalized @timestamp, got %v", sortList[0])
		}
		if tsClause["order"] != sortOrderAsc {
			t.Errorf("expected @timestamp order %q, got %q", sortOrderAsc, tsClause["order"])
		}
	})

	t.Run("preserves caller primary severity sort before @timestamp and event_id tiebreakers", func(t *testing.T) {
		t.Parallel()
		req := new(SearchRequest{
			Query: "tok_q01",
			Sort: []SortField{
				{Field: esFieldSeverity, Order: sortOrderAsc},
				{Field: apiFieldTimestamp, Order: sortOrderAsc},
			},
		})
		dsl, err := b.BuildQueryDSL(req, []string{"tok_idx_01"}, "", nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		sortList, ok := dsl["sort"].([]map[string]any)
		if !ok {
			t.Fatalf("expected []map[string]any for sort")
		}
		wantOrder := [...]string{esFieldSeverity, esFieldTimestamp, esFieldEventID}
		if len(sortList) != len(wantOrder) {
			t.Fatalf("expected %d sort clauses, got %d: %v", len(wantOrder), len(sortList), sortList)
		}
		for i, field := range wantOrder {
			if _, has := sortList[i][field]; !has {
				t.Errorf("sortList[%d] missing expected field %q: got %v", i, field, sortList[i])
			}
		}
	})

	t.Run("Unicode NFC normalization aligns Cyrillic and Latin query inputs", func(t *testing.T) {
		t.Parallel()
		decomposedCyrillic := "абв\u0438\u0306"
		composedCyrillic := "абвй"
		normalizedCyrillic := NormalizeSearchQuery(decomposedCyrillic)
		if normalizedCyrillic != composedCyrillic {
			t.Errorf("NormalizeSearchQuery(%q) = %q, want %q", decomposedCyrillic, normalizedCyrillic, composedCyrillic)
		}

		if got := NormalizeSearchQuery("\u0438\u0306"); got != "й" {
			t.Errorf("NormalizeSearchQuery(\\u0438\\u0306) = %q, want 'й'", got)
		}

		decomposedYo := "\u0435\u0308абв"
		composedYo := "ёабв"
		if got := NormalizeSearchQuery(decomposedYo); got != composedYo {
			t.Errorf("NormalizeSearchQuery(%q) = %q, want %q", decomposedYo, got, composedYo)
		}

		decomposedLatin := "tok_e\u0301"
		composedLatin := "tok_é"
		normalizedLatin := NormalizeSearchQuery(decomposedLatin)
		if normalizedLatin != composedLatin {
			t.Errorf("NormalizeSearchQuery(%q) = %q, want %q", decomposedLatin, normalizedLatin, composedLatin)
		}

		alreadyNormal := "абвгд_01"
		if got := NormalizeSearchQuery(alreadyNormal); got != alreadyNormal {
			t.Errorf("NormalizeSearchQuery(%q) = %q, want exact identity", alreadyNormal, got)
		}
	})

	t.Run("exact max facets count (10) passes", func(t *testing.T) {
		t.Parallel()
		req := new(SearchRequest{
			Query:  "tok_q01",
			Facets: slices.Repeat([]string{esFieldService}, maxFacetFields),
		})
		if err := b.ValidateBounds(req); err != nil {
			t.Errorf("expected %d facets to pass, got %v", maxFacetFields, err)
		}
	})

	t.Run("custom PITKeepAlive is propagated to DSL pit.keep_alive", func(t *testing.T) {
		t.Parallel()
		customBuilder := NewBuilder(config.SearchLimits{}, testCustomKeepAliveS)
		dsl, err := customBuilder.BuildQueryDSL(new(SearchRequest{Query: "tok_q01"}), []string{"tok_idx_01"}, "tok_pit_02", nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		pit, ok := dsl["pit"].(map[string]any)
		if !ok || pit["keep_alive"] != "45s" {
			t.Errorf("pit = %v, want keep_alive 45s", dsl["pit"])
		}
	})
}
