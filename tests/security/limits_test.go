package security_test

import (
	jsonv2 "encoding/json/v2"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"uuid"

	"github.com/flexer2006/findline-core/internal/auth"
	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/ingest"
	"github.com/flexer2006/findline-core/internal/platform"
	"github.com/flexer2006/findline-core/internal/query"
	"github.com/flexer2006/findline-core/tests/e2e/harness"
)

const (
	synthCyrillicFuzzyTerm = "абвгдеё"
	wantFuzzyAuto          = "AUTO:4,7"
	wantFuzzyPrefixLen     = 2
	wantFuzzyMaxExpansions = 50
	oversizedPayloadExtra  = 1 << 20
)

func TestAdversarial_ATK012_QueryBoundsAndLengthDoS(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)

	req := query.SearchRequest{
		Query: strings.Repeat("x", config.DefaultSearchMaxQueryLength+1),
	}
	resp, err := server.Client().Post(
		t.Context(),
		harness.RouteSearchV1,
		req,
		map[string]string{auth.DefaultSubjectHeader: harness.SubTok01},
	)
	errResp := harness.MustDecode[query.ErrorResponse](t, resp, err, http.StatusBadRequest)

	if errResp.Code != domain.CodeInvalidQuery {
		t.Errorf("ATK-012: error code = %q, want %q", errResp.Code, domain.CodeInvalidQuery)
	}
	if calls := server.ES().SearchCalls(); calls != 0 {
		t.Errorf("ATK-012: violation! %d queries dispatched to ES on oversized query", calls)
	}
}

func TestAdversarial_ATK013_SchemaMappingExplosion(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)

	payload := fmt.Sprintf(`{
		"event_id": %q,
		"timestamp": %q,
		"logical_index_id": %q,
		"tenant_id": %q,
		"service": %q,
		"severity": %q,
		"event_code": %q,
		"message": "synth_msg_01",
		"payload": {"k_ip": %q},
		"host": %q,
		"trace_id": %q,
		"rogue_undeclared_property": "tok_rogue_01"
	}`,
		harness.SynthUUID01, harness.SynthEpochTS, harness.IdxTok01, harness.TenantTok01,
		harness.SvcTok01, string(domain.SeverityInfo), harness.EvtCodeX01,
		harness.SynthIP01, harness.SynthHost01, harness.SynthTrace01,
	)

	resp, err := server.Client().Post(
		t.Context(),
		harness.RouteEventsV1,
		payload,
		map[string]string{auth.DefaultSubjectHeader: harness.SubPipeline},
	)
	errResp := harness.MustDecode[ingest.ErrorResponse](t, resp, err, http.StatusBadRequest)

	if errResp.Error != domain.CodeSchemaValidation {
		t.Errorf("ATK-013: error code = %q, want %q", errResp.Error, domain.CodeSchemaValidation)
	}
	if calls := server.ES().BulkCalls(); calls != 0 {
		t.Errorf("ATK-013: violation! %d bulk calls dispatched to ES on undeclared property", calls)
	}

	mappingPath := filepath.Join("..", "..", "deploy", "elasticsearch", "component_template_mappings.json")
	mappingBytes, err := os.ReadFile(mappingPath)
	if err != nil {
		t.Fatalf("ATK-013: failed to read component_template_mappings.json: %v", err)
	}
	var mappingJSON map[string]any
	if uErr := jsonv2.Unmarshal(mappingBytes, &mappingJSON); uErr != nil {
		t.Fatalf("ATK-013: failed to parse mappings JSON: %v", uErr)
	}
	templateObj, ok := mappingJSON["template"].(map[string]any)
	if !ok {
		t.Fatal("ATK-013: template missing in component_template_mappings.json")
	}
	mappingsObj, ok := templateObj["mappings"].(map[string]any)
	if !ok {
		t.Fatal("ATK-013: mappings missing in template")
	}
	if mappingsObj["dynamic"] != "strict" {
		t.Errorf("ATK-013: dynamic = %v, want %q", mappingsObj["dynamic"], "strict")
	}
	routingObj, ok := mappingsObj["_routing"].(map[string]any)
	if !ok || routingObj["required"] != true {
		t.Errorf("ATK-013: _routing.required = %v, want true", routingObj)
	}
}

func TestAdversarial_ATK014_OversizedBatchPayloadDoS(t *testing.T) {
	t.Parallel()

	t.Run("batch count exceeding max items rejected with 413", func(t *testing.T) {
		t.Parallel()
		server := harness.NewServer(t)

		overItemLimit := config.DefaultIngestMaxBatchItems + 1
		lines := make([]string, 0, overItemLimit)
		for range overItemLimit {
			lines = append(lines, harness.MakeEventJSON(
				uuid.New().String(), harness.IdxTok01, harness.TenantTok01, harness.SvcTok01,
				string(domain.SeverityInfo), harness.EvtCodeX01, "synth_dos_01",
			))
		}

		resp, err := server.Client().Post(
			t.Context(),
			harness.RouteBatchV1,
			harness.BuildNDJSON(lines...),
			map[string]string{
				platform.HeaderContentType: platform.MediaTypeXNDJSON,
				auth.DefaultSubjectHeader:  harness.SubPipeline,
			},
		)
		errResp := harness.MustDecode[ingest.ErrorResponse](t, resp, err, http.StatusRequestEntityTooLarge)
		if errResp.Error != ingest.CodeBatchCountExceeded && errResp.Error != ingest.CodeBatchSizeLimitExceeded {
			t.Errorf("ATK-014: error code = %q, want %q or %q",
				errResp.Error, ingest.CodeBatchCountExceeded, ingest.CodeBatchSizeLimitExceeded)
		}
		if calls := server.ES().BulkCalls(); calls != 0 {
			t.Errorf("ATK-014: violation! %d bulk calls dispatched on oversized batch count", calls)
		}
	})

	t.Run("payload size exceeding max bytes rejected with 413", func(t *testing.T) {
		t.Parallel()
		server := harness.NewServer(t)

		largeBody := strings.Repeat("A", int(config.DefaultIngestMaxBatchBytes+oversizedPayloadExtra))
		resp, err := server.Client().Post(
			t.Context(),
			harness.RouteEventsV1,
			largeBody,
			map[string]string{auth.DefaultSubjectHeader: harness.SubPipeline},
		)
		harness.MustStatus(t, resp, err, http.StatusRequestEntityTooLarge)
		if calls := server.ES().BulkCalls(); calls != 0 {
			t.Errorf("ATK-014: violation! %d bulk calls dispatched on oversized payload", calls)
		}
	})
}

func TestAdversarial_ATK015_BoundedFuzzyExpansions(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)

	req := query.SearchRequest{
		Query:     synthCyrillicFuzzyTerm,
		QueryMode: harness.QueryModeFuzzy,
	}
	resp, err := server.Client().Post(
		t.Context(),
		harness.RouteSearchV1,
		req,
		map[string]string{auth.DefaultSubjectHeader: harness.SubTok01},
	)
	harness.MustStatus(t, resp, err, http.StatusOK)

	mm := harness.MustDSLFuzzyMultiMatch(t, server.ES().LastDSL())
	if mm["fuzziness"] != wantFuzzyAuto {
		t.Errorf("ATK-015: fuzziness = %v, want %q", mm["fuzziness"], wantFuzzyAuto)
	}
	if mm["prefix_length"] != float64(wantFuzzyPrefixLen) && mm["prefix_length"] != wantFuzzyPrefixLen {
		t.Errorf("ATK-015: prefix_length = %v, want %d", mm["prefix_length"], wantFuzzyPrefixLen)
	}
	if mm["max_expansions"] != float64(wantFuzzyMaxExpansions) && mm["max_expansions"] != wantFuzzyMaxExpansions {
		t.Errorf("ATK-015: max_expansions = %v, want %d", mm["max_expansions"], wantFuzzyMaxExpansions)
	}
}

func TestAdversarial_CODE004_SortAndTimeZoneValidation(t *testing.T) {
	t.Parallel()

	t.Run("valid severity sort preserves priority and tiebreakers", func(t *testing.T) {
		t.Parallel()
		server := harness.NewServer(t)
		harness.MustSeedBatch(t, server,
			harness.MakeEventAtJSON(uuid.New().String(), "2000-01-01T00:01:00Z", harness.IdxTok01, harness.TenantTok01, harness.SvcTok01, string(domain.SeverityWarn), harness.EvtCodeX01, "synth_sort"),
			harness.MakeEventAtJSON(uuid.New().String(), "2000-01-01T00:02:00Z", harness.IdxTok01, harness.TenantTok01, harness.SvcTok01, string(domain.SeverityError), harness.EvtCodeX01, "synth_sort"),
		)

		req := query.SearchRequest{
			Query: harness.QueryWildcard,
			Sort:  []query.SortField{{Field: "severity", Order: "asc"}},
		}
		resp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, req)
		res := harness.MustDecode[query.SearchResponse](t, resp, err, http.StatusOK)
		if len(res.Hits) != 2 {
			t.Fatalf("hits = %d, want 2", len(res.Hits))
		}
		if res.Hits[0].Severity != string(domain.SeverityError) {
			t.Errorf("first hit severity = %q, want ERROR (asc before WARN)", res.Hits[0].Severity)
		}

		dsl := server.ES().LastDSL()
		sortList, ok := dsl["sort"].([]any)
		if !ok || len(sortList) != 3 {
			t.Fatalf("expected 3 sort clauses (severity, @timestamp, event_id), got %v", dsl["sort"])
		}
	})

	t.Run("invalid sort specs rejected with 400", func(t *testing.T) {
		t.Parallel()
		cases := [...]struct {
			name string
			sort []query.SortField
		}{
			{name: "disallowed field message", sort: []query.SortField{{Field: "message", Order: "asc"}}},
			{name: "disallowed order", sort: []query.SortField{{Field: "severity", Order: "sideways"}}},
			{
				name: "too many sort fields",
				sort: []query.SortField{
					{Field: "severity", Order: "asc"},
					{Field: "timestamp", Order: "desc"},
					{Field: "severity", Order: "desc"},
					{Field: "timestamp", Order: "asc"},
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				server := harness.NewServer(t)
				resp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, query.SearchRequest{
					Query: harness.QueryWildcard,
					Sort:  tc.sort,
				})
				errResp := harness.MustDecode[query.ErrorResponse](t, resp, err, http.StatusBadRequest)
				if errResp.Code != domain.CodeInvalidQuery {
					t.Errorf("code = %q, want %q", errResp.Code, domain.CodeInvalidQuery)
				}
				if calls := server.ES().SearchCalls(); calls != 0 {
					t.Errorf("ES called %d times on invalid sort", calls)
				}
			})
		}
	})

	t.Run("timeline time_zone validation accepts valid IANA and rejects invalid", func(t *testing.T) {
		t.Parallel()
		server := harness.NewServer(t)
		tr := new(query.TimeRange{From: "2000-01-01T00:00:00Z", To: "2000-01-01T02:00:00Z"})

		validResp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, query.SearchRequest{
			Query:    harness.QueryWildcard,
			Filters:  query.SearchFilters{TimeRange: tr},
			Timeline: new(query.TimelineSpec{Interval: string(domain.TimelineInterval1h), TimeZone: "Europe/Moscow"}),
		})
		harness.MustStatus(t, validResp, err, http.StatusOK)

		callsBefore := server.ES().SearchCalls()
		invalidResp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, query.SearchRequest{
			Query:    harness.QueryWildcard,
			Filters:  query.SearchFilters{TimeRange: tr},
			Timeline: new(query.TimelineSpec{Interval: string(domain.TimelineInterval1h), TimeZone: "Mars/Olympus"}),
		})
		errResp := harness.MustDecode[query.ErrorResponse](t, invalidResp, err, http.StatusBadRequest)
		if errResp.Code != domain.CodeInvalidQuery {
			t.Errorf("code = %q, want %q", errResp.Code, domain.CodeInvalidQuery)
		}
		if server.ES().SearchCalls() != callsBefore {
			t.Error("ES called on invalid timeline time_zone")
		}
	})
}
