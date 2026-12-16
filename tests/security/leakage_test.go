package security_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"uuid"

	"github.com/flexer2006/findline-core/internal/auth"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/query"
	"github.com/flexer2006/findline-core/tests/e2e/harness"
)

func TestAdversarial_ResponseSurfaceIsolation(t *testing.T) {
	t.Parallel()

	const (
		authorizedHour   = "2000-01-01T00:00:00Z"
		unauthorizedHour = "2000-01-01T02:00:00Z"
		authorizedMsg    = "synth_pub_tok_01"
		unauthorizedMsg  = "synth_cov_tok_99"
	)

	newIsolatedServer := func(t *testing.T) *harness.Server {
		t.Helper()
		server := harness.NewServer(t, harness.WithoutDefaultSeeding())
		server.PG().AddTenant(harness.TenantTok01)
		server.PG().AddPipelineSubject(harness.SubPipeline)
		server.PG().AddLogicalIndex(harness.IdxTok01, harness.TenantTok01)
		server.PG().AddLogicalIndex(harness.IdxTok02, harness.TenantTok01)
		server.PG().AddGrant(harness.SubTok01, harness.IdxTok01)

		harness.MustSeedBatch(t, server,
			harness.MakeEventAtJSON(uuid.New().String(), "2000-01-01T00:10:00Z", harness.IdxTok01, harness.TenantTok01, harness.SvcTok01, string(domain.SeverityInfo), harness.EvtCodeX01, authorizedMsg),
			harness.MakeEventAtJSON(uuid.New().String(), "2000-01-01T00:20:00Z", harness.IdxTok01, harness.TenantTok01, harness.SvcTok01, string(domain.SeverityInfo), harness.EvtCodeX01, authorizedMsg),
			harness.MakeEventAtJSON(uuid.New().String(), "2000-01-01T02:10:00Z", harness.IdxTok02, harness.TenantTok01, harness.SvcTok02, string(domain.SeverityWarn), harness.EvtCodeX02, unauthorizedMsg),
			harness.MakeEventAtJSON(uuid.New().String(), "2000-01-01T02:20:00Z", harness.IdxTok02, harness.TenantTok01, harness.SvcTok02, string(domain.SeverityWarn), harness.EvtCodeX02, unauthorizedMsg),
			harness.MakeEventAtJSON(uuid.New().String(), "2000-01-01T02:30:00Z", harness.IdxTok02, harness.TenantTok01, harness.SvcTok02, string(domain.SeverityWarn), harness.EvtCodeX02, unauthorizedMsg),
		)

		server.ES().SetSearchInterceptor(func(_ context.Context, dsl map[string]any) error {
			if err := harness.AssertDSLFilterIndices(dsl, harness.IdxTok01, harness.IdxTok02); err != nil {
				return err
			}
			if dsl["track_total_hits"] != true {
				return errors.New("INV-SEARCH-001 violation: track_total_hits must be true")
			}
			if aggs, ok := dsl["aggs"].(map[string]any); ok {
				for aggName, rawAgg := range aggs {
					aggDef, isMap := rawAgg.(map[string]any)
					if !isMap {
						continue
					}
					if _, isGlobal := aggDef["global"]; isGlobal {
						return fmt.Errorf("INV-AUTH-005 violation: aggregation %s uses banned global", aggName)
					}
				}
			}
			return nil
		})
		return server
	}

	tests := [...]struct {
		verify func(t *testing.T, res query.SearchResponse)
		name   string
		req    query.SearchRequest
	}{
		{
			name: "ATK004_FacetAggregationSideChannelLeakage",
			req: query.SearchRequest{
				Query:  harness.QueryWildcard,
				Facets: []string{"service", "event_code"},
			},
			verify: func(t *testing.T, res query.SearchResponse) {
				t.Helper()
				if len(res.Facets["service"]) != 1 || res.Facets["service"][0].Key != harness.SvcTok01 || res.Facets["service"][0].Count != 2 {
					t.Errorf("ATK-004: unexpected service facets: %+v", res.Facets["service"])
				}
				for _, b := range res.Facets["service"] {
					if b.Key == harness.SvcTok02 {
						t.Errorf("ATK-004: leaked unauthorized service facet bucket %q", b.Key)
					}
				}
				for _, b := range res.Facets["event_code"] {
					if b.Key == harness.EvtCodeX02 {
						t.Errorf("ATK-004: leaked unauthorized event_code facet bucket %q", b.Key)
					}
				}
			},
		},
		{
			name: "ATK005_TimelineAggregationLeakage",
			req: query.SearchRequest{
				Query: harness.QueryWildcard,
				Filters: query.SearchFilters{
					TimeRange: new(query.TimeRange{
						From: "2000-01-01T00:00:00Z",
						To:   "2000-01-01T03:00:00Z",
					}),
				},
				Timeline: new(query.TimelineSpec{Interval: string(domain.TimelineInterval1h)}),
			},
			verify: func(t *testing.T, res query.SearchResponse) {
				t.Helper()
				if len(res.Timeline) != 1 || res.Timeline[0].Timestamp != authorizedHour || res.Timeline[0].Count != 2 {
					t.Errorf("ATK-005: unexpected timeline buckets: %+v", res.Timeline)
				}
				for _, bucket := range res.Timeline {
					if bucket.Timestamp == unauthorizedHour && bucket.Count > 0 {
						t.Errorf("ATK-005: timeline leaked unauthorized bucket count %d", bucket.Count)
					}
				}
			},
		},
		{
			name: "ATK006_HighlightSnippetLeakage",
			req: query.SearchRequest{
				Query:     unauthorizedMsg,
				Highlight: true,
			},
			verify: func(t *testing.T, res query.SearchResponse) {
				t.Helper()
				if res.Total.Value != 0 || len(res.Hits) != 0 {
					t.Errorf("ATK-006: expected 0 hits for unauthorized query term, got total=%d hits=%d", res.Total.Value, len(res.Hits))
				}
				for _, hit := range res.Hits {
					for field, frags := range hit.Highlights {
						for _, frag := range frags {
							if strings.Contains(frag, unauthorizedMsg) {
								t.Errorf("ATK-006: unauthorized highlight leaked in %s: %s", field, frag)
							}
						}
					}
				}
			},
		},
		{
			name: "ATK016_TotalHitCountNonDisclosure",
			req: query.SearchRequest{
				Query: harness.QueryWildcard,
			},
			verify: func(t *testing.T, res query.SearchResponse) {
				t.Helper()
				if res.Total.Value != 2 {
					t.Errorf("ATK-016: total hits = %d, want 2 (unauthorized events must not affect total)", res.Total.Value)
				}
				if res.Total.Relation != "eq" {
					t.Errorf("ATK-016: total relation = %q, want %q", res.Total.Relation, "eq")
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := newIsolatedServer(t)

			resp, err := server.Client().Post(
				t.Context(),
				harness.RouteSearchV1,
				tc.req,
				map[string]string{auth.DefaultSubjectHeader: harness.SubTok01},
			)
			searchResp := harness.MustDecode[query.SearchResponse](t, resp, err, http.StatusOK)
			tc.verify(t, searchResp)
		})
	}
}

func TestAdversarial_FUNC001_SuggestionsCrossTenantIsolation(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)

	const (
		authWord   = "synth_auth_payment_error"
		unauthT01  = "synth_secret_idx02_token"
		unauthT02  = "synth_secret_idx04_tenant02"
		typoNeedle = "synth_auth_payment_erro"
	)

	harness.MustSeedBatch(t, server,
		harness.MakeEventJSON(uuid.New().String(), harness.IdxTok01, harness.TenantTok01, harness.SvcTok01, string(domain.SeverityInfo), harness.EvtCodeX01, authWord),
		harness.MakeEventJSON(uuid.New().String(), harness.IdxTok02, harness.TenantTok01, harness.SvcTok02, string(domain.SeverityWarn), harness.EvtCodeX02, unauthT01),
		harness.MakeEventJSON(uuid.New().String(), harness.IdxTok04, harness.TenantTok02, harness.SvcTok03, string(domain.SeverityError), harness.EvtCodeX03, unauthT02),
	)

	req := query.SearchRequest{
		Query:       typoNeedle,
		Suggestions: true,
		Filters:     query.SearchFilters{LogicalIndexID: harness.IdxTok01},
	}
	resp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, req)
	res := harness.MustDecode[query.SearchResponse](t, resp, err, http.StatusOK)

	wantTargets := []string{domain.EventIndexPrefix + harness.IdxTok01}
	if gotTargets := server.ES().LastTargetIndices(); !slices.Equal(gotTargets, wantTargets) {
		t.Errorf("FUNC-001: LastTargetIndices = %v, want %v", gotTargets, wantTargets)
	}

	var sawAuth bool
	for _, s := range res.Suggestions {
		if s.SuggestedTerm == authWord {
			sawAuth = true
		}
		if s.SuggestedTerm == unauthT01 || s.SuggestedTerm == unauthT02 || strings.Contains(s.SuggestedTerm, "_decoy") {
			t.Errorf("FUNC-001/ATK-006 violation: leaked unauthorized or unpruned suggestion %q", s.SuggestedTerm)
		}
	}
	if !sawAuth {
		t.Errorf("expected authorized suggestion %q in %+v", authWord, res.Suggestions)
	}
}

func TestAdversarial_ARCH007_PartialShardFailure(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)
	harness.MustSeedSequencedEvents(t, server, 2, harness.EvtCodeX01, "synth_shard")

	server.ES().SetShardFailure(1)
	resp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, query.SearchRequest{Query: harness.QueryWildcard})
	res := harness.MustDecode[query.SearchResponse](t, resp, err, http.StatusOK)

	if !res.IsPartial {
		t.Error("ARCH-007: expected IsPartial == true when _shards.failed > 0")
	}
	if res.ShardStatus == nil {
		t.Fatal("ARCH-007: expected non-nil ShardStatus")
	}
	if res.ShardStatus.Failed != 1 || res.ShardStatus.Successful != 1 || res.ShardStatus.Total != 2 {
		t.Errorf("ARCH-007: unexpected ShardStatus = %+v", *res.ShardStatus)
	}
}
