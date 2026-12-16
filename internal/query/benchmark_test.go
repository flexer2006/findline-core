package query

import (
	"testing"
	"time"

	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
)

const (
	benchHMACKey    = "k_bench_hmac_0123456789abcdef0123456789"
	benchScopeHash  = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	benchSortTSNano = int64(946684800000000000)
	benchExpirySec  = int64(300)
)

func BenchmarkBuildQueryDSL(b *testing.B) {
	builder := NewBuilder(config.Default().SearchLimits)
	benchmarks := [...]struct {
		req     *SearchRequest
		name    string
		indices []string
	}{
		{
			name: "search_with_facets_and_timeline",
			req: new(SearchRequest{
				Query:     "tok_q01 tok_q02 tok_q03",
				QueryMode: queryModeStandard,
				Filters: SearchFilters{
					TimeRange: new(TimeRange{
						From: "2000-01-01T00:00:00Z",
						To:   "2000-01-01T23:59:59Z",
					}),
				},
				Facets:   []string{esFieldService, esFieldEventCode, esFieldSeverity},
				Timeline: new(TimelineSpec{Interval: string(domain.TimelineInterval1h)}),
			}),
			indices: []string{"tok_idx_01", "tok_idx_02", "tok_idx_03", "tok_idx_04", "tok_idx_05"},
		},
	}

	for _, bm := range benchmarks {
		b.Run(bm.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				dsl, err := builder.BuildQueryDSL(bm.req, bm.indices, "tok_pit_01", nil)
				if err != nil {
					b.Fatalf("BuildQueryDSL failed: %v", err)
				}
				_ = dsl
			}
		})
	}
}

func BenchmarkVerifyCursor(b *testing.B) {
	engine, err := NewCursorCodec(benchHMACKey, config.DefaultCursorLifetime)
	if err != nil {
		b.Fatalf("NewCursorCodec failed: %v", err)
	}
	searchAfter := []any{benchSortTSNano, "tok_evt_01"}
	nowUnix := time.Now().Unix()

	token, err := engine.GenerateCursor(new(CursorPayload{
		PITID:       "tok_pit_01",
		SearchAfter: searchAfter,
		SubjectID:   "tok_s01",
		ScopeHash:   benchScopeHash,
		QueryHash:   Fingerprint(new(SearchRequest)),
		CreatedAt:   nowUnix,
		ExpiresAt:   nowUnix + benchExpirySec,
	}))
	if err != nil {
		b.Fatalf("GenerateCursor failed: %v", err)
	}

	benchmarks := [...]struct {
		name, token, subjectID, scopeHash string
	}{
		{
			name:      "verify_valid_cursor",
			token:     token,
			subjectID: "tok_s01",
			scopeHash: benchScopeHash,
		},
	}

	for _, bm := range benchmarks {
		b.Run(bm.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				payload, verifyErr := engine.VerifyCursor(bm.token, bm.subjectID, bm.scopeHash)
				if verifyErr != nil {
					b.Fatalf("VerifyCursor failed: %v", verifyErr)
				}
				_ = payload
			}
		})
	}
}
