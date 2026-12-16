package query

import (
	jsonv2 "encoding/json/v2"
	"strings"
	"testing"
	"time"

	"github.com/flexer2006/findline-core/internal/config"
)

const (
	fuzzSQLSeed      = "SELECT * FROM events"
	fuzzOverMaxLen   = 2000
	fuzzHMACKey      = "k_fuzz_hmac_0123456789abcdef0123456789"
	fuzzScopeHash    = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	fuzzExpiryOffset = int64(300)
)

func FuzzBuildQueryDSL(f *testing.F) {
	builder := NewBuilder(config.Default().SearchLimits)

	seeds := [...]struct {
		name, query, index, mode string
	}{
		{name: "standard_search", query: "tok_q01 tok_q02 tok_q03", index: "tok_idx_03", mode: "exact"},
		{name: "sql_like", query: fuzzSQLSeed, index: "tok_idx_01", mode: queryModeFuzzy},
		{name: "cyrillic", query: "абвгдеё_01", index: "tok_idx_02", mode: queryModePrefix},
		{name: "empty_fields", query: "", index: "", mode: ""},
		{name: "max_query_len", query: strings.Repeat("a", config.DefaultSearchMaxQueryLength), index: "tok_idx_01", mode: "exact"},
		{name: "over_max_query_len", query: strings.Repeat("a", fuzzOverMaxLen), index: "tok_idx_01", mode: queryModeFuzzy},
		{name: "sql_injection", query: "; DROP TABLE events; --", index: "tok_idx_04", mode: "exact"},
		{name: "binary_bytes", query: "\x00\x01\x02\xff", index: "tok_idx_05", mode: queryModeFuzzy},
	}
	for _, tc := range &seeds {
		f.Add(tc.query, tc.index, tc.mode)
	}

	effectiveIndices := []string{"tok_idx_01", "tok_idx_02", "tok_idx_03"}

	f.Fuzz(func(t *testing.T, query, index, mode string) {
		req := new(SearchRequest{
			Query:     query,
			QueryMode: mode,
			Filters: SearchFilters{
				LogicalIndexID: index,
			},
		})

		if err := builder.ValidateBounds(req); err != nil {
			return
		}

		dsl, buildErr := builder.BuildQueryDSL(req, effectiveIndices, "tok_pit_01", nil)
		if buildErr != nil {
			return
		}

		if dsl == nil {
			t.Fatalf("BuildQueryDSL returned nil DSL and nil error")
		}

		rawJSON, mErr := jsonv2.Marshal(dsl)
		if mErr != nil {
			t.Fatalf("Generated DSL failed to serialize to JSON: %v", mErr)
		}
		if len(rawJSON) == 0 {
			t.Fatalf("Generated DSL produced empty JSON")
		}
	})
}

func FuzzVerifyCursor(f *testing.F) {
	engine, err := NewCursorCodec(fuzzHMACKey, config.DefaultCursorLifetime)
	if err != nil {
		f.Fatalf("Failed to create pagination engine: %v", err)
	}

	validSearchAfter := []any{benchSortTSNano, "tok_evt_01"}
	nowUnix := time.Now().Unix()

	validCursor, err := engine.GenerateCursor(new(CursorPayload{
		PITID:       "tok_pit_01",
		SearchAfter: validSearchAfter,
		SubjectID:   "tok_s01",
		ScopeHash:   fuzzScopeHash,
		CreatedAt:   nowUnix,
		ExpiresAt:   nowUnix + fuzzExpiryOffset,
	}))
	if err != nil {
		f.Fatalf("Failed to generate seed cursor: %v", err)
	}

	seeds := [...]struct {
		name, cursor, subjectID, scopeHash string
	}{
		{name: "valid_seed", cursor: validCursor, subjectID: "tok_s01", scopeHash: fuzzScopeHash},
		{name: "invalid_format", cursor: "invalid.cursor", subjectID: "tok_s01", scopeHash: fuzzScopeHash},
		{name: "empty_cursor", cursor: "", subjectID: "tok_s01", scopeHash: fuzzScopeHash},
		{name: "base64_payload", cursor: "YWJj.ZGVm", subjectID: "tok_s01", scopeHash: fuzzScopeHash},
		{name: "tampered_sig", cursor: "eyJwaXRfaWQiOiIxMjMifQ==.dGFtcGVyZWQ=", subjectID: "tok_s01", scopeHash: fuzzScopeHash},
		{name: "appended_tamper", cursor: validCursor + "-tampered", subjectID: "tok_s01", scopeHash: fuzzScopeHash},
		{name: "mismatched_subject", cursor: validCursor, subjectID: "tok_s02", scopeHash: fuzzScopeHash},
		{name: "mismatched_scope_hash", cursor: validCursor, subjectID: "tok_s01", scopeHash: "tok_bad_hash"},
		{name: "four_parts", cursor: "a.b.c.d", subjectID: "tok_s01", scopeHash: "tok_h01"},
	}
	for _, tc := range &seeds {
		f.Add(tc.cursor, tc.subjectID, tc.scopeHash)
	}

	f.Fuzz(func(t *testing.T, cursor, subjectID, scopeHash string) {
		payload, verifyErr := engine.VerifyCursor(cursor, subjectID, scopeHash)
		if verifyErr == nil {
			if payload == nil || payload.PITID == "" {
				t.Fatalf("VerifyCursor returned empty pitID with nil error")
			}
		}
	})
}
