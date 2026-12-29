package query

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"testing/cryptotest"
	"time"

	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
)

const (
	testValidHMACKey     = "k_valid_hmac_0123456789abcdef0123456789"
	testCryptoRandSeed   = uint64(0x4D4F4445524E495A)
	testExpiredBackSec   = int64(600)
	testExpiredOffsetSec = int64(10)
)

func TestNewCursorCodec_FailClosedSecrets(t *testing.T) {
	t.Parallel()
	tests := [...]struct {
		name, input string
		wantErr     bool
	}{
		{name: "empty key fails", input: "", wantErr: true},
		{name: "whitespace key fails", input: "                                    ", wantErr: true},
		{name: "short key fails", input: "tok_short_key", wantErr: true},
		{name: "low entropy key fails", input: strings.Repeat("ab", 20), wantErr: true},
		{name: "default-insecure placeholder fails", input: "default-insecure" + "-cursor-key-1234567890", wantErr: true},
		{name: "change-in-prod placeholder fails", input: "findline-cursor-key-0123456789-" + "change-in-prod", wantErr: true},
		{name: "valid high-entropy key succeeds", input: testValidHMACKey, wantErr: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			engine, err := NewCursorCodec(tc.input, config.DefaultCursorLifetime)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for input %q, got nil", tc.input)
				}
				if engine != nil {
					t.Fatalf("expected nil engine on error, got %+v", engine)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if engine == nil {
				t.Fatal("expected non-nil engine")
			}
		})
	}
}

func TestCursorCodec_LifecycleAnd4StageVerification(t *testing.T) {
	cryptotest.SetGlobalRandom(t, testCryptoRandSeed)
	engine, initErr := NewCursorCodec(testValidHMACKey, config.DefaultCursorLifetime)
	if initErr != nil {
		t.Fatalf("NewCursorCodec failed: %v", initErr)
	}

	subjectID := "tok_s01"
	scopeHash := "tok_hash_0123456789abcdef"
	pitID := "tok_pit_01"
	searchAfter := []any{testSortTSMillis, "tok_evt_01"}

	t.Run("happy path generation and verification", func(t *testing.T) {
		payload := new(CursorPayload{
			PITID:       pitID,
			SearchAfter: searchAfter,
			SubjectID:   subjectID,
			ScopeHash:   scopeHash,
		})

		token, err := engine.GenerateCursor(payload)
		if err != nil {
			t.Fatalf("failed to generate cursor: %v", err)
		}

		verified, err := engine.VerifyCursor(token, subjectID, scopeHash)
		if err != nil {
			t.Fatalf("unexpected verification error: %v", err)
		}
		if verified.PITID != pitID {
			t.Errorf("PITID = %q, want %q", verified.PITID, pitID)
		}
		if verified.SubjectID != subjectID {
			t.Errorf("SubjectID = %q, want %q", verified.SubjectID, subjectID)
		}
		if verified.ScopeHash != scopeHash {
			t.Errorf("ScopeHash = %q, want %q", verified.ScopeHash, scopeHash)
		}
	})

	t.Run("Stage 1: tampered signature or payload returns ErrCursorInvalid", func(t *testing.T) {
		payload := new(CursorPayload{
			PITID:       pitID,
			SearchAfter: searchAfter,
			SubjectID:   subjectID,
			ScopeHash:   scopeHash,
		})
		token, err := engine.GenerateCursor(payload)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		p0, p1, _ := strings.Cut(token, cursorTokenSeparator)

		tamperTests := [...]struct {
			name, tokenToTest string
		}{
			{name: "tampered payload token", tokenToTest: p0 + "A." + p1},
			{name: "tampered signature token", tokenToTest: p0 + "." + p1 + "B"},
			{name: "empty token", tokenToTest: ""},
			{name: "missing dot token", tokenToTest: "nodot"},
			{name: "too many segments token", tokenToTest: "one.two.three"},
		}

		for _, tc := range tamperTests {
			t.Run(tc.name, func(t *testing.T) {
				_, vErr := engine.VerifyCursor(tc.tokenToTest, subjectID, scopeHash)
				if !errors.Is(vErr, domain.ErrCursorInvalid) {
					t.Errorf("expected ErrCursorInvalid on %s, got %v", tc.name, vErr)
				}
			})
		}
	})

	t.Run("Stage 2: expired cursor returns ErrCursorExpired", func(t *testing.T) {
		nowUnix := time.Now().Unix()
		payload := new(CursorPayload{
			PITID:       pitID,
			SearchAfter: searchAfter,
			SubjectID:   subjectID,
			ScopeHash:   scopeHash,
			CreatedAt:   nowUnix - testExpiredBackSec,
			ExpiresAt:   nowUnix - testExpiredOffsetSec,
		})
		token, err := engine.GenerateCursor(payload)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		_, err = engine.VerifyCursor(token, subjectID, scopeHash)
		if !errors.Is(err, domain.ErrCursorExpired) {
			t.Errorf("expected ErrCursorExpired, got %v", err)
		}

		if _, err = engine.verifyCursorAt(token, subjectID, scopeHash, payload.ExpiresAt); err != nil {
			t.Errorf("cursor at exact ExpiresAt must be valid, got %v", err)
		}
		if _, err = engine.verifyCursorAt(token, subjectID, scopeHash, payload.ExpiresAt+1); !errors.Is(err, domain.ErrCursorExpired) {
			t.Errorf("cursor at ExpiresAt+1 must return ErrCursorExpired, got %v", err)
		}
	})

	t.Run("Stage 3: cross-user replay returns ErrCrossUserCursorReplay", func(t *testing.T) {
		payload := new(CursorPayload{
			PITID:       pitID,
			SearchAfter: searchAfter,
			SubjectID:   subjectID,
			ScopeHash:   scopeHash,
		})
		token, err := engine.GenerateCursor(payload)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		_, err = engine.VerifyCursor(token, "tok_s02", scopeHash)
		if !errors.Is(err, domain.ErrCrossUserCursorReplay) {
			t.Errorf("expected ErrCrossUserCursorReplay, got %v", err)
		}

		emptySubjToken, gErr := engine.GenerateCursor(new(CursorPayload{
			PITID:     pitID,
			SubjectID: "",
			ScopeHash: scopeHash,
		}))
		if gErr != nil {
			t.Fatalf("unexpected error: %v", gErr)
		}
		if _, err = engine.VerifyCursor(emptySubjToken, "", scopeHash); !errors.Is(err, domain.ErrCrossUserCursorReplay) {
			t.Errorf("empty subject must return ErrCrossUserCursorReplay, got %v", err)
		}
	})

	t.Run("Stage 4: scope hash mismatch returns ErrAuthRevokedMidSession", func(t *testing.T) {
		payload := new(CursorPayload{
			PITID:       pitID,
			SearchAfter: searchAfter,
			SubjectID:   subjectID,
			ScopeHash:   "tok_hash_old",
		})
		token, err := engine.GenerateCursor(payload)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		_, err = engine.VerifyCursor(token, subjectID, "tok_hash_new")
		if !errors.Is(err, domain.ErrAuthRevokedMidSession) {
			t.Errorf("expected ErrAuthRevokedMidSession, got %v", err)
		}
	})

	t.Run("Stage 5: query fingerprint mismatch returns ErrCursorInvalid", func(t *testing.T) {
		qHashOriginal := Fingerprint(new(SearchRequest{Query: "tok_q01"}))
		payload := new(CursorPayload{
			PITID:       pitID,
			SearchAfter: searchAfter,
			SubjectID:   subjectID,
			ScopeHash:   scopeHash,
			QueryHash:   qHashOriginal,
		})
		token, err := engine.GenerateCursor(payload)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if _, err = engine.VerifyCursor(token, subjectID, scopeHash, qHashOriginal); err != nil {
			t.Fatalf("VerifyCursor with matching query hash failed: %v", err)
		}

		qHashTampered := Fingerprint(new(SearchRequest{Query: "tok_q02"}))
		_, err = engine.VerifyCursor(token, subjectID, scopeHash, qHashTampered)
		if !errors.Is(err, domain.ErrCursorInvalid) {
			t.Errorf("expected ErrCursorInvalid for tampered query hash, got %v", err)
		}
	})

	t.Run("strict JSON decoding rejects unknown members and duplicate keys", func(t *testing.T) {
		signRaw := func(rawJSON []byte) string {
			var sigBuf [sha256.Size]byte
			sig := engine.computeHMAC(&sigBuf, rawJSON)
			return base64.RawURLEncoding.EncodeToString(rawJSON) + cursorTokenSeparator + base64.RawURLEncoding.EncodeToString(sig)
		}

		badUnknown := signRaw([]byte(`{"pit_id":"tok_pit","subject_id":"tok_s01","scope_hash":"h","created_at":1,"expires_at":4102444800,"extra":"x"}`))
		if _, err := engine.VerifyCursor(badUnknown, "tok_s01", "h"); !errors.Is(err, domain.ErrCursorInvalid) {
			t.Errorf("expected ErrCursorInvalid on unknown field, got %v", err)
		}

		badDup := signRaw([]byte(`{"pit_id":"tok_pit","pit_id":"tok_pit2","subject_id":"tok_s01","scope_hash":"h","created_at":1,"expires_at":4102444800}`))
		if _, err := engine.VerifyCursor(badDup, "tok_s01", "h"); !errors.Is(err, domain.ErrCursorInvalid) {
			t.Errorf("expected ErrCursorInvalid on duplicate key, got %v", err)
		}
	})

	t.Run("VerifyCursorForClose enforces signature, expiry, ownership, and non-empty pit_id", func(t *testing.T) {
		payload := new(CursorPayload{
			PITID:     "tok_pit_signed",
			SubjectID: subjectID,
			ScopeHash: scopeHash,
		})
		token, err := engine.GenerateCursor(payload)
		if err != nil {
			t.Fatalf("GenerateCursor failed: %v", err)
		}
		extracted, err := engine.VerifyCursorForClose(token, subjectID)
		if err != nil || extracted != "tok_pit_signed" {
			t.Errorf("expected tok_pit_signed, got %q (err: %v)", extracted, err)
		}

		if _, err = engine.VerifyCursorForClose(token, "tok_other_subject"); !errors.Is(err, domain.ErrCrossUserCursorReplay) {
			t.Errorf("expected ErrCrossUserCursorReplay, got %v", err)
		}
		if _, err = engine.VerifyCursorForClose("tok_pit_plain", subjectID); !errors.Is(err, domain.ErrCursorInvalid) {
			t.Errorf("expected ErrCursorInvalid for non-2-part token, got %v", err)
		}
		p0, _, _ := strings.Cut(token, cursorTokenSeparator)
		if _, err = engine.VerifyCursorForClose(p0+".invalidSig", subjectID); !errors.Is(err, domain.ErrCursorInvalid) {
			t.Errorf("expected ErrCursorInvalid on tampered token, got %v", err)
		}

		emptyPITToken, err := engine.GenerateCursor(new(CursorPayload{
			PITID:     "",
			SubjectID: subjectID,
			ScopeHash: scopeHash,
		}))
		if err != nil {
			t.Fatalf("GenerateCursor failed: %v", err)
		}
		if _, err = engine.VerifyCursorForClose(emptyPITToken, subjectID); !errors.Is(err, domain.ErrCursorInvalid) {
			t.Errorf("expected ErrCursorInvalid for empty PITID, got %v", err)
		}

		nowUnix := time.Now().Unix()
		expiredToken, err := engine.GenerateCursor(new(CursorPayload{
			PITID:     "tok_pit_exp",
			SubjectID: subjectID,
			ScopeHash: scopeHash,
			CreatedAt: nowUnix - testExpiredBackSec,
			ExpiresAt: nowUnix - testExpiredOffsetSec,
		}))
		if err != nil {
			t.Fatalf("GenerateCursor failed: %v", err)
		}
		if _, err = engine.VerifyCursorForClose(expiredToken, subjectID); !errors.Is(err, domain.ErrCursorExpired) {
			t.Errorf("expected ErrCursorExpired for expired token, got %v", err)
		}
	})

	t.Run("decodeBase64URL handles standard and raw URL encoding", func(t *testing.T) {
		data := []byte("tok_b64_payload_01")
		padded := base64.URLEncoding.EncodeToString(data)
		raw := base64.RawURLEncoding.EncodeToString(data)

		d1, err := decodeBase64URL(padded)
		if err != nil || !bytes.Equal(d1, data) {
			t.Errorf("padded decode error: %v", err)
		}
		d2, err := decodeBase64URL(raw)
		if err != nil || !bytes.Equal(d2, data) {
			t.Errorf("raw decode error: %v", err)
		}
	})

	t.Run("nil payload returns error", func(t *testing.T) {
		_, err := engine.GenerateCursor(nil)
		if err == nil {
			t.Error("expected error for nil payload")
		}
	})

	t.Run("cursor with escaped query, mode, sort, and filters roundtrips cleanly", func(t *testing.T) {
		filters := new(SearchFilters{
			LogicalIndexID: "tok_idx_01",
			TenantID:       "tok_t01",
			Service:        []string{"tok_svc_01"},
		})
		sortFields := []SortField{{Field: esFieldTimestamp, Order: sortOrderDesc}}
		q := "tok_q \"quoted\"\nline"
		req := new(SearchRequest{
			Query:     q,
			QueryMode: queryModeFuzzy,
			Sort:      sortFields,
			Filters:   *filters,
		})
		payload := new(CursorPayload{
			PITID:       pitID,
			SearchAfter: []any{testSortTSMillis, "tok_evt_01", true, nil},
			Sort:        sortFields,
			Query:       q,
			QueryMode:   queryModeFuzzy,
			SubjectID:   subjectID,
			ScopeHash:   scopeHash,
			QueryHash:   Fingerprint(req),
			Filters:     filters,
		})
		token, gErr := engine.GenerateCursor(payload)
		if gErr != nil {
			t.Fatalf("GenerateCursor failed: %v", gErr)
		}
		got, vErr := engine.VerifyCursor(token, subjectID, scopeHash, payload.QueryHash)
		if vErr != nil {
			t.Fatalf("VerifyCursor failed: %v", vErr)
		}
		if got.Query != q || got.QueryMode != queryModeFuzzy || len(got.Sort) != 1 || got.Filters == nil || got.Filters.LogicalIndexID != "tok_idx_01" {
			t.Errorf("cursor roundtrip mismatch: %+v", got)
		}
		if len(got.SearchAfter) != 4 || got.SearchAfter[2] != true || got.SearchAfter[3] != nil {
			t.Errorf("SearchAfter mismatch: %#v", got.SearchAfter)
		}
	})
}

func TestFingerprint(t *testing.T) {
	t.Parallel()

	base := new(SearchRequest{
		Query:     "tok_q01",
		QueryMode: queryModeStandard,
		Sort: []SortField{
			{Field: esFieldTimestamp, Order: sortOrderDesc},
		},
		Filters: SearchFilters{
			LogicalIndexID: "tok_idx_01",
			TenantID:       "tok_t01",
			Service:        []string{"svc_b", "svc_a"},
			EventCode:      []string{"E2", "E1"},
			Severity:       []string{"WARN", "ERROR"},
			Host:           []string{"h2", "h1"},
			TraceID:        "tr_01",
			TimeRange:      new(TimeRange{From: testRangeStart, To: testRangeEnd}),
		},
		Facets:      []string{esFieldSeverity, esFieldService},
		Timeline:    new(TimelineSpec{Interval: string(domain.TimelineInterval1h), TimeZone: defaultTimelineTZ}),
		Suggestions: true,
	})

	trimmedAndPermuted := new(SearchRequest{
		Query:     "  tok_q01  ",
		QueryMode: "",
		Sort: []SortField{
			{Field: apiFieldTimestamp, Order: "DESC"},
		},
		Filters: SearchFilters{
			LogicalIndexID: "tok_idx_01",
			TenantID:       "tok_t01",
			Service:        []string{"svc_a", "svc_b"},
			EventCode:      []string{"E1", "E2"},
			Severity:       []string{"ERROR", "WARN"},
			Host:           []string{"h1", "h2"},
			TraceID:        "tr_01",
			TimeRange:      new(TimeRange{From: testRangeStart, To: testRangeEnd}),
		},
		Facets:      []string{esFieldService, esFieldSeverity},
		Timeline:    new(TimelineSpec{Interval: string(domain.TimelineInterval1h)}),
		Suggestions: true,
	})

	if Fingerprint(base) != Fingerprint(trimmedAndPermuted) {
		t.Fatalf("equivalent canonical requests produced different fingerprints")
	}

	left := Fingerprint(new(SearchRequest{
		Query:   "ab",
		Filters: SearchFilters{LogicalIndexID: "cd"},
	}))
	right := Fingerprint(new(SearchRequest{
		Query:   "a",
		Filters: SearchFilters{LogicalIndexID: "bcd"},
	}))
	if left == right {
		t.Fatalf("length-prefixed boundary collision: %q == %q", left, right)
	}

	mutations := [...]struct {
		req  *SearchRequest
		name string
	}{
		{name: "query_mode", req: func() *SearchRequest { r := *base; r.QueryMode = queryModeFuzzy; return &r }()},
		{name: "sort", req: func() *SearchRequest {
			r := *base
			r.Sort = []SortField{{Field: esFieldSeverity, Order: sortOrderAsc}}
			return &r
		}()},
		{name: "severity", req: func() *SearchRequest {
			r := *base
			r.Filters.Severity = []string{"INFO"}
			return &r
		}()},
		{name: "service", req: func() *SearchRequest {
			r := *base
			r.Filters.Service = []string{"svc_c"}
			return &r
		}()},
		{name: "event_code", req: func() *SearchRequest {
			r := *base
			r.Filters.EventCode = []string{"E3"}
			return &r
		}()},
		{name: "host", req: func() *SearchRequest {
			r := *base
			r.Filters.Host = []string{"h3"}
			return &r
		}()},
		{name: "trace_id", req: func() *SearchRequest {
			r := *base
			r.Filters.TraceID = "tr_02"
			return &r
		}()},
		{name: "time_range", req: func() *SearchRequest {
			r := *base
			r.Filters.TimeRange = new(TimeRange{From: testRangeMid09, To: testRangeEnd})
			return &r
		}()},
		{name: "facets", req: func() *SearchRequest {
			r := *base
			r.Facets = []string{esFieldHost}
			return &r
		}()},
		{name: "timeline", req: func() *SearchRequest {
			r := *base
			r.Timeline = new(TimelineSpec{Interval: string(domain.TimelineInterval1d), TimeZone: "America/New_York"})
			return &r
		}()},
		{name: "suggestions", req: func() *SearchRequest {
			r := *base
			r.Suggestions = false
			return &r
		}()},
	}

	baseFP := Fingerprint(base)
	if _, err := hex.DecodeString(baseFP); err != nil || len(baseFP) != sha256.Size*2 {
		t.Fatalf("unexpected Fingerprint hex output %q: %v", baseFP, err)
	}
	for _, m := range mutations {
		if got := Fingerprint(m.req); got == baseFP {
			t.Errorf("mutation %s did not alter Fingerprint", m.name)
		}
	}
}
