package auth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	jsonv2 "encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/tests/testutil"
)

const (
	testSubject01    = "tok_s01"
	testSubject02    = "tok_s02"
	testIndex01      = "tok_idx_01"
	testIndex02      = "tok_idx_02"
	testIndex03      = "tok_idx_03"
	testCustomHeader = "X-Synth-Subj"
	testKeepHdr      = "X-Synth-Keep"
	testKeepVal      = "tok_keep_01"
	testProbePath    = "/synth/probe"
)

func TestMain(m *testing.M) {
	testutil.VerifyTestMain(m)
}

func TestSubjectContextHelpers(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		getCtx   func(t *testing.T) context.Context
		name     string
		wantSubj string
		wantOK   bool
	}{
		{name: "nil context", getCtx: func(*testing.T) context.Context { return nil }, wantSubj: "", wantOK: false},
		{name: "empty context", getCtx: func(t *testing.T) context.Context { t.Helper(); return t.Context() }, wantSubj: "", wantOK: false},
		{name: "whitespace subject", getCtx: func(t *testing.T) context.Context { t.Helper(); return ContextWithSubject(t.Context(), "   ") }, wantSubj: "", wantOK: false},
		{name: "valid subject", getCtx: func(t *testing.T) context.Context { t.Helper(); return ContextWithSubject(t.Context(), testSubject01) }, wantSubj: testSubject01, wantOK: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s, ok := SubjectFromContext(tc.getCtx(t))
			if ok != tc.wantOK || s != tc.wantSubj {
				t.Errorf("SubjectFromContext(%s) = (%q, %v), want (%q, %v)", tc.name, s, ok, tc.wantSubj, tc.wantOK)
			}
		})
	}
}

func TestScopeHash(t *testing.T) {
	t.Parallel()
	emptySum := sha256.Sum256(nil)
	emptyHash := hex.EncodeToString(emptySum[:])
	expectedSorted := sha256.Sum256([]byte(testIndex01 + "," + testIndex02 + "," + testIndex03))
	expectedSortedHash := hex.EncodeToString(expectedSorted[:])

	tests := [...]struct {
		name     string
		wantHash string
		indices  []string
	}{
		{name: "nil slice", indices: nil, wantHash: emptyHash},
		{name: "empty slice", indices: []string{}, wantHash: emptyHash},
		{name: "whitespace only elements", indices: []string{"", "   ", "\t"}, wantHash: emptyHash},
		{name: "duplicates and unsorted", indices: []string{testIndex02, testIndex01, testIndex02, testIndex03}, wantHash: expectedSortedHash},
		{name: "reverse order", indices: []string{testIndex03, testIndex02, testIndex01}, wantHash: expectedSortedHash},
		{name: "already sorted canonical", indices: []string{testIndex01, testIndex02, testIndex03}, wantHash: expectedSortedHash},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := ScopeHash(tc.indices)
			if h != tc.wantHash {
				t.Errorf("ScopeHash(%s) = %s, want %s", tc.name, h, tc.wantHash)
			}
		})
	}
}

func assertErrorResponse(t *testing.T, handler http.Handler, req *http.Request, wantStatus int, wantCode domain.ErrorCode) {
	t.Helper()
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != wantStatus {
		t.Errorf("Status = %d, want %d", rec.Code, wantStatus)
	}
	var resp ErrorResponse
	if err := jsonv2.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("Failed to decode error response: %v", err)
	}
	if resp.Code != wantCode {
		t.Errorf("Error Code = %q, want %q", resp.Code, wantCode)
	}
}

func TestSubjectMiddleware(t *testing.T) {
	t.Parallel()
	tests := [...]struct {
		headers     map[string]string
		name        string
		headerName  string
		wantSubj    string
		wantCode    int
		wantReached bool
		checkStrip  bool
	}{
		{
			name:        "missing header returns 401",
			headerName:  "",
			headers:     map[string]string{},
			wantCode:    http.StatusUnauthorized,
			wantReached: false,
		},
		{
			name:        "whitespace header returns 401",
			headerName:  "",
			headers:     map[string]string{DefaultSubjectHeader: "   "},
			wantCode:    http.StatusUnauthorized,
			wantReached: false,
		},
		{
			name:        "valid header with perimeter cleanup",
			headerName:  "",
			headers:     map[string]string{DefaultSubjectHeader: testSubject01, "X-Remote-Subj": "tok_spoof_01", "X-Remote-Scope": "tok_spoof_02", testKeepHdr: testKeepVal},
			wantCode:    http.StatusOK,
			wantReached: true,
			wantSubj:    testSubject01,
			checkStrip:  true,
		},
		{
			name:        "lowercase x-remote-* headers stripped",
			headerName:  "",
			headers:     map[string]string{DefaultSubjectHeader: testSubject01, "x-remote-": "tok_prefix", "x-remote-subj": "tok_spoof_01", "x-remote-scope": "tok_spoof_02", testKeepHdr: testKeepVal},
			wantCode:    http.StatusOK,
			wantReached: true,
			wantSubj:    testSubject01,
			checkStrip:  true,
		},
		{
			name:        "custom header name",
			headerName:  testCustomHeader,
			headers:     map[string]string{testCustomHeader: testSubject02},
			wantCode:    http.StatusOK,
			wantReached: true,
			wantSubj:    testSubject02,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mw := SubjectMiddleware(tc.headerName)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, testProbePath, http.NoBody)
			for k, v := range tc.headers {
				req.Header.Set(k, v)
				req.Header[k] = []string{v}
			}
			reached := false
			handler := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				reached = true
				if tc.wantSubj != "" {
					subj, ok := SubjectFromContext(r.Context())
					if !ok || subj != tc.wantSubj {
						t.Errorf("SubjectFromContext = (%q, %v), want (%q, true)", subj, ok, tc.wantSubj)
					}
				}
				if tc.checkStrip {
					for hKey := range r.Header {
						if strings.HasPrefix(strings.ToLower(hKey), untrustedHeaderPrefix) {
							t.Errorf("%s header %q was not stripped: %v", untrustedHeaderPrefix, hKey, r.Header)
						}
					}
					if r.Header.Get(testKeepHdr) != testKeepVal {
						t.Errorf("%s was unexpectedly stripped", testKeepHdr)
					}
				}
				w.WriteHeader(http.StatusOK)
			}))

			if !tc.wantReached {
				assertErrorResponse(t, handler, req, tc.wantCode, domain.CodeMissingSubject)
				if reached {
					t.Errorf("reached = true, want false")
				}
				return
			}

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if !reached {
				t.Errorf("reached = false, want true")
			}
			if rec.Code != tc.wantCode {
				t.Errorf("Status = %d, want %d", rec.Code, tc.wantCode)
			}
		})
	}
}
