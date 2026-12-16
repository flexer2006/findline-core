package query

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/elastic/go-elasticsearch/v9/esapi"
	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/flexer2006/findline-core/internal/auth"
	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/platform"
)

const (
	testEphemeralKeyBytes = 32
	testPathSearchV1      = routePrefixV1 + routeSearch
	testPathSearchAPIV1   = routePrefixAPIV1 + routeSearch
	testPathPITV1         = routePrefixV1 + routeSearchPIT
	testPathPITAPIV1      = routePrefixAPIV1 + routeSearchPIT
)

func newEphemeralTestKey(t *testing.T) string {
	t.Helper()
	var buf [testEphemeralKeyBytes]byte
	if _, err := rand.Read(buf[:]); err != nil {
		t.Fatalf("rand.Read failed: %v", err)
	}
	return base64.RawURLEncoding.EncodeToString(buf[:])
}

func assertErrorResponse(t *testing.T, handler http.HandlerFunc, req *http.Request, wantStatus int, wantCode domain.ErrorCode) ErrorResponse {
	t.Helper()
	rec := httptest.NewRecorder()
	handler(rec, req)
	if rec.Code != wantStatus {
		t.Fatalf("status = %d, want %d (body=%s)", rec.Code, wantStatus, rec.Body.String())
	}
	var errResp ErrorResponse
	if err := jsonv2.UnmarshalRead(rec.Body, &errResp); err != nil {
		t.Fatalf("failed to decode error body: %v", err)
	}
	if wantCode != "" && errResp.Code != wantCode {
		t.Errorf("code = %q, want %q", errResp.Code, wantCode)
	}
	return errResp
}

func newTestHandlerService(t *testing.T, esClient ESClient) *Service {
	t.Helper()
	cfg := config.Default()
	cfg.Security.CursorHMACSecret = newEphemeralTestKey(t)
	resolver := new(mockAuthResolver{
		resolveFn: func(_ context.Context, subjectID string) (*auth.Scope, error) {
			return new(auth.Scope{
				SubjectID:       subjectID,
				LogicalIndexIDs: []string{"tok_idx_01"},
				TenantID:        "tok_t01",
				ScopeHash:       auth.ScopeHash([]string{"tok_idx_01"}),
			}), nil
		},
	})
	if esClient == nil {
		esClient = new(mockESClient)
	}
	svc, err := NewService(resolver, esClient, cfg.SearchLimits, cfg.Security)
	if err != nil {
		t.Fatalf("NewService failed: %v", err)
	}
	return svc
}

func mustSignedCloseToken(t *testing.T, svc *Service, pitID string) string {
	t.Helper()
	scopeHash := auth.ScopeHash([]string{"tok_idx_01"})
	tok, err := svc.cursorEngine.GenerateCursor(new(CursorPayload{
		PITID:       pitID,
		SearchAfter: []any{testSortTSMillis, "tok_evt_01"},
		SubjectID:   "tok_s01",
		ScopeHash:   scopeHash,
		QueryHash:   Fingerprint(new(SearchRequest)),
	}))
	if err != nil {
		t.Fatalf("GenerateCursor failed: %v", err)
	}
	return tok
}

type safeBuffer struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (s *safeBuffer) Write(p []byte) (n int, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *safeBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

func TestHandler_RegisterRoutesAndMethods(t *testing.T) {
	t.Parallel()
	svc := newTestHandlerService(t, nil)
	h := NewHandler(svc)
	closeToken := mustSignedCloseToken(t, svc, "tok_pit_01")

	tests := [...]struct {
		test func(t *testing.T)
		name string
	}{
		{
			name: "Chi router registration and method routing",
			test: func(t *testing.T) {
				t.Helper()
				r := chi.NewRouter()
				h.RegisterRoutes(r)

				ctx := auth.ContextWithSubject(t.Context(), "tok_s01")
				reqSearch := httptest.NewRequestWithContext(ctx, http.MethodPost, testPathSearchV1, bytes.NewBufferString("{}"))
				recSearch := httptest.NewRecorder()
				r.ServeHTTP(recSearch, reqSearch)
				if recSearch.Code != http.StatusOK {
					t.Errorf("POST %s status = %d, want 200 (body=%s)", testPathSearchV1, recSearch.Code, recSearch.Body.String())
				}

				reqAPISearch := httptest.NewRequestWithContext(ctx, http.MethodPost, testPathSearchAPIV1, bytes.NewBufferString("{}"))
				recAPISearch := httptest.NewRecorder()
				r.ServeHTTP(recAPISearch, reqAPISearch)
				if recAPISearch.Code != http.StatusOK {
					t.Errorf("POST %s status = %d, want 200", testPathSearchAPIV1, recAPISearch.Code)
				}

				closeBody := fmt.Sprintf(`{"cursor_token":%q}`, closeToken)
				reqClose := httptest.NewRequestWithContext(ctx, http.MethodDelete, testPathPITV1, bytes.NewBufferString(closeBody))
				recClose := httptest.NewRecorder()
				r.ServeHTTP(recClose, reqClose)
				if recClose.Code != http.StatusOK {
					t.Errorf("DELETE %s status = %d, want 200 (body=%s)", testPathPITV1, recClose.Code, recClose.Body.String())
				}

				reqAPIClose := httptest.NewRequestWithContext(ctx, http.MethodDelete, testPathPITAPIV1, bytes.NewBufferString(closeBody))
				recAPIClose := httptest.NewRecorder()
				r.ServeHTTP(recAPIClose, reqAPIClose)
				if recAPIClose.Code != http.StatusOK {
					t.Errorf("DELETE %s status = %d, want 200", testPathPITAPIV1, recAPIClose.Code)
				}

				reqGet := httptest.NewRequestWithContext(ctx, http.MethodGet, testPathSearchV1, http.NoBody)
				recGet := httptest.NewRecorder()
				r.ServeHTTP(recGet, reqGet)
				if recGet.Code != http.StatusMethodNotAllowed {
					t.Errorf("GET %s status = %d, want 405", testPathSearchV1, recGet.Code)
				}
			},
		},
		{
			name: "RegisterVersionedRoutes mounts relative endpoints on subrouter",
			test: func(t *testing.T) {
				t.Helper()
				r := chi.NewRouter()
				r.Route(routePrefixV1, h.RegisterVersionedRoutes)

				ctx := auth.ContextWithSubject(t.Context(), "tok_s01")
				reqSearch := httptest.NewRequestWithContext(ctx, http.MethodPost, testPathSearchV1, bytes.NewBufferString("{}"))
				recSearch := httptest.NewRecorder()
				r.ServeHTTP(recSearch, reqSearch)
				if recSearch.Code != http.StatusOK {
					t.Errorf("POST %s status = %d, want 200", testPathSearchV1, recSearch.Code)
				}
			},
		},
		{
			name: "direct method not allowed enforcement",
			test: func(t *testing.T) {
				t.Helper()
				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, testPathSearchV1, http.NoBody)
				recDirect := httptest.NewRecorder()
				h.HandleSearch(recDirect, req)
				if recDirect.Code != http.StatusMethodNotAllowed {
					t.Errorf("HandleSearch GET status = %d, want 405", recDirect.Code)
				}

				recPITDirect := httptest.NewRecorder()
				h.HandleClosePIT(recPITDirect, req)
				if recPITDirect.Code != http.StatusMethodNotAllowed {
					t.Errorf("HandleClosePIT GET status = %d, want 405", recPITDirect.Code)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.test(t)
		})
	}
}

func TestHandler_HandleSearch(t *testing.T) {
	t.Parallel()
	t.Run("unsupported media type returns 415", func(t *testing.T) {
		t.Parallel()
		h := NewHandler(newTestHandlerService(t, nil))
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, testPathSearchV1, bytes.NewBufferString("tok_raw"))
		req.Header.Set(platform.HeaderContentType, "text/plain")
		rec := httptest.NewRecorder()

		h.HandleSearch(rec, req)
		if rec.Code != http.StatusUnsupportedMediaType {
			t.Errorf("Status = %d, want 415", rec.Code)
		}
	})

	t.Run("malformed JSON body returns 400", func(t *testing.T) {
		t.Parallel()
		h := NewHandler(newTestHandlerService(t, nil))
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, testPathSearchV1, bytes.NewBufferString("{invalid-json"))
		req.Header.Set(platform.HeaderContentType, platform.MediaTypeJSON)
		rec := httptest.NewRecorder()

		h.HandleSearch(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("Status = %d, want 400", rec.Code)
		}
	})

	t.Run("oversized body returns 413 PAYLOAD_TOO_LARGE", func(t *testing.T) {
		t.Parallel()
		h := NewHandler(newTestHandlerService(t, nil))
		oversized := bytes.Repeat([]byte(" "), int(maxSearchBodyBytes)+1)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, testPathSearchV1, bytes.NewReader(oversized))
		req.Header.Set(platform.HeaderContentType, platform.MediaTypeJSON)
		assertErrorResponse(t, h.HandleSearch, req, http.StatusRequestEntityTooLarge, domain.CodePayloadTooLarge)
	})

	t.Run("successful search returns 200 OK and response DTO", func(t *testing.T) {
		t.Parallel()
		mockES := new(mockESClient{
			searchFn: func(_ context.Context, _ io.Reader, _ []string, _ time.Duration) (*esapi.Response, error) {
				raw := `{"took":15,"hits":{"total":{"value":1,"relation":"eq"},"hits":[{"_id":"tok_evt_01","_source":{"event_id":"tok_evt_01","message":"tok_msg_01"}}]}}`
				return new(esapi.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(strings.NewReader(raw)),
				}), nil
			},
		})
		h := NewHandler(newTestHandlerService(t, mockES))
		body := `{"query": "tok_q01", "pagination": {"size": 10}}`
		ctx := auth.ContextWithSubject(t.Context(), "tok_s01")
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, testPathSearchV1, bytes.NewBufferString(body))
		req.Header.Set(platform.HeaderContentType, platform.MediaTypeJSON)
		rec := httptest.NewRecorder()

		h.HandleSearch(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("Status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}

		var resp SearchResponse
		if err := jsonv2.UnmarshalRead(rec.Body, &resp); err != nil {
			t.Fatalf("failed to decode response: %v", err)
		}
		if resp.Total.Value != 1 || len(resp.Hits) != 1 || resp.Hits[0].EventID != "tok_evt_01" {
			t.Errorf("unexpected response: %+v", resp)
		}
	})

	errorTestCases := [...]struct {
		err                       error
		wantCode                  domain.ErrorCode
		name, wantMessageContains string
		wantStatus                int
	}{
		{name: "missing subject", err: domain.ErrMissingSubject, wantStatus: http.StatusUnauthorized, wantCode: domain.CodeMissingSubject},
		{name: "auth lookup failed", err: domain.ErrAuthLookupFailed, wantStatus: http.StatusServiceUnavailable, wantCode: domain.CodeAuthLookupFailed},
		{name: "forbidden", err: domain.ErrForbidden, wantStatus: http.StatusForbidden, wantCode: domain.CodeForbidden},
		{name: "access denied", err: domain.ErrAccessDenied, wantStatus: http.StatusForbidden, wantCode: domain.CodeAccessDenied},
		{name: "invalid query", err: domain.ErrInvalidQuery, wantStatus: http.StatusBadRequest, wantCode: domain.CodeInvalidQuery},
		{name: "invalid filter spec", err: domain.ErrInvalidFilterSpec, wantStatus: http.StatusUnprocessableEntity, wantCode: domain.CodeInvalidFilterSpec},
		{name: "cursor invalid", err: domain.ErrCursorInvalid, wantStatus: http.StatusForbidden, wantCode: domain.CodeCursorInvalid},
		{name: "cursor expired", err: domain.ErrCursorExpired, wantStatus: http.StatusGone, wantCode: domain.CodeCursorExpired},
		{name: "cross user replay", err: domain.ErrCrossUserCursorReplay, wantStatus: http.StatusForbidden, wantCode: domain.CodeCrossUserCursorReplay},
		{name: "auth revoked mid-session", err: domain.ErrAuthRevokedMidSession, wantStatus: http.StatusForbidden, wantCode: domain.CodeAuthRevokedMidSession},
		{name: "query timeout", err: domain.ErrQueryTimeout, wantStatus: http.StatusRequestTimeout, wantCode: domain.CodeQueryTimeout},
		{name: "invalid timeline", err: domain.ErrInvalidTimeline, wantStatus: http.StatusBadRequest, wantCode: domain.CodeInvalidTimeline},
		{name: "storage unavailable", err: domain.ErrStorageUnavailable, wantStatus: http.StatusServiceUnavailable, wantCode: domain.CodeStorageUnavailable},
		{name: "es backpressure", err: domain.ErrESBackpressure, wantStatus: http.StatusTooManyRequests, wantCode: domain.CodeESBackpressure},
		{name: "internal error sanitized", err: fmt.Errorf("%w: secret internal stack", domain.ErrInternal), wantStatus: http.StatusInternalServerError, wantCode: domain.CodeInternal, wantMessageContains: domain.ErrInternal.Error()},
		{name: "generic internal sanitized", err: errors.New("unexpected error"), wantStatus: http.StatusInternalServerError, wantCode: domain.CodeUnknown, wantMessageContains: domain.ErrInternal.Error()},
		{name: "typed-nil domain error", err: (*domain.Error)(nil), wantStatus: http.StatusInternalServerError, wantCode: domain.CodeUnknown},
		{name: "wrapped typed-nil domain error", err: fmt.Errorf("outer: %w", (*domain.Error)(nil)), wantStatus: http.StatusInternalServerError, wantCode: domain.CodeUnknown},
		{name: "domain error with empty code and message preserves fallbacks", err: new(domain.Error{Err: domain.ErrForbidden}), wantStatus: http.StatusForbidden, wantCode: domain.CodeForbidden, wantMessageContains: domain.ErrForbidden.Error()},
	}

	h := NewHandler(newTestHandlerService(t, nil))
	for _, tc := range errorTestCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rec := httptest.NewRecorder()
			h.handleDomainError(rec, tc.err)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body=%s)", rec.Code, tc.wantStatus, rec.Body.String())
			}
			var errResp ErrorResponse
			if err := jsonv2.UnmarshalRead(rec.Body, &errResp); err != nil {
				t.Fatalf("failed to decode error body: %v", err)
			}
			if errResp.Code != tc.wantCode {
				t.Errorf("code = %q, want %q", errResp.Code, tc.wantCode)
			}
			if tc.wantMessageContains != "" && !strings.Contains(errResp.Message, tc.wantMessageContains) {
				t.Errorf("%s: message = %q, want substring %q", tc.name, errResp.Message, tc.wantMessageContains)
			}
			if strings.Contains(errResp.Message, "secret internal stack") || strings.Contains(errResp.Message, "unexpected error") {
				t.Errorf("internal error message leaked raw details: %q", errResp.Message)
			}
		})
	}
}

func TestHandler_HandleClosePIT(t *testing.T) {
	t.Parallel()
	t.Run("successful close with body cursor_token", func(t *testing.T) {
		t.Parallel()
		svc := newTestHandlerService(t, nil)
		h := NewHandler(svc)
		tok := mustSignedCloseToken(t, svc, "tok_pit_01")
		body := fmt.Sprintf(`{"cursor_token": %q}`, tok)
		ctx := auth.ContextWithSubject(t.Context(), "tok_s01")
		req := httptest.NewRequestWithContext(ctx, http.MethodDelete, testPathPITV1, bytes.NewBufferString(body))
		rec := httptest.NewRecorder()

		h.HandleClosePIT(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("Status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
		var resp ClosePITResponse
		if err := jsonv2.UnmarshalRead(rec.Body, &resp); err != nil {
			t.Fatalf("failed to decode close PIT response: %v", err)
		}
		if !resp.Closed || resp.PITID != "tok_pit_01" {
			t.Errorf("unexpected response: %+v", resp)
		}
	})

	t.Run("successful close with URL query cursor_token takes precedence", func(t *testing.T) {
		t.Parallel()
		svc := newTestHandlerService(t, nil)
		h := NewHandler(svc)
		tok := mustSignedCloseToken(t, svc, "tok_pit_02")
		ctx := auth.ContextWithSubject(t.Context(), "tok_s01")
		req := httptest.NewRequestWithContext(ctx, http.MethodDelete, testPathPITV1+"?cursor_token="+tok, bytes.NewBufferString(`{"cursor_token":"tampered.body"}`))
		rec := httptest.NewRecorder()

		h.HandleClosePIT(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("Status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
		var resp ClosePITResponse
		if err := jsonv2.UnmarshalRead(rec.Body, &resp); err != nil {
			t.Fatalf("decode failed: %v", err)
		}
		if resp.PITID != "tok_pit_02" {
			t.Errorf("PITID = %q, want tok_pit_02", resp.PITID)
		}
	})

	t.Run("oversized close PIT body returns 413 PAYLOAD_TOO_LARGE", func(t *testing.T) {
		t.Parallel()
		h := NewHandler(newTestHandlerService(t, nil))
		oversized := bytes.Repeat([]byte(" "), int(maxClosePITBodyBytes)+1)
		ctx := auth.ContextWithSubject(t.Context(), "tok_s01")
		req := httptest.NewRequestWithContext(ctx, http.MethodDelete, testPathPITV1, bytes.NewReader(oversized))
		assertErrorResponse(t, h.HandleClosePIT, req, http.StatusRequestEntityTooLarge, domain.CodePayloadTooLarge)
	})

	t.Run("raw pit_id returns 403 CURSOR_SIGNATURE_INVALID", func(t *testing.T) {
		t.Parallel()
		h := NewHandler(newTestHandlerService(t, nil))
		ctx := auth.ContextWithSubject(t.Context(), "tok_s01")
		req := httptest.NewRequestWithContext(ctx, http.MethodDelete, testPathPITV1+"?pit_id=tok_raw", http.NoBody)
		assertErrorResponse(t, h.HandleClosePIT, req, http.StatusForbidden, domain.CodeCursorInvalid)
	})

	t.Run("tampered cursor_token returns 403 CURSOR_SIGNATURE_INVALID", func(t *testing.T) {
		t.Parallel()
		h := NewHandler(newTestHandlerService(t, nil))
		ctx := auth.ContextWithSubject(t.Context(), "tok_s01")
		req := httptest.NewRequestWithContext(ctx, http.MethodDelete, testPathPITV1+"?cursor_token=tok_bad", http.NoBody)
		assertErrorResponse(t, h.HandleClosePIT, req, http.StatusForbidden, domain.CodeCursorInvalid)
	})

	t.Run("empty pit_id and cursor_token returns 400 INVALID_QUERY_PARAMETER", func(t *testing.T) {
		t.Parallel()
		cfg := config.Default()
		secCfg := cfg.Security
		secCfg.CursorHMACSecret = newEphemeralTestKey(t)
		svc, err := NewService(nil, nil, cfg.SearchLimits, secCfg)
		if err != nil {
			t.Fatalf("NewService failed: %v", err)
		}
		h := NewHandler(svc)

		for _, target := range [...]string{testPathPITV1, testPathPITAPIV1} {
			req := httptest.NewRequestWithContext(auth.ContextWithSubject(t.Context(), "tok_s01"), http.MethodDelete, target, http.NoBody)
			errResp := assertErrorResponse(t, h.HandleClosePIT, req, http.StatusBadRequest, domain.CodeInvalidQuery)
			if errResp.Message == "" || errResp.Error == "" {
				t.Errorf("%s expected non-empty message and error fields, got %+v", target, errResp)
			}
		}
	})
}

func TestHandler_StructuredLoggingWithRedaction(t *testing.T) {
	t.Parallel()

	t.Run("sensitive query parameter omitted from structured logs", func(t *testing.T) {
		t.Parallel()
		sensitiveVal := "tok_sensitive_val_999"
		buf := new(safeBuffer)
		log, lErr := platform.NewLoggerWithOptions(platform.LogOptions{
			Writer:    buf,
			Level:     "debug",
			AddSource: true,
		})
		if lErr != nil {
			t.Fatalf("NewLoggerWithOptions failed: %v", lErr)
		}

		h := NewHandler(newTestHandlerService(t, nil), log)

		body := `{"query": "` + sensitiveVal + `", "facets": ["service"], "pagination": {"size": 20}}`
		ctx := auth.ContextWithSubject(t.Context(), "tok_s01")
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, testPathSearchV1, bytes.NewBufferString(body))
		req.Header.Set(platform.HeaderContentType, platform.MediaTypeJSON)
		rec := httptest.NewRecorder()

		h.HandleSearch(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}

		loggedOutput := buf.String()
		if strings.Contains(loggedOutput, sensitiveVal) {
			t.Fatalf("SECURITY VIOLATION: sensitive query %q was logged in output:\n%s", sensitiveVal, loggedOutput)
		}
		if !strings.Contains(loggedOutput, "query_length") {
			t.Errorf("expected query_length field in logs, got:\n%s", loggedOutput)
		}
		if !strings.Contains(loggedOutput, "search request succeeded") {
			t.Errorf("expected 'search request succeeded' in logs, got:\n%s", loggedOutput)
		}
	})

	t.Run("debug log gated by Check at info level", func(t *testing.T) {
		t.Parallel()
		core, observed := observer.New(zapcore.InfoLevel)
		h := NewHandler(newTestHandlerService(t, nil), zap.New(core))

		ctx := auth.ContextWithSubject(t.Context(), "tok_s01")
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, testPathSearchV1, bytes.NewBufferString(`{"query":"tok_q01"}`))
		req.Header.Set(platform.HeaderContentType, platform.MediaTypeJSON)
		rec := httptest.NewRecorder()

		h.HandleSearch(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		if observed.FilterLevelExact(zapcore.DebugLevel).Len() != 0 {
			t.Errorf("expected 0 debug entries at info level, got %d", observed.FilterLevelExact(zapcore.DebugLevel).Len())
		}
		if observed.FilterMessage("search request succeeded").Len() != 1 {
			t.Errorf("expected 1 success entry, got %d", observed.FilterMessage("search request succeeded").Len())
		}
	})
}

func TestQueryHandler_StreamingReaders_IOTest(t *testing.T) {
	t.Parallel()
	svc := newTestHandlerService(t, nil)
	h := NewHandler(svc)
	searchPayload := `{"query":"tok_q01","pagination":{"size":10}}`
	closeToken := mustSignedCloseToken(t, svc, "tok_pit_01")
	pitPayload := fmt.Sprintf(`{"cursor_token":%q}`, closeToken)

	tests := [...]struct {
		reader                 io.Reader
		name, endpoint, method string
		wantCode               int
	}{
		{
			name:     "search with iotest.ErrReader returns 400",
			endpoint: testPathSearchV1,
			method:   http.MethodPost,
			reader:   iotest.ErrReader(io.ErrUnexpectedEOF),
			wantCode: http.StatusBadRequest,
		},
		{
			name:     "search with iotest.OneByteReader succeeds 200",
			endpoint: testPathSearchV1,
			method:   http.MethodPost,
			reader:   iotest.OneByteReader(strings.NewReader(searchPayload)),
			wantCode: http.StatusOK,
		},
		{
			name:     "search with iotest.DataErrReader succeeds 200",
			endpoint: testPathSearchV1,
			method:   http.MethodPost,
			reader:   iotest.DataErrReader(strings.NewReader(searchPayload)),
			wantCode: http.StatusOK,
		},
		{
			name:     "close PIT with iotest.ErrReader returns 400",
			endpoint: testPathPITV1,
			method:   http.MethodDelete,
			reader:   iotest.ErrReader(io.ErrUnexpectedEOF),
			wantCode: http.StatusBadRequest,
		},
		{
			name:     "close PIT with iotest.OneByteReader succeeds 200",
			endpoint: testPathPITV1,
			method:   http.MethodDelete,
			reader:   iotest.OneByteReader(strings.NewReader(pitPayload)),
			wantCode: http.StatusOK,
		},
		{
			name:     "close PIT with iotest.DataErrReader succeeds 200",
			endpoint: testPathPITV1,
			method:   http.MethodDelete,
			reader:   iotest.DataErrReader(strings.NewReader(pitPayload)),
			wantCode: http.StatusOK,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := auth.ContextWithSubject(t.Context(), "tok_s01")
			req := httptest.NewRequestWithContext(ctx, tc.method, tc.endpoint, tc.reader)
			req.Header.Set(platform.HeaderContentType, platform.MediaTypeJSON)
			rec := httptest.NewRecorder()

			if tc.endpoint == testPathSearchV1 {
				h.HandleSearch(rec, req)
			} else {
				h.HandleClosePIT(rec, req)
			}

			if rec.Code != tc.wantCode {
				t.Errorf("%s returned status %d, want %d (body=%s)", tc.name, rec.Code, tc.wantCode, rec.Body.String())
			}
		})
	}
}
