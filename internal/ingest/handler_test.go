package ingest

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"uuid"

	"github.com/elastic/go-elasticsearch/v9/esapi"
	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"

	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/platform"
)

func setupTestMux(svc *Service, limits config.IngestLimits, log ...*zap.Logger) chi.Router {
	r := chi.NewRouter()
	handler := NewHandler(svc, limits, log...)
	handler.RegisterRoutes(r)
	return r
}

func assertErrorResponse(t *testing.T, mux http.Handler, req *http.Request, wantStatus int, wantCode domain.ErrorCode) ErrorResponse {
	t.Helper()
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != wantStatus {
		t.Fatalf("status = %d, want %d. Body: %s", rec.Code, wantStatus, rec.Body.String())
	}

	var errResp ErrorResponse
	if err := jsonv2.UnmarshalRead(rec.Body, &errResp); err != nil {
		t.Fatalf("failed to decode error response: %v", err)
	}
	if wantCode != "" && (errResp.Error != wantCode || errResp.Code != wantCode) {
		t.Errorf("Code=%s Error=%s, want %s", errResp.Code, errResp.Error, wantCode)
	}
	return errResp
}

type handlerErrorCase struct {
	name, contentType, body string
	wantError               domain.ErrorCode
	wantCode                int
}

func runHandlerErrorCases(t *testing.T, mux http.Handler, path string, cases []handlerErrorCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(tc.body))
			req.Header.Set(platform.HeaderContentType, tc.contentType)
			assertErrorResponse(t, mux, req, tc.wantCode, tc.wantError)
		})
	}
}

func TestHandler_RegisterVersionedRoutes(t *testing.T) {
	t.Parallel()
	eventID := uuid.New()
	eventJSON := makeValidEventJSON(eventID, "")

	mockES := new(mockBulkClient{
		bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
			respJSON := fmt.Sprintf(`{"took": 1, "errors": false, "items": [{"create": {"_id": %q, "status": 201, "result": "created"}}]}`, eventID.String())
			return newMockESResponse(http.StatusOK, []byte(respJSON)), nil
		},
	})

	limits := config.Default().IngestLimits
	h := NewHandler(NewService(mockES, limits), limits)
	r := chi.NewRouter()
	r.Route(routeV1Prefix, h.RegisterVersionedRoutes)
	r.Route(routeAPIV1Prefix, h.RegisterVersionedRoutes)

	for _, tc := range [...]struct {
		name, path, contentType, body string
		wantCode                      int
	}{
		{name: "v1 single", path: routeEventsV1, contentType: platform.MediaTypeJSON, body: eventJSON, wantCode: http.StatusCreated},
		{name: "api v1 single", path: routeEventsAPIV1, contentType: platform.MediaTypeJSON, body: eventJSON, wantCode: http.StatusCreated},
		{name: "v1 batch", path: routeBatchEventsV1, contentType: platform.MediaTypeXNDJSON, body: eventJSON + "\n", wantCode: http.StatusOK},
		{name: "api v1 batch", path: routeBatchEventsAPIV1, contentType: platform.MediaTypeXNDJSON, body: eventJSON + "\n", wantCode: http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tc.path, strings.NewReader(tc.body))
			req.Header.Set(platform.HeaderContentType, tc.contentType)
			rec := httptest.NewRecorder()
			r.ServeHTTP(rec, req)
			if rec.Code != tc.wantCode {
				t.Errorf("%s status = %d, want %d. Body: %s", tc.path, rec.Code, tc.wantCode, rec.Body.String())
			}
		})
	}
}

func TestHandler_SingleEvent_Success_201(t *testing.T) {
	t.Parallel()
	eventID := uuid.New()
	eventJSON := makeValidEventJSON(eventID, "")

	mockES := new(mockBulkClient{
		bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
			respJSON := fmt.Sprintf(`{"took": 2, "errors": false, "items": [{"create": {"_id": %q, "status": 201, "result": "created"}}]}`, eventID.String())
			return newMockESResponse(http.StatusOK, []byte(respJSON)), nil
		},
	})

	limits := config.Default().IngestLimits
	svc := NewService(mockES, limits)
	mux := setupTestMux(svc, limits)

	paths := [...]string{routeEventsV1, routeEventsAPIV1}
	for _, p := range paths {
		t.Run(p, func(t *testing.T) {
			t.Parallel()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, p, strings.NewReader(eventJSON))
			req.Header.Set(platform.HeaderContentType, platform.MediaTypeJSON)
			rec := httptest.NewRecorder()

			mux.ServeHTTP(rec, req)

			if rec.Code != http.StatusCreated {
				t.Errorf("%s status = %d, want 201. Body: %s", p, rec.Code, rec.Body.String())
			}

			var res SingleResult
			if err := jsonv2.UnmarshalRead(rec.Body, &res); err != nil {
				t.Fatalf("failed to decode response: %v", err)
			}
			if res.EventID != eventID.String() {
				t.Errorf("EventID = %s, want %s", res.EventID, eventID.String())
			}
			if res.Status != http.StatusCreated {
				t.Errorf("res.Status = %d, want 201", res.Status)
			}
			assertSingleDeliveryMetadata(t, &res)
		})
	}
}

func TestHandler_SingleEvent_Deduplicated_409(t *testing.T) {
	t.Parallel()
	eventID := uuid.New()
	eventJSON := makeValidEventJSON(eventID, "")

	mockES := new(mockBulkClient{
		bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
			respJSON := fmt.Sprintf(`{"took": 2, "errors": true, "items": [{"create": {"_id": %q, "status": 409, "error": {"type": "version_conflict_engine_exception", "reason": "exists"}}}]}`, eventID.String())
			return newMockESResponse(http.StatusOK, []byte(respJSON)), nil
		},
	})

	limits := config.Default().IngestLimits
	svc := NewService(mockES, limits)
	mux := setupTestMux(svc, limits)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, routeEventsV1, strings.NewReader(eventJSON))
	req.Header.Set(platform.HeaderContentType, platform.MediaTypeJSON)
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusConflict {
		t.Errorf("status = %d, want %d. Body: %s", rec.Code, http.StatusConflict, rec.Body.String())
	}

	var res SingleResult
	if err := jsonv2.UnmarshalRead(rec.Body, &res); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if res.Status != http.StatusConflict {
		t.Errorf("res.Status = %d, want 409", res.Status)
	}
}

func TestHandler_SingleEvent_UnsupportedMediaType_415(t *testing.T) {
	t.Parallel()
	limits := config.Default().IngestLimits
	svc := NewService(new(mockBulkClient), limits)
	mux := setupTestMux(svc, limits)

	tests := [...]handlerErrorCase{
		{
			name:        "TextPlain_Unsupported",
			contentType: testMediaTextPlain,
			body:        "{}",
			wantCode:    http.StatusUnsupportedMediaType,
			wantError:   domain.CodeUnsupportedMediaType,
		},
		{
			name:        "ApplicationXML_Unsupported",
			contentType: testMediaAppXML,
			body:        "{}",
			wantCode:    http.StatusUnsupportedMediaType,
			wantError:   domain.CodeUnsupportedMediaType,
		},
	}

	runHandlerErrorCases(t, mux, routeEventsV1, tests[:])
}

func TestHandler_SingleEvent_SchemaValidationError_400(t *testing.T) {
	t.Parallel()
	limits := config.Default().IngestLimits
	svc := NewService(new(mockBulkClient), limits)
	mux := setupTestMux(svc, limits)

	tests := [...]handlerErrorCase{
		{
			name:        "InvalidUUID",
			contentType: platform.MediaTypeJSON,
			body:        `{"event_id": "tok_invalid"}`,
			wantCode:    http.StatusBadRequest,
			wantError:   domain.CodeSchemaValidation,
		},
		{
			name:        "EmptyEvent",
			contentType: platform.MediaTypeJSON,
			body:        `{}`,
			wantCode:    http.StatusBadRequest,
			wantError:   domain.CodeSchemaValidation,
		},
	}

	runHandlerErrorCases(t, mux, routeEventsV1, tests[:])
}

func TestHandler_SingleEvent_PayloadTooLarge_413(t *testing.T) {
	t.Parallel()
	limits := config.Default().IngestLimits
	limits.MaxBatchBytes = 100
	svc := NewService(new(mockBulkClient), limits)
	mux := setupTestMux(svc, limits)

	body := strings.Repeat("x", 200)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, routeEventsV1, strings.NewReader(body))
	req.Header.Set(platform.HeaderContentType, platform.MediaTypeJSON)
	req.ContentLength = int64(len(body))
	assertErrorResponse(t, mux, req, http.StatusRequestEntityTooLarge, CodeBatchSizeLimitExceeded)
}

func TestHandler_Batch_NDJSON_Success_200(t *testing.T) {
	t.Parallel()
	id0 := uuid.New()
	id1 := uuid.New()
	ndjson := buildNDJSONLines(t, makeValidEventJSON(id0, ""), makeValidEventJSON(id1, ""))

	mockES := new(mockBulkClient{
		bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
			respJSON := fmt.Sprintf(`{
				"took": 11,
				"errors": false,
				"items": [
					{"create": {"_id": "%s", "status": 201, "result": "created"}},
					{"create": {"_id": "%s", "status": 201, "result": "created"}}
				]
			}`, id0.String(), id1.String())
			return newMockESResponse(http.StatusOK, []byte(respJSON)), nil
		},
	})

	limits := config.Default().IngestLimits
	svc := NewService(mockES, limits)
	mux := setupTestMux(svc, limits)

	tests := [...]struct {
		name, path, contentType string
	}{
		{name: "standard batch path x-ndjson", path: routeBatchEventsV1, contentType: platform.MediaTypeXNDJSON},
		{name: "standard batch path application/ndjson", path: routeBatchEventsV1, contentType: platform.MediaTypeNDJSON},
		{name: "api alias batch path", path: routeBatchEventsAPIV1, contentType: platform.MediaTypeXNDJSON},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tc.path, strings.NewReader(ndjson))
			req.Header.Set(platform.HeaderContentType, tc.contentType)
			rec := httptest.NewRecorder()

			mux.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Errorf("%s status = %d, want 200. Body: %s", tc.path, rec.Code, rec.Body.String())
			}

			var res BatchResult
			if err := jsonv2.UnmarshalRead(rec.Body, &res); err != nil {
				t.Fatalf("failed to decode batch response: %v", err)
			}

			assertBatchCounts(t, &res, 2, 2, 0)
			assertBatchDeliveryMetadata(t, &res, true)
		})
	}
}

func TestHandler_Batch_JSONArray_Success_200(t *testing.T) {
	t.Parallel()
	id := uuid.New()
	jsonArray := fmt.Sprintf("[%s]", makeValidEventJSON(id, ""))

	mockES := new(mockBulkClient{
		bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
			respJSON := fmt.Sprintf(`{"took": 6, "errors": false, "items": [{"create": {"_id": %q, "status": 201, "result": "created"}}]}`, id.String())
			return newMockESResponse(http.StatusOK, []byte(respJSON)), nil
		},
	})

	limits := config.Default().IngestLimits
	svc := NewService(mockES, limits)
	mux := setupTestMux(svc, limits)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, routeBatchEventsV1, strings.NewReader(jsonArray))
	req.Header.Set(platform.HeaderContentType, platform.MediaTypeJSON+"; charset=utf-8")
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusOK)
	}

	var res BatchResult
	if err := jsonv2.UnmarshalRead(rec.Body, &res); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	assertBatchCounts(t, &res, 1, 1, 0)
}

func TestHandler_Batch_UnsupportedMediaType_415(t *testing.T) {
	t.Parallel()
	limits := config.Default().IngestLimits
	svc := NewService(new(mockBulkClient), limits)
	mux := setupTestMux(svc, limits)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, routeBatchEventsV1, strings.NewReader("{}"))
	req.Header.Set(platform.HeaderContentType, testMediaAppXML)
	errResp := assertErrorResponse(t, mux, req, http.StatusUnsupportedMediaType, domain.CodeUnsupportedMediaType)
	if len(errResp.Supported) != 3 || !slices.Contains(errResp.Supported, platform.MediaTypeNDJSON) {
		t.Errorf("Supported = %v, want 3 items including %s", errResp.Supported, platform.MediaTypeNDJSON)
	}
}

func TestHandler_Batch_CountExceeded_413(t *testing.T) {
	t.Parallel()
	limits := config.Default().IngestLimits
	limits.MaxBatchItems = 500
	svc := NewService(new(mockBulkClient), limits)
	mux := setupTestMux(svc, limits)

	var ndjsonBuf bytes.Buffer
	for range 501 {
		if _, err := ndjsonBuf.WriteString(makeValidEventJSON(uuid.New(), "")); err != nil {
			t.Fatalf("failed to write payload: %v", err)
		}
		if err := ndjsonBuf.WriteByte('\n'); err != nil {
			t.Fatalf("failed to write newline: %v", err)
		}
	}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, routeBatchEventsV1, &ndjsonBuf)
	req.Header.Set(platform.HeaderContentType, platform.MediaTypeXNDJSON)
	errResp := assertErrorResponse(t, mux, req, http.StatusRequestEntityTooLarge, CodeBatchCountExceeded)
	if errResp.MaxItems != 500 {
		t.Errorf("MaxItems = %d, want 500", errResp.MaxItems)
	}
}

func TestHandler_Batch_SizeLimitExceeded_413(t *testing.T) {
	t.Parallel()
	limits := config.Default().IngestLimits
	limits.MaxBatchBytes = 500
	svc := NewService(new(mockBulkClient), limits)
	mux := setupTestMux(svc, limits)

	t.Run("known content length", func(t *testing.T) {
		t.Parallel()
		largePayload := strings.Repeat("x", 600)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, routeBatchEventsV1, strings.NewReader(largePayload))
		req.Header.Set(platform.HeaderContentType, platform.MediaTypeXNDJSON)
		req.ContentLength = int64(len(largePayload))
		errResp := assertErrorResponse(t, mux, req, http.StatusRequestEntityTooLarge, CodeBatchSizeLimitExceeded)
		if errResp.MaxBytes != 500 {
			t.Errorf("MaxBytes = %d, want 500", errResp.MaxBytes)
		}
	})

	t.Run("unknown content length enforced by MaxBytesReader", func(t *testing.T) {
		t.Parallel()
		largePayload := strings.Repeat("x", 600) + "\n"
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, routeBatchEventsV1, strings.NewReader(largePayload))
		req.Header.Set(platform.HeaderContentType, platform.MediaTypeXNDJSON)
		req.ContentLength = -1
		errResp := assertErrorResponse(t, mux, req, http.StatusRequestEntityTooLarge, CodeBatchSizeLimitExceeded)
		if errResp.MaxBytes != 500 {
			t.Errorf("MaxBytes = %d, want 500", errResp.MaxBytes)
		}
	})
}

func TestHandler_Batch_InvalidInput_400(t *testing.T) {
	t.Parallel()
	limits := config.Default().IngestLimits
	svc := NewService(new(mockBulkClient), limits)
	mux := setupTestMux(svc, limits)

	tests := [...]handlerErrorCase{
		{
			name:        "EmptyNDJSON_400",
			contentType: platform.MediaTypeXNDJSON,
			body:        "",
			wantCode:    http.StatusBadRequest,
			wantError:   CodeEmptyBatch,
		},
		{
			name:        "BrokenJSONArray_400",
			contentType: platform.MediaTypeJSON,
			body:        `[{"invalid json:`,
			wantCode:    http.StatusBadRequest,
			wantError:   domain.CodeMalformedRequestBody,
		},
	}

	runHandlerErrorCases(t, mux, routeBatchEventsV1, tests[:])
}

func TestHandler_Batch_IdempotencyKeyHeader(t *testing.T) {
	t.Parallel()
	const wantBatchID = "tok_b02"
	id := uuid.New()
	ndjson := makeValidEventJSON(id, "") + "\n"

	mockES := new(mockBulkClient{
		bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
			respJSON := fmt.Sprintf(`{"took": 3, "errors": false, "items": [{"create": {"_id": %q, "status": 201, "result": "created"}}]}`, id.String())
			return newMockESResponse(http.StatusOK, []byte(respJSON)), nil
		},
	})

	limits := config.Default().IngestLimits
	svc := NewService(mockES, limits)
	mux := setupTestMux(svc, limits)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, routeBatchEventsV1, strings.NewReader(ndjson))
	req.Header.Set(platform.HeaderContentType, platform.MediaTypeXNDJSON)
	req.Header.Set(headerIdempotencyKey, wantBatchID)
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", rec.Code)
	}

	var res BatchResult
	if err := jsonv2.UnmarshalRead(rec.Body, &res); err != nil {
		t.Fatalf("failed to decode batch response: %v", err)
	}
	if res.BatchID != wantBatchID {
		t.Errorf("BatchID = %s, want %q", res.BatchID, wantBatchID)
	}
}

func TestHandler_Concurrency_RaceDetector(t *testing.T) {
	t.Parallel()
	mockES := new(mockBulkClient{
		bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
			respJSON := `{"took": 1, "errors": false, "items": [{"create": {"_id": "00000000-0000-4000-8000-000000000001", "status": 201, "result": "created"}}]}`
			return newMockESResponse(http.StatusOK, []byte(respJSON)), nil
		},
	})

	limits := config.Default().IngestLimits
	svc := NewService(mockES, limits)
	mux := setupTestMux(svc, limits)

	const workers = 50
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			body := makeValidEventJSON(uuid.New(), "")
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, routeEventsV1, strings.NewReader(body))
			req.Header.Set(platform.HeaderContentType, platform.MediaTypeJSON)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusCreated {
				t.Errorf("concurrent single failed with status %d", rec.Code)
			}
		})

		wg.Go(func() {
			body := makeValidEventJSON(uuid.New(), "") + "\n"
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, routeBatchEventsV1, strings.NewReader(body))
			req.Header.Set(platform.HeaderContentType, platform.MediaTypeXNDJSON)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Errorf("concurrent batch failed with status %d", rec.Code)
			}
		})
	}

	wg.Wait()
}

func TestNewHandler_Defaults(t *testing.T) {
	t.Parallel()
	wantDefaults := config.Default().IngestLimits
	h := NewHandler(NewService(new(mockBulkClient), wantDefaults), config.IngestLimits{MaxBatchItems: 0, MaxBatchBytes: 0})
	if h.limits.MaxBatchItems != wantDefaults.MaxBatchItems {
		t.Errorf("expected %d items, got %d", wantDefaults.MaxBatchItems, h.limits.MaxBatchItems)
	}
	if h.limits.MaxBatchBytes != wantDefaults.MaxBatchBytes {
		t.Errorf("expected %d bytes, got %d", wantDefaults.MaxBatchBytes, h.limits.MaxBatchBytes)
	}
}

func TestHandler_WriteServiceError_AllMappings(t *testing.T) {
	t.Parallel()
	limits := config.IngestLimits{MaxBatchItems: 100, MaxBatchBytes: 1024}
	h := NewHandler(NewService(new(mockBulkClient), limits), limits)

	tests := [...]struct {
		err        error
		name       string
		wantCode   domain.ErrorCode
		wantStatus int
	}{
		{name: "unauthenticated", err: domain.ErrUnauthenticated, wantStatus: http.StatusUnauthorized, wantCode: domain.CodeMissingSubject},
		{name: "forbidden", err: domain.ErrForbidden, wantStatus: http.StatusForbidden, wantCode: domain.CodeForbidden},
		{name: "schema validation", err: domain.ErrSchemaValidation, wantStatus: http.StatusBadRequest, wantCode: domain.CodeSchemaValidation},
		{name: "index mismatch", err: domain.ErrIndexMismatch, wantStatus: http.StatusUnprocessableEntity, wantCode: domain.CodeIndexMismatch},
		{name: "batch size exceeded", err: ErrBatchSizeLimitExceeded, wantStatus: http.StatusRequestEntityTooLarge, wantCode: CodeBatchSizeLimitExceeded},
		{name: "batch count exceeded", err: ErrBatchCountExceeded, wantStatus: http.StatusRequestEntityTooLarge, wantCode: CodeBatchCountExceeded},
		{name: "empty batch", err: ErrEmptyBatch, wantStatus: http.StatusBadRequest, wantCode: CodeEmptyBatch},
		{name: "malformed request body", err: ErrMalformedRequestBody, wantStatus: http.StatusBadRequest, wantCode: domain.CodeMalformedRequestBody},
		{name: "unsupported media type", err: ErrUnsupportedMediaType, wantStatus: http.StatusUnsupportedMediaType, wantCode: domain.CodeUnsupportedMediaType},
		{name: "es backpressure", err: domain.ErrESBackpressure, wantStatus: http.StatusTooManyRequests, wantCode: domain.CodeESBackpressure},
		{name: "storage unavailable", err: domain.ErrStorageUnavailable, wantStatus: http.StatusServiceUnavailable, wantCode: CodeServiceUnavailable},
		{name: "unexpected error", err: errors.New("err_synth_internal_secret"), wantStatus: http.StatusInternalServerError, wantCode: domain.CodeInternal},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rec := httptest.NewRecorder()
			h.writeServiceError(t.Context(), rec, tc.err)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d. Body: %s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			var errResp ErrorResponse
			if err := jsonv2.UnmarshalRead(rec.Body, &errResp); err != nil {
				t.Fatalf("decode error response: %v", err)
			}
			if errResp.Code != tc.wantCode || errResp.Error != tc.wantCode {
				t.Errorf("Code=%s Error=%s, want %s", errResp.Code, errResp.Error, tc.wantCode)
			}
			if strings.Contains(rec.Body.String(), "err_synth_internal_secret") {
				t.Errorf("internal error leaked in HTTP response: %s", rec.Body.String())
			}
		})
	}
}

type handlerServiceErrorCase struct {
	esClient              BulkClient
	validator             AccessValidator
	name, body, subjectID string
	wantCode              domain.ErrorCode
	wantStatus            int
}

func runHandlerServiceErrorCases(t *testing.T, limits config.IngestLimits, route, contentType string, cases []handlerServiceErrorCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var svc *Service
			if tc.validator != nil {
				svc = NewService(tc.esClient, limits, tc.validator)
			} else {
				svc = NewService(tc.esClient, limits)
			}
			mux := setupTestMux(svc, limits)
			ctx := t.Context()
			if tc.subjectID != "" {
				ctx = platform.ContextWithSubjectID(ctx, tc.subjectID)
			}
			req := httptest.NewRequestWithContext(ctx, http.MethodPost, route, strings.NewReader(tc.body))
			req.Header.Set(platform.HeaderContentType, contentType)
			assertErrorResponse(t, mux, req, tc.wantStatus, tc.wantCode)
		})
	}
}

func TestHandler_SingleEvent_ErrorMappings(t *testing.T) {
	t.Parallel()
	limits := config.IngestLimits{MaxBatchItems: 100, MaxBatchBytes: 2048}
	validBody := makeValidEventJSON(uuid.New(), "")

	tests := [...]handlerServiceErrorCase{
		{
			name:       "unauthenticated 401",
			body:       validBody,
			validator:  new(mockValidator{}),
			wantStatus: http.StatusUnauthorized,
			wantCode:   domain.CodeMissingSubject,
		},
		{
			name:      "forbidden 403",
			body:      validBody,
			subjectID: testSubjectTok01,
			validator: new(mockValidator{
				valFn: func(_ context.Context, _, _, _ string) error { return domain.ErrForbidden },
			}),
			wantStatus: http.StatusForbidden,
			wantCode:   domain.CodeForbidden,
		},
		{
			name:      "index mismatch 422",
			body:      validBody,
			subjectID: testSubjectTok01,
			validator: new(mockValidator{
				valFn: func(_ context.Context, _, _, _ string) error { return domain.ErrIndexMismatch },
			}),
			wantStatus: http.StatusUnprocessableEntity,
			wantCode:   domain.CodeIndexMismatch,
		},
		{
			name: "storage unavailable 503",
			body: validBody,
			esClient: new(mockBulkClient{
				bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
					return newMockESResponse(http.StatusServiceUnavailable, []byte("es_node_secret")), nil
				},
			}),
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   CodeServiceUnavailable,
		},
		{
			name: "unexpected error 500",
			body: validBody,
			esClient: new(mockBulkClient{
				bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
					return newMockESResponse(http.StatusOK, []byte("not-json")), nil
				},
			}),
			wantStatus: http.StatusInternalServerError,
			wantCode:   domain.CodeInternal,
		},
	}

	runHandlerServiceErrorCases(t, limits, routeEventsV1, platform.MediaTypeJSON, tests[:])

	smallLimits := config.IngestLimits{MaxBatchItems: 100, MaxBatchBytes: 1024}

	t.Run("content length header exceeds limit", func(t *testing.T) {
		t.Parallel()
		mux := setupTestMux(NewService(new(mockBulkClient), smallLimits), smallLimits)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, routeEventsV1, strings.NewReader(`{}`))
		req.Header.Set(platform.HeaderContentType, platform.MediaTypeJSON)
		req.ContentLength = 2000
		assertErrorResponse(t, mux, req, http.StatusRequestEntityTooLarge, CodeBatchSizeLimitExceeded)
	})

	t.Run("body bytes exceeds limit", func(t *testing.T) {
		t.Parallel()
		mux := setupTestMux(NewService(new(mockBulkClient), smallLimits), smallLimits)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, routeEventsV1, strings.NewReader(strings.Repeat("x", 2000)))
		req.Header.Set(platform.HeaderContentType, platform.MediaTypeJSON)
		req.ContentLength = -1
		assertErrorResponse(t, mux, req, http.StatusRequestEntityTooLarge, CodeBatchSizeLimitExceeded)
	})
}

func TestHandler_Batch_ErrorMappings(t *testing.T) {
	t.Parallel()
	limits := config.IngestLimits{MaxBatchItems: 2, MaxBatchBytes: 2048}
	validNDJSON := makeValidEventJSON(uuid.New(), "") + "\n"

	tests := [...]handlerServiceErrorCase{
		{
			name:       "unauthenticated 401",
			body:       validNDJSON,
			validator:  new(mockValidator{}),
			wantStatus: http.StatusUnauthorized,
			wantCode:   domain.CodeMissingSubject,
		},
		{
			name:      "forbidden 403",
			body:      validNDJSON,
			subjectID: testSubjectTok01,
			validator: new(mockValidator{
				valFn: func(_ context.Context, _, _, _ string) error { return domain.ErrForbidden },
			}),
			wantStatus: http.StatusForbidden,
			wantCode:   domain.CodeForbidden,
		},
		{
			name:       "batch count exceeded",
			body:       validNDJSON + validNDJSON + validNDJSON,
			wantStatus: http.StatusRequestEntityTooLarge,
			wantCode:   CodeBatchCountExceeded,
		},
		{
			name: "storage unavailable",
			body: validNDJSON,
			esClient: new(mockBulkClient{
				bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
					return newMockESResponse(http.StatusServiceUnavailable, []byte("es_down")), nil
				},
			}),
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   CodeServiceUnavailable,
		},
		{
			name: "unexpected error",
			body: validNDJSON,
			esClient: new(mockBulkClient{
				bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
					return newMockESResponse(http.StatusOK, []byte("not-json")), nil
				},
			}),
			wantStatus: http.StatusInternalServerError,
			wantCode:   domain.CodeInternal,
		},
	}

	runHandlerServiceErrorCases(t, limits, routeBatchEventsV1, platform.MediaTypeXNDJSON, tests[:])

	t.Run("batch content length header exceeds limit", func(t *testing.T) {
		t.Parallel()
		mux := setupTestMux(NewService(new(mockBulkClient), limits), limits)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, routeBatchEventsV1, strings.NewReader(`{}`))
		req.Header.Set(platform.HeaderContentType, platform.MediaTypeXNDJSON)
		req.ContentLength = 5000
		assertErrorResponse(t, mux, req, http.StatusRequestEntityTooLarge, CodeBatchSizeLimitExceeded)
	})
}

func TestHandler_ZapLogging_PayloadRedaction(t *testing.T) {
	t.Parallel()
	id1 := uuid.New()
	id2 := uuid.New()
	eventJSON := fmt.Sprintf(
		`{"event_id":%q,"timestamp":%q,"logical_index_id":%q,"tenant_id":%q,"service":%q,"severity":"INFO","event_code":%q,"message":"tok_redacted_01 tok_marker_02","payload":{"k01":"v01"},"host":%q,"trace_id":%q}`,
		id1.String(), testTimestamp01, testIndexTok01, testTenantTok01, testServiceTok01, testEventCodeTok01, testHostTok01, testTraceTok01,
	)
	batchJSON := fmt.Sprintf(
		`{"event_id":%q,"timestamp":%q,"logical_index_id":%q,"tenant_id":%q,"service":%q,"severity":"INFO","event_code":%q,"message":"tok_redacted_01 tok_marker_02","payload":{"k01":"v01"},"host":%q,"trace_id":%q}`,
		id2.String(), testTimestamp01, testIndexTok01, testTenantTok01, testServiceTok01, testEventCodeTok01, testHostTok01, testTraceTok01,
	)
	forbidden := [...]string{"tok_redacted_01", "tok_marker_02"}

	var logBuf bytes.Buffer
	logger, lErr := platform.NewLoggerWithOptions(platform.LogOptions{
		Writer:    &logBuf,
		Level:     "info",
		AddSource: true,
	})
	if lErr != nil {
		t.Fatalf("NewLoggerWithOptions failed: %v", lErr)
	}

	limits := config.Default().IngestLimits
	mockES := new(mockBulkClient{
		bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
			respJSON := fmt.Sprintf(`{"took": 12, "errors": false, "items": [{"create": {"_id": %q, "status": 201, "result": "created"}}]}`, id1.String())
			return newMockESResponse(http.StatusOK, []byte(respJSON)), nil
		},
	})
	svc := NewService(mockES, limits)
	r := setupTestMux(svc, limits, logger)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, routeEventsV1, strings.NewReader(eventJSON))
	req.Header.Set(platform.HeaderContentType, platform.MediaTypeJSON)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("unexpected status: %d (%s)", rec.Code, rec.Body.String())
	}

	batchReq := httptest.NewRequestWithContext(t.Context(), http.MethodPost, routeBatchEventsV1, strings.NewReader(batchJSON+"\n"))
	batchReq.Header.Set(platform.HeaderContentType, platform.MediaTypeXNDJSON)
	batchRec := httptest.NewRecorder()
	r.ServeHTTP(batchRec, batchReq)

	if batchRec.Code != http.StatusOK {
		t.Fatalf("unexpected batch status: %d (%s)", batchRec.Code, batchRec.Body.String())
	}

	errReq := httptest.NewRequestWithContext(t.Context(), http.MethodPost, routeEventsV1, strings.NewReader("tok_bad"))
	errReq.Header.Set(platform.HeaderContentType, testMediaTextPlain)
	errRec := httptest.NewRecorder()
	r.ServeHTTP(errRec, errReq)

	if errRec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("unexpected error status: %d", errRec.Code)
	}

	rawLogs := logBuf.String()
	lines := strings.Split(strings.TrimSpace(rawLogs), "\n")
	if len(lines) < 3 {
		t.Fatalf("expected at least 3 log entries, got %d (%s)", len(lines), rawLogs)
	}

	for _, forb := range forbidden {
		if strings.Contains(rawLogs, forb) {
			t.Fatalf("INV-AUTH-003 violation: raw event payload %q found in zap logs:\n%s", forb, rawLogs)
		}
	}
}

func TestHandler_StreamingReaders_IOTest(t *testing.T) {
	t.Parallel()
	limits := config.Default().IngestLimits
	eventID := uuid.New()
	eventJSON := makeValidEventJSON(eventID, "")

	tests := [...]struct {
		reader                  io.Reader
		name, path, contentType string
		wantCode                int
	}{
		{
			name:        "single event with iotest.ErrReader returns 400",
			path:        routeEventsV1,
			contentType: platform.MediaTypeJSON,
			reader:      iotest.ErrReader(io.ErrUnexpectedEOF),
			wantCode:    http.StatusBadRequest,
		},
		{
			name:        "single event with iotest.OneByteReader succeeds 201",
			path:        routeEventsV1,
			contentType: platform.MediaTypeJSON,
			reader:      iotest.OneByteReader(strings.NewReader(eventJSON)),
			wantCode:    http.StatusCreated,
		},
		{
			name:        "single event with iotest.DataErrReader succeeds 201",
			path:        routeEventsV1,
			contentType: platform.MediaTypeJSON,
			reader:      iotest.DataErrReader(strings.NewReader(eventJSON)),
			wantCode:    http.StatusCreated,
		},
		{
			name:        "batch NDJSON with iotest.ErrReader returns 400",
			path:        routeBatchEventsV1,
			contentType: platform.MediaTypeXNDJSON,
			reader:      iotest.ErrReader(io.ErrUnexpectedEOF),
			wantCode:    http.StatusBadRequest,
		},
		{
			name:        "batch NDJSON with iotest.OneByteReader succeeds 200",
			path:        routeBatchEventsV1,
			contentType: platform.MediaTypeXNDJSON,
			reader:      iotest.OneByteReader(strings.NewReader(eventJSON + "\n")),
			wantCode:    http.StatusOK,
		},
		{
			name:        "batch NDJSON with iotest.DataErrReader succeeds 200",
			path:        routeBatchEventsV1,
			contentType: platform.MediaTypeXNDJSON,
			reader:      iotest.DataErrReader(strings.NewReader(eventJSON + "\n")),
			wantCode:    http.StatusOK,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mockES := new(mockBulkClient{
				bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
					respJSON := fmt.Sprintf(`{"took": 1, "errors": false, "items": [{"create": {"_id": %q, "status": 201, "result": "created"}}]}`, eventID.String())
					return newMockESResponse(http.StatusOK, []byte(respJSON)), nil
				},
			})

			mux := setupTestMux(NewService(mockES, limits), limits)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tc.path, tc.reader)
			req.Header.Set(platform.HeaderContentType, tc.contentType)
			rec := httptest.NewRecorder()

			mux.ServeHTTP(rec, req)

			if rec.Code != tc.wantCode {
				t.Errorf("%s returned status %d, want %d (body: %s)", tc.name, rec.Code, tc.wantCode, rec.Body.String())
			}
		})
	}
}
