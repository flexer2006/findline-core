package ingest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/elastic/go-elasticsearch/v9/esapi"

	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/platform"
)

func TestIngestBatch_NDJSON_AllValid(t *testing.T) {
	t.Parallel()
	id1 := uuid.New()
	id2 := uuid.New()
	ndjson := buildNDJSONLines(t, makeValidEventJSON(id1, ""), makeValidEventJSON(id2, ""))

	mockClient := new(mockBulkClient{
		bulkFunc: func(_ context.Context, body io.Reader, _, _ string) (*esapi.Response, error) {
			bodyBytes, rErr := io.ReadAll(body)
			if rErr != nil {
				t.Errorf("io.ReadAll failed: %v", rErr)
			}
			if !bytes.Contains(bodyBytes, []byte(id1.String())) || !bytes.Contains(bodyBytes, []byte(id2.String())) {
				t.Errorf("body missing event IDs: %s", string(bodyBytes))
			}
			respJSON := fmt.Sprintf(`{
				"took": 12,
				"errors": false,
				"items": [
					{"create": {"_id": "%s", "status": 201, "result": "created"}},
					{"create": {"_id": "%s", "status": 201, "result": "created"}}
				]
			}`, id1.String(), id2.String())
			return newMockESResponse(http.StatusOK, []byte(respJSON)), nil
		},
	})

	svc := NewService(mockClient, config.Default().IngestLimits)
	res, err := svc.IngestBatch(t.Context(), platform.MediaTypeXNDJSON, strings.NewReader(ndjson))
	if err != nil {
		t.Fatalf("IngestBatch failed: %v", err)
	}

	assertBatchCounts(t, res, 2, 2, 0)
	assertBatchDeliveryMetadata(t, res, true)
	if len(res.Items) != 2 {
		t.Fatalf("Items len = %d, want 2", len(res.Items))
	}
	for i := range 2 {
		if res.Items[i].Status != http.StatusCreated || res.Items[i].Action != ActionCreated {
			t.Errorf("Item %d status = %d, action = %s", i, res.Items[i].Status, res.Items[i].Action)
		}
	}
}

func TestIngestBatch_JSONArray_AllValid(t *testing.T) {
	t.Parallel()
	id1 := uuid.New()
	id2 := uuid.New()
	jsonArray := fmt.Sprintf("[%s, %s]", makeValidEventJSON(id1, ""), makeValidEventJSON(id2, ""))

	mockClient := new(mockBulkClient{
		bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
			respJSON := fmt.Sprintf(`{
				"took": 8,
				"errors": false,
				"items": [
					{"create": {"_id": "%s", "status": 201, "result": "created"}},
					{"create": {"_id": "%s", "status": 201, "result": "created"}}
				]
			}`, id1.String(), id2.String())
			return newMockESResponse(http.StatusOK, []byte(respJSON)), nil
		},
	})

	svc := NewService(mockClient, config.Default().IngestLimits)
	res, err := svc.IngestBatch(t.Context(), platform.MediaTypeJSON, strings.NewReader(jsonArray))
	if err != nil {
		t.Fatalf("IngestBatch JSON array failed: %v", err)
	}

	assertBatchCounts(t, res, 2, 2, 0)
	assertBatchDeliveryMetadata(t, res, true)
}

func TestIngestBatch_PartialFailure_TEST_INGEST_001(t *testing.T) {
	t.Parallel()
	id0 := uuid.New()
	id1 := uuid.New()
	id2 := uuid.New()

	item0JSON := makeValidEventJSON(id0, "")
	item1JSON := fmt.Sprintf(
		`{"event_id":%q,"timestamp":%q,"logical_index_id":%q,"tenant_id":%q,"service":%q,"severity":"INVALID_SEV","event_code":%q,"message":"msg_x02","payload":{"k01":2},"host":%q,"trace_id":%q}`,
		id1.String(), testTimestamp02, testIndexTok01, testTenantTok01, testServiceTok01, testEventCodeTok02, testHostTok01, testTraceTok02,
	)
	item2JSON := makeValidEventJSON(id2, "")

	ndjson := buildNDJSONLines(t, item0JSON, item1JSON, item2JSON)

	mockClient := new(mockBulkClient{
		bulkFunc: func(_ context.Context, body io.Reader, _, _ string) (*esapi.Response, error) {
			bodyBytes, rErr := io.ReadAll(body)
			if rErr != nil {
				t.Errorf("io.ReadAll failed: %v", rErr)
			}
			if bytes.Contains(bodyBytes, []byte(id1.String())) {
				t.Errorf("ES bulk received invalid item 1 ID %s", id1.String())
			}
			respJSON := fmt.Sprintf(`{
				"took": 15,
				"errors": false,
				"items": [
					{"create": {"_id": "%s", "status": 201, "result": "created"}},
					{"create": {"_id": "%s", "status": 201, "result": "created"}}
				]
			}`, id0.String(), id2.String())
			return newMockESResponse(http.StatusOK, []byte(respJSON)), nil
		},
	})

	svc := NewService(mockClient, config.Default().IngestLimits)
	res, err := svc.IngestBatch(t.Context(), platform.MediaTypeXNDJSON, strings.NewReader(ndjson))
	if err != nil {
		t.Fatalf("IngestBatch partial failure failed: %v", err)
	}

	assertBatchCounts(t, res, 3, 2, 1)
	assertBatchDeliveryMetadata(t, res, true)

	if res.Items[0].Index != 0 || res.Items[0].EventID != id0.String() || res.Items[0].Status != http.StatusCreated || res.Items[0].Action != ActionCreated {
		t.Errorf("Item 0 mismatch: %+v", res.Items[0])
	}
	if res.Items[1].Index != 1 || res.Items[1].EventID != id1.String() || res.Items[1].Status != http.StatusBadRequest || res.Items[1].Action != ActionRejected {
		t.Errorf("Item 1 mismatch: %+v", res.Items[1])
	}
	if res.Items[1].Error == nil || res.Items[1].Error.Code != domain.CodeSchemaValidation {
		t.Errorf("Item 1 Error code = %v, want %s", res.Items[1].Error, domain.CodeSchemaValidation)
	}
	if res.Items[2].Index != 2 || res.Items[2].EventID != id2.String() || res.Items[2].Status != http.StatusCreated || res.Items[2].Action != ActionCreated {
		t.Errorf("Item 2 mismatch: %+v", res.Items[2])
	}
}

func TestIngestBatch_AllItemsInvalid_NoESCall(t *testing.T) {
	t.Parallel()
	invalidNDJSON := `{"event_id": "tok_bad_1"}` + "\n" + `{"event_id": "tok_bad_2"}` + "\n"
	mockClient := new(mockBulkClient{
		bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
			t.Error("Bulk should not be called when all items are invalid")
			return nil, errors.New("unexpected bulk call")
		},
	})

	svc := NewService(mockClient, config.Default().IngestLimits)
	res, err := svc.IngestBatch(t.Context(), platform.MediaTypeXNDJSON, strings.NewReader(invalidNDJSON))
	if err != nil {
		t.Fatalf("IngestBatch should return result even if all items fail validation: %v", err)
	}

	assertBatchCounts(t, res, 2, 0, 2)
	assertBatchDeliveryMetadata(t, res, false)
}

func TestIngestBatch_Deduplication_409(t *testing.T) {
	t.Parallel()
	id0 := uuid.New()
	id1 := uuid.New()
	ndjson := buildNDJSONLines(t, makeValidEventJSON(id0, ""), makeValidEventJSON(id1, ""))

	mockClient := new(mockBulkClient{
		bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
			respJSON := fmt.Sprintf(`{
				"took": 10,
				"errors": true,
				"items": [
					{"create": {"_id": "%s", "status": 201, "result": "created"}},
					{"create": {"_id": "%s", "status": 409, "error": {"type": "version_conflict_engine_exception", "reason": "doc exists"}}}
				]
			}`, id0.String(), id1.String())
			return newMockESResponse(http.StatusOK, []byte(respJSON)), nil
		},
	})

	svc := NewService(mockClient, config.Default().IngestLimits)
	res, err := svc.IngestBatch(t.Context(), platform.MediaTypeXNDJSON, strings.NewReader(ndjson))
	if err != nil {
		t.Fatalf("IngestBatch deduplication failed: %v", err)
	}

	assertBatchCounts(t, res, 2, 2, 0)
	if res.Items[1].Status != http.StatusConflict || res.Items[1].Action != ActionDeduplicated || res.Items[1].Error != nil {
		t.Errorf("Item 1 deduplication status = %d, action = %s, error = %v", res.Items[1].Status, res.Items[1].Action, res.Items[1].Error)
	}
}

func TestIngestBatch_Boundary_0Items(t *testing.T) {
	t.Parallel()
	tests := [...]struct {
		name, mediaType, body string
	}{
		{name: "empty NDJSON", mediaType: platform.MediaTypeXNDJSON, body: ""},
		{name: "empty JSON array", mediaType: platform.MediaTypeJSON, body: "[]"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			svc := NewService(new(mockBulkClient), config.Default().IngestLimits)
			_, err := svc.IngestBatch(t.Context(), tc.mediaType, strings.NewReader(tc.body))
			if !errors.Is(err, ErrEmptyBatch) {
				t.Errorf("expected ErrEmptyBatch, got: %v", err)
			}
		})
	}
}

func TestIngestBatch_Boundary_500Items_Success(t *testing.T) {
	t.Parallel()
	const itemCount = 500
	limits := config.Default().IngestLimits
	limits.MaxBatchItems = itemCount

	var ndjsonBuf bytes.Buffer
	itemsResp := make([]string, itemCount)
	for i := range itemCount {
		id := uuid.New()
		if _, err := ndjsonBuf.WriteString(makeValidEventJSON(id, "")); err != nil {
			t.Fatalf("failed to write payload: %v", err)
		}
		if err := ndjsonBuf.WriteByte('\n'); err != nil {
			t.Fatalf("failed to write newline: %v", err)
		}
		itemsResp[i] = fmt.Sprintf(`{"create": {"_id": %q, "status": 201, "result": "created"}}`, id.String())
	}

	mockClient := new(mockBulkClient{
		bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
			respJSON := fmt.Sprintf(`{
				"took": 45,
				"errors": false,
				"items": [%s]
			}`, strings.Join(itemsResp, ","))
			return newMockESResponse(http.StatusOK, []byte(respJSON)), nil
		},
	})

	svc := NewService(mockClient, limits)
	res, err := svc.IngestBatch(t.Context(), platform.MediaTypeXNDJSON, &ndjsonBuf)
	if err != nil {
		t.Fatalf("IngestBatch 500 items failed: %v", err)
	}

	assertBatchCounts(t, res, itemCount, itemCount, 0)
}

func TestIngestBatch_Boundary_501Items_CountExceeded(t *testing.T) {
	t.Parallel()
	limits := config.Default().IngestLimits
	limits.MaxBatchItems = 500

	var ndjsonBuf bytes.Buffer
	for range 501 {
		if _, err := ndjsonBuf.WriteString(makeValidEventJSON(uuid.New(), "")); err != nil {
			t.Fatalf("failed to write payload: %v", err)
		}
		if err := ndjsonBuf.WriteByte('\n'); err != nil {
			t.Fatalf("failed to write newline: %v", err)
		}
	}

	mockClient := new(mockBulkClient{
		bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
			t.Error("Bulk should not be called when batch count exceeded")
			return nil, errors.New("unexpected bulk call")
		},
	})

	svc := NewService(mockClient, limits)
	_, err := svc.IngestBatch(t.Context(), platform.MediaTypeXNDJSON, &ndjsonBuf)
	if !errors.Is(err, ErrBatchCountExceeded) {
		t.Errorf("expected ErrBatchCountExceeded, got: %v", err)
	}
}

func TestIngestBatch_Boundary_SizeLimitExceeded(t *testing.T) {
	t.Parallel()
	limits := config.Default().IngestLimits
	limits.MaxBatchBytes = 1000

	largePayload := strings.Repeat("x", 1500)
	svc := NewService(new(mockBulkClient), limits)

	_, err := svc.IngestBatch(t.Context(), platform.MediaTypeXNDJSON, strings.NewReader(largePayload))
	if !errors.Is(err, ErrBatchSizeLimitExceeded) {
		t.Errorf("expected ErrBatchSizeLimitExceeded, got: %v", err)
	}
}

func TestIngestBatch_IdempotencyKeyContext(t *testing.T) {
	t.Parallel()
	const wantBatchID = "tok_b01"
	id := uuid.New()
	ndjson := makeValidEventJSON(id, "") + "\n"

	mockClient := new(mockBulkClient{
		bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
			respJSON := fmt.Sprintf(`{
				"took": 4,
				"errors": false,
				"items": [{"create": {"_id": "%s", "status": 201, "result": "created"}}]
			}`, id.String())
			return newMockESResponse(http.StatusOK, []byte(respJSON)), nil
		},
	})

	svc := NewService(mockClient, config.Default().IngestLimits)
	ctx := WithBatchID(t.Context(), wantBatchID)

	res, err := svc.IngestBatch(ctx, platform.MediaTypeXNDJSON, strings.NewReader(ndjson))
	if err != nil {
		t.Fatalf("IngestBatch failed: %v", err)
	}

	if res.BatchID != wantBatchID {
		t.Errorf("BatchID = %s, want %s", res.BatchID, wantBatchID)
	}
}

func TestIngestBatch_ValidationAndOwnership(t *testing.T) {
	t.Parallel()
	validNDJSON := makeValidEventJSON(uuid.New(), "") + "\n"

	t.Run("unsupported media type", func(t *testing.T) {
		t.Parallel()
		svc := NewService(new(mockBulkClient), config.Default().IngestLimits)
		_, err := svc.IngestBatch(t.Context(), testMediaTextPlain, strings.NewReader("tok_raw"))
		if !errors.Is(err, ErrUnsupportedMediaType) {
			t.Errorf("expected ErrUnsupportedMediaType, got %v", err)
		}
	})

	t.Run("validator storage unavailable aborts batch", func(t *testing.T) {
		t.Parallel()
		v := new(mockValidator{
			valFn: func(_ context.Context, _, _, _ string) error {
				return domain.ErrStorageUnavailable
			},
		})
		svc := NewService(new(mockBulkClient), config.Default().IngestLimits, v)
		ctx := platform.ContextWithSubjectID(t.Context(), testSubjectTok01)
		_, err := svc.IngestBatch(ctx, platform.MediaTypeXNDJSON, strings.NewReader(validNDJSON))
		if !errors.Is(err, domain.ErrStorageUnavailable) {
			t.Errorf("expected ErrStorageUnavailable, got %v", err)
		}
	})

	t.Run("missing subject returns ErrUnauthenticated and skips ES", func(t *testing.T) {
		t.Parallel()
		v := new(mockValidator{})
		mockClient := new(mockBulkClient{
			bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
				t.Error("Bulk must not be called when unauthenticated")
				return nil, errors.New("unexpected bulk call")
			},
		})
		svc := NewService(mockClient, config.Default().IngestLimits, v)
		_, err := svc.IngestBatch(t.Context(), platform.MediaTypeXNDJSON, strings.NewReader(validNDJSON))
		if !errors.Is(err, domain.ErrUnauthenticated) {
			t.Errorf("expected ErrUnauthenticated, got %v", err)
		}
	})

	t.Run("validator forbidden aborts batch fail-closed with zero ES calls", func(t *testing.T) {
		t.Parallel()
		ndjson := buildNDJSONLines(t,
			makeValidEventJSONForTarget(uuid.New(), "", testTenantTok01, testIndexTok01),
			makeValidEventJSONForTarget(uuid.New(), "", testTenantTok02, testIndexTok02),
		)
		v := new(mockValidator{
			valFn: func(_ context.Context, subjectID, tenantID, _ string) error {
				if subjectID != testSubjectTok01 {
					t.Errorf("subjectID = %q, want %q", subjectID, testSubjectTok01)
				}
				if tenantID == testTenantTok02 {
					return domain.ErrForbidden
				}
				return nil
			},
		})
		mockClient := new(mockBulkClient{
			bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
				t.Error("Bulk must not be called when any item in batch is forbidden")
				return nil, errors.New("unexpected bulk call")
			},
		})
		svc := NewService(mockClient, config.Default().IngestLimits, v)
		ctx := platform.ContextWithSubjectID(t.Context(), testSubjectTok01)
		_, err := svc.IngestBatch(ctx, platform.MediaTypeXNDJSON, strings.NewReader(ndjson))
		if !errors.Is(err, domain.ErrForbidden) {
			t.Errorf("expected ErrForbidden, got %v", err)
		}
	})

	t.Run("validator single-pair index mismatch sets 422 item status", func(t *testing.T) {
		t.Parallel()
		v := new(mockValidator{
			valFn: func(_ context.Context, _, _, _ string) error {
				return domain.ErrIndexMismatch
			},
		})
		svc := NewService(new(mockBulkClient), config.Default().IngestLimits, v)
		ctx := platform.ContextWithSubjectID(t.Context(), testSubjectTok01)
		res, err := svc.IngestBatch(ctx, platform.MediaTypeXNDJSON, strings.NewReader(validNDJSON))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res.FailedItems != 1 || res.Items[0].Status != http.StatusUnprocessableEntity || res.Items[0].Error.Code != domain.CodeIndexMismatch {
			t.Errorf("expected 422 %s, got %+v", domain.CodeIndexMismatch, res.Items[0])
		}
	})

	t.Run("validator multi-pair partial ownership mismatch routes only valid events", func(t *testing.T) {
		t.Parallel()
		id1 := uuid.New()
		id2 := uuid.New()
		ndjson := buildNDJSONLines(t,
			makeValidEventJSONForTarget(id1, "", testTenantTok01, testIndexTok01),
			makeValidEventJSONForTarget(id2, "", testTenantTok02, testIndexTok02),
		)

		var valCalls atomic.Int32
		v := new(mockValidator{
			valFn: func(_ context.Context, subjectID, _, idx string) error {
				valCalls.Add(1)
				if subjectID != testSubjectTok01 {
					t.Errorf("subjectID = %q, want %q", subjectID, testSubjectTok01)
				}
				if idx == testIndexTok02 {
					return domain.ErrIndexMismatch
				}
				return nil
			},
		})
		mockClient := new(mockBulkClient{
			bulkFunc: func(_ context.Context, body io.Reader, _, _ string) (*esapi.Response, error) {
				raw, rErr := io.ReadAll(body)
				if rErr != nil {
					return nil, rErr
				}
				if bytes.Contains(raw, []byte(id2.String())) {
					t.Errorf("unauthorized event %s must not reach ES", id2.String())
				}
				respJSON := fmt.Sprintf(`{"took": 3, "errors": false, "items": [{"create": {"_id": %q, "status": 201}}]}`, id1.String())
				return newMockESResponse(http.StatusOK, []byte(respJSON)), nil
			},
		})

		svc := NewService(mockClient, config.Default().IngestLimits, v)
		ctx := platform.ContextWithSubjectID(t.Context(), testSubjectTok01)
		res, err := svc.IngestBatch(ctx, platform.MediaTypeXNDJSON, strings.NewReader(ndjson))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got := valCalls.Load(); got != 2 {
			t.Errorf("validator calls = %d, want 2", got)
		}
		assertBatchCounts(t, res, 2, 1, 1)
		if res.Items[0].Status != http.StatusCreated {
			t.Errorf("item 0 status = %d, want 201", res.Items[0].Status)
		}
		if res.Items[1].Status != http.StatusUnprocessableEntity || res.Items[1].Error == nil || res.Items[1].Error.Code != domain.CodeIndexMismatch {
			t.Errorf("item 1 = %+v, want 422 %s", res.Items[1], domain.CodeIndexMismatch)
		}
	})

	t.Run("validator multi-pair storage unavailable aborts batch", func(t *testing.T) {
		t.Parallel()
		ndjson := buildNDJSONLines(t,
			makeValidEventJSONForTarget(uuid.New(), "", testTenantTok01, testIndexTok01),
			makeValidEventJSONForTarget(uuid.New(), "", testTenantTok02, testIndexTok02),
		)
		v := new(mockValidator{
			valFn: func(_ context.Context, _, _, idx string) error {
				if idx == testIndexTok02 {
					return domain.ErrStorageUnavailable
				}
				return nil
			},
		})
		svc := NewService(new(mockBulkClient), config.Default().IngestLimits, v)
		ctx := platform.ContextWithSubjectID(t.Context(), testSubjectTok01)
		_, err := svc.IngestBatch(ctx, platform.MediaTypeXNDJSON, strings.NewReader(ndjson))
		if !errors.Is(err, domain.ErrStorageUnavailable) {
			t.Errorf("expected ErrStorageUnavailable, got %v", err)
		}
	})

	t.Run("per-item bulk responses with 429, error type, index key, and took=0", func(t *testing.T) {
		t.Parallel()
		id1 := uuid.New()
		id2 := uuid.New()
		id3 := uuid.New()
		threeNDJSON := buildNDJSONLines(t, makeValidEventJSON(id1, ""), makeValidEventJSON(id2, ""), makeValidEventJSON(id3, ""))

		mockClient := new(mockBulkClient{
			bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
				respJSON := fmt.Sprintf(`{
					"took": 0,
					"errors": true,
					"items": [
						{"index": {"_id": "%s", "status": 200}},
						{"create": {"_id": "%s", "status": 429, "error": {"type": "es_rejected_execution_exception", "reason": "queue saturated"}}},
						{"create": {"_id": "%s", "status": 500, "error": {"type": "mapper_parsing_exception", "reason": "mapping error"}}}
					]
				}`, id1.String(), id2.String(), id3.String())
				return newMockESResponse(http.StatusOK, []byte(respJSON)), nil
			},
		})
		svc := NewService(mockClient, config.Default().IngestLimits)
		res, err := svc.IngestBatch(t.Context(), platform.MediaTypeXNDJSON, strings.NewReader(threeNDJSON))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		assertBatchCounts(t, res, 3, 1, 2)
		if res.Items[1].Status != http.StatusTooManyRequests || res.Items[1].Error.Code != domain.CodeESBackpressure {
			t.Errorf("item 1 status = %d, error code = %v", res.Items[1].Status, res.Items[1].Error)
		}
		if res.Items[2].Status != http.StatusInternalServerError || res.Items[2].Error.Code != "mapper_parsing_exception" {
			t.Errorf("item 2 status = %d, error code = %v", res.Items[2].Status, res.Items[2].Error)
		}
	})
}

func TestIngestBatch_LimitsEnforced(t *testing.T) {
	t.Parallel()

	schemaLimitTests := [...]struct {
		name   string
		limits config.IngestLimits
	}{
		{
			name:   "max message length enforced per item",
			limits: config.IngestLimits{MaxMessageLength: 4},
		},
		{
			name:   "max payload properties enforced per item",
			limits: config.IngestLimits{MaxPayloadProperties: 1},
		},
	}

	for _, tc := range schemaLimitTests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			svc := NewService(new(mockBulkClient), tc.limits)
			res, err := svc.IngestBatch(t.Context(), platform.MediaTypeXNDJSON, strings.NewReader(makeValidEventJSON(uuid.New(), "")+"\n"))
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			assertBatchCounts(t, res, 1, 0, 1)
			if res.Items[0].Error == nil || res.Items[0].Error.Code != domain.CodeSchemaValidation {
				t.Errorf("expected schema validation rejection, got %+v", res.Items[0])
			}
		})
	}

	t.Run("request timeout attaches deadline to bulk context", func(t *testing.T) {
		t.Parallel()
		limits := config.Default().IngestLimits
		limits.RequestTimeout = 250 * time.Millisecond

		var sawDeadline bool
		mockClient := new(mockBulkClient{
			bulkFunc: func(ctx context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
				_, sawDeadline = ctx.Deadline()
				return newMockESResponse(http.StatusOK, []byte(`{"took":1,"errors":false,"items":[{"create":{"status":201}}]}`)), nil
			},
		})
		svc := NewService(mockClient, limits)
		if _, err := svc.IngestBatch(t.Context(), platform.MediaTypeXNDJSON, strings.NewReader(makeValidEventJSON(uuid.New(), "")+"\n")); err != nil {
			t.Fatalf("IngestBatch failed: %v", err)
		}
		if !sawDeadline {
			t.Error("expected context deadline derived from RequestTimeout")
		}
	})
}

func TestScanJSONArray_Errors(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		targetErr   error
		name, input string
		maxBytes    int64
		maxCount    int
	}{
		{
			name:      "not starting with bracket",
			input:     `"tok"`,
			targetErr: ErrMalformedRequestBody,
			maxBytes:  1024,
			maxCount:  10,
		},
		{
			name:      "item decode failure",
			input:     `[{invalid json}]`,
			targetErr: ErrMalformedRequestBody,
			maxBytes:  1024,
			maxCount:  10,
		},
		{
			name:      "missing closing bracket",
			input:     `[{"a":1}`,
			targetErr: ErrMalformedRequestBody,
			maxBytes:  1024,
			maxCount:  10,
		},
		{
			name:      "byte limit exceeded in array",
			input:     `[{"a":"` + strings.Repeat("x", 20) + `"}]`,
			targetErr: ErrBatchSizeLimitExceeded,
			maxBytes:  10,
			maxCount:  10,
		},
		{
			name:      "token not closing bracket",
			input:     `[{"a":1} 2]`,
			targetErr: ErrMalformedRequestBody,
			maxBytes:  1024,
			maxCount:  10,
		},
		{
			name:      "array count exceeded",
			input:     `[{"a":1}, {"b":2}]`,
			targetErr: ErrBatchCountExceeded,
			maxBytes:  1024,
			maxCount:  1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := scanJSONArray(strings.NewReader(tc.input), tc.maxBytes, tc.maxCount, func(_ []byte) error { return nil })
			if !errors.Is(err, tc.targetErr) {
				t.Errorf("expected %v, got %v", tc.targetErr, err)
			}
		})
	}
}

type countingRepeatReader struct {
	remaining, readTotal int64
	fill                 byte
}

func (r *countingRepeatReader) Read(p []byte) (int, error) {
	if r.remaining <= 0 {
		return 0, io.EOF
	}
	n := int(min(int64(len(p)), r.remaining))
	for i := range n {
		p[i] = r.fill
	}
	r.remaining -= int64(n)
	r.readTotal += int64(n)
	return n, nil
}

func TestScanNDJSON_LineTooLarge_BoundedMemory(t *testing.T) {
	t.Parallel()
	const totalStreamBytes = 3 * maxLineBytes
	cr := new(countingRepeatReader{remaining: totalStreamBytes, fill: 'x'})
	err := scanNDJSON(cr, 10*maxLineBytes, 100, func(_ []byte) error { return nil })
	if !errors.Is(err, ErrLineTooLarge) {
		t.Fatalf("expected %v, got %v", ErrLineTooLarge, err)
	}
	if maxExpectedRead := int64(maxLineBytes + 2*readerBufSize); cr.readTotal > maxExpectedRead {
		t.Errorf("scanner read %d bytes before aborting oversized line; want <= %d", cr.readTotal, maxExpectedRead)
	}
}

func TestScanJSONArray_TrailingDataRejected(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		targetErr   error
		name, input string
		wantSuccess bool
	}{
		{
			name:        "valid array with trailing whitespace passes",
			input:       `[{"event_id":"00000000-0000-4000-8000-000000000001"}]   ` + "\n\t ",
			wantSuccess: true,
			targetErr:   nil,
		},
		{
			name:        "trailing json object rejected",
			input:       `[{"event_id":"00000000-0000-4000-8000-000000000001"}]{"k01":"v01"}`,
			wantSuccess: false,
			targetErr:   ErrMalformedRequestBody,
		},
		{
			name:        "trailing non-json tokens rejected",
			input:       `[{"event_id":"00000000-0000-4000-8000-000000000001"}] tok_extra`,
			wantSuccess: false,
			targetErr:   ErrMalformedRequestBody,
		},
		{
			name:        "concatenated arrays rejected",
			input:       `[{"event_id":"00000000-0000-4000-8000-000000000001"}][{"event_id":"00000000-0000-4000-8000-000000000002"}]`,
			wantSuccess: false,
			targetErr:   ErrMalformedRequestBody,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			count := 0
			err := scanJSONArray(strings.NewReader(tc.input), 10*maxLineBytes, 100, func(_ []byte) error {
				count++
				return nil
			})
			if tc.wantSuccess {
				if err != nil {
					t.Errorf("expected success, got %v", err)
				}
				if count != 1 {
					t.Errorf("expected 1 item, got %d", count)
				}
			} else {
				if err == nil {
					t.Errorf("expected error, got nil")
				}
				if !errors.Is(err, tc.targetErr) {
					t.Errorf("expected error wrapping %v, got %v", tc.targetErr, err)
				}
			}
		})
	}
}
