package ingest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/elastic/go-elasticsearch/v9/esapi"

	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/platform"
)

func TestIngestSingle_Success(t *testing.T) {
	t.Parallel()
	eventID := uuid.New()
	raw := []byte(makeValidEventJSON(eventID, testTimestamp02))

	mockClient := new(mockBulkClient{
		bulkFunc: func(_ context.Context, _ io.Reader, waitForActiveShards, refresh string) (*esapi.Response, error) {
			if waitForActiveShards != waitActivePrimary {
				t.Errorf("waitForActiveShards = %s, want %s", waitForActiveShards, waitActivePrimary)
			}
			if refresh != refreshFalse {
				t.Errorf("refresh = %s, want %s", refresh, refreshFalse)
			}
			respJSON := fmt.Sprintf(`{
				"took": 5,
				"errors": false,
				"items": [{"create": {"_id": "%s", "status": 201, "result": "created"}}]
			}`, eventID.String())
			return newMockESResponse(http.StatusOK, []byte(respJSON)), nil
		},
	})

	svc := NewService(mockClient, config.Default().IngestLimits)
	res, err := svc.IngestSingle(t.Context(), raw)
	if err != nil {
		t.Fatalf("IngestSingle failed: %v", err)
	}

	if res.EventID != eventID.String() {
		t.Errorf("EventID = %s, want %s", res.EventID, eventID.String())
	}
	if res.Status != http.StatusCreated {
		t.Errorf("Status = %d, want %d", res.Status, http.StatusCreated)
	}
	assertSingleDeliveryMetadata(t, res)
}

func TestIngestSingle_Deduplicated_409(t *testing.T) {
	t.Parallel()
	eventID := uuid.New()
	raw := []byte(makeValidEventJSON(eventID, ""))

	mockClient := new(mockBulkClient{
		bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
			respJSON := fmt.Sprintf(`{
				"took": 3,
				"errors": true,
				"items": [{
					"create": {
						"_id": "%s",
						"status": 409,
						"error": {"type": "version_conflict_engine_exception", "reason": "document already exists"}
					}
				}]
			}`, eventID.String())
			return newMockESResponse(http.StatusOK, []byte(respJSON)), nil
		},
	})

	svc := NewService(mockClient, config.Default().IngestLimits)
	res, err := svc.IngestSingle(t.Context(), raw)
	if err != nil {
		t.Fatalf("IngestSingle duplicate failed: %v", err)
	}

	if res.Status != http.StatusConflict {
		t.Errorf("Status = %d, want %d", res.Status, http.StatusConflict)
	}
	assertSingleDeliveryMetadata(t, res)
}

func TestIngestSingle_Errors(t *testing.T) {
	t.Parallel()
	validRaw := []byte(makeValidEventJSON(uuid.New(), ""))

	tests := [...]struct {
		esClient     BulkClient
		validator    AccessValidator
		wantErr      error
		name         string
		subjectID    string
		raw          []byte
		limits       config.IngestLimits
		forbidESCall bool
	}{
		{
			name:         "byte limit exceeded",
			limits:       config.IngestLimits{MaxBatchBytes: 10, MaxBatchItems: 10},
			raw:          []byte("12345678901"),
			forbidESCall: true,
			wantErr:      ErrBatchSizeLimitExceeded,
		},
		{
			name:         "schema validation failure short-circuits before ES",
			limits:       config.Default().IngestLimits,
			raw:          []byte(`{"event_id": "tok_invalid_uuid"}`),
			forbidESCall: true,
			wantErr:      domain.ErrSchemaValidation,
		},
		{
			name:         "max message length exceeded short-circuits before ES",
			limits:       config.IngestLimits{MaxMessageLength: 4},
			raw:          validRaw,
			forbidESCall: true,
			wantErr:      domain.ErrSchemaValidation,
		},
		{
			name:         "max payload properties exceeded short-circuits before ES",
			limits:       config.IngestLimits{MaxPayloadProperties: 1},
			raw:          validRaw,
			forbidESCall: true,
			wantErr:      domain.ErrSchemaValidation,
		},
		{
			name:         "missing subject returns ErrUnauthenticated when validator configured",
			limits:       config.Default().IngestLimits,
			raw:          validRaw,
			forbidESCall: true,
			validator:    new(mockValidator{}),
			wantErr:      domain.ErrUnauthenticated,
		},
		{
			name:         "whitespace subject returns ErrUnauthenticated when validator configured",
			limits:       config.Default().IngestLimits,
			raw:          validRaw,
			subjectID:    "   ",
			forbidESCall: true,
			validator:    new(mockValidator{}),
			wantErr:      domain.ErrUnauthenticated,
		},
		{
			name:         "validator forbidden returns ErrForbidden",
			limits:       config.Default().IngestLimits,
			raw:          validRaw,
			subjectID:    testSubjectTok01,
			forbidESCall: true,
			validator: new(mockValidator{
				valFn: func(_ context.Context, _, _, _ string) error {
					return domain.ErrForbidden
				},
			}),
			wantErr: domain.ErrForbidden,
		},
		{
			name:         "validator ownership failure",
			limits:       config.Default().IngestLimits,
			raw:          validRaw,
			subjectID:    testSubjectTok01,
			forbidESCall: true,
			validator: new(mockValidator{
				valFn: func(_ context.Context, _, _, _ string) error {
					return domain.ErrIndexMismatch
				},
			}),
			wantErr: domain.ErrIndexMismatch,
		},
		{
			name:     "nil ES client",
			limits:   config.Default().IngestLimits,
			raw:      validRaw,
			esClient: nil,
			wantErr:  domain.ErrStorageUnavailable,
		},
		{
			name:   "ES network failure",
			limits: config.Default().IngestLimits,
			raw:    validRaw,
			esClient: new(mockBulkClient{
				bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
					return nil, errors.New("err_net_timeout")
				},
			}),
			wantErr: domain.ErrStorageUnavailable,
		},
		{
			name:   "ES backpressure 429",
			limits: config.Default().IngestLimits,
			raw:    validRaw,
			esClient: new(mockBulkClient{
				bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
					return newMockESResponse(http.StatusTooManyRequests, []byte(`{"error": "es_rejected_execution_exception"}`)), nil
				},
			}),
			wantErr: domain.ErrESBackpressure,
		},
		{
			name:   "ES 500 status",
			limits: config.Default().IngestLimits,
			raw:    validRaw,
			esClient: new(mockBulkClient{
				bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
					return newMockESResponse(http.StatusInternalServerError, []byte("err_es_500")), nil
				},
			}),
			wantErr: domain.ErrStorageUnavailable,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			esClient := tc.esClient
			if tc.forbidESCall {
				esClient = new(mockBulkClient{
					bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
						t.Errorf("Bulk should not be called for case %q", tc.name)
						return nil, errors.New("unexpected bulk call")
					},
				})
			}

			var svc *Service
			if tc.validator != nil {
				svc = NewService(esClient, tc.limits, tc.validator)
			} else {
				svc = NewService(esClient, tc.limits)
			}

			ctx := t.Context()
			if tc.subjectID != "" {
				ctx = platform.ContextWithSubjectID(ctx, tc.subjectID)
			}

			_, err := svc.IngestSingle(ctx, tc.raw)
			if !errors.Is(err, tc.wantErr) {
				t.Errorf("IngestSingle() error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestIngestSingle_RequestTimeoutApplied(t *testing.T) {
	t.Parallel()
	eventID := uuid.New()
	raw := []byte(makeValidEventJSON(eventID, ""))

	var sawDeadline bool
	mockClient := new(mockBulkClient{
		bulkFunc: func(ctx context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
			_, sawDeadline = ctx.Deadline()
			respJSON := fmt.Sprintf(`{"took": 1, "errors": false, "items": [{"create": {"_id": %q, "status": 201}}]}`, eventID.String())
			return newMockESResponse(http.StatusOK, []byte(respJSON)), nil
		},
	})

	limits := config.Default().IngestLimits
	limits.RequestTimeout = 250 * time.Millisecond
	svc := NewService(mockClient, limits)
	if _, err := svc.IngestSingle(t.Context(), raw); err != nil {
		t.Fatalf("IngestSingle failed: %v", err)
	}
	if !sawDeadline {
		t.Error("expected context deadline derived from RequestTimeout")
	}
}

func TestIngestSingle_ResponseEdgeCases(t *testing.T) {
	t.Parallel()
	eventID := uuid.New()
	raw := []byte(makeValidEventJSON(eventID, ""))

	t.Run("empty items array", func(t *testing.T) {
		t.Parallel()
		mockClient := new(mockBulkClient{
			bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
				return newMockESResponse(http.StatusOK, []byte(`{"took": 1, "errors": false, "items": []}`)), nil
			},
		})
		svc := NewService(mockClient, config.Default().IngestLimits)
		_, err := svc.IngestSingle(t.Context(), raw)
		if err == nil || !strings.Contains(err.Error(), "empty items array") {
			t.Fatalf("expected empty items array error, got %v", err)
		}
	})

	t.Run("index key action and fallback action", func(t *testing.T) {
		t.Parallel()
		for _, actionKey := range [...]string{"index", "tok_action"} {
			mockClient := new(mockBulkClient{
				bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
					return newMockESResponse(http.StatusOK, fmt.Appendf(nil, `{"took": 1, "errors": false, "items": [{%q: {"_id": %q, "status": 200}}]}`, actionKey, eventID.String())), nil
				},
			})
			svc := NewService(mockClient, config.Default().IngestLimits)
			res, err := svc.IngestSingle(t.Context(), raw)
			if err != nil {
				t.Fatalf("action %q unexpected error: %v", actionKey, err)
			}
			if res.Status != http.StatusCreated {
				t.Errorf("action %q status = %d, want 201", actionKey, res.Status)
			}
		}
	})

	t.Run("item 429 status", func(t *testing.T) {
		t.Parallel()
		mockClient := new(mockBulkClient{
			bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
				return newMockESResponse(http.StatusOK, []byte(`{"took": 1, "errors": true, "items": [{"create": {"status": 429}}]}`)), nil
			},
		})
		svc := NewService(mockClient, config.Default().IngestLimits)
		_, err := svc.IngestSingle(t.Context(), raw)
		if !errors.Is(err, domain.ErrESBackpressure) {
			t.Errorf("expected ErrESBackpressure, got %v", err)
		}
	})

	t.Run("exact MaxBatchBytes succeeds and MaxBatchBytes+1 rejects", func(t *testing.T) {
		t.Parallel()
		limits := config.IngestLimits{MaxBatchBytes: int64(len(raw)), MaxBatchItems: 10}
		mockClient := new(mockBulkClient{
			bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
				respJSON := fmt.Sprintf(`{"took": 1, "errors": false, "items": [{"create": {"_id": %q, "status": 201}}]}`, eventID.String())
				return newMockESResponse(http.StatusOK, []byte(respJSON)), nil
			},
		})
		svc := NewService(mockClient, limits)
		if _, err := svc.IngestSingle(t.Context(), raw); err != nil {
			t.Fatalf("exact MaxBatchBytes failed: %v", err)
		}
		if _, err := svc.IngestSingle(t.Context(), append(bytes.Clone(raw), ' ')); !errors.Is(err, ErrBatchSizeLimitExceeded) {
			t.Fatalf("MaxBatchBytes+1 got %v, want %v", err, ErrBatchSizeLimitExceeded)
		}
	})

	t.Run("item failure classification logs reason internally without exposing it", func(t *testing.T) {
		t.Parallel()
		cases := [...]struct {
			wantErr        error
			name, esReason string
			esStatus       int
		}{
			{name: "503 maps to ErrStorageUnavailable", esStatus: http.StatusServiceUnavailable, esReason: "unavailable_shards_exception_detail", wantErr: domain.ErrStorageUnavailable},
			{name: "500 maps to ErrStorageUnavailable", esStatus: http.StatusInternalServerError, esReason: "err_synth_500_secret", wantErr: domain.ErrStorageUnavailable},
			{name: "400 maps to ErrSchemaValidation", esStatus: http.StatusBadRequest, esReason: "strict_dynamic_mapping_exception_detail", wantErr: domain.ErrSchemaValidation},
			{name: "422 maps to ErrSchemaValidation", esStatus: http.StatusUnprocessableEntity, esReason: "mapper_parsing_exception_detail", wantErr: domain.ErrSchemaValidation},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				var logBuf bytes.Buffer
				logger, lErr := platform.NewLoggerWithOptions(platform.LogOptions{
					Writer:    &logBuf,
					Level:     "warn",
					AddSource: false,
				})
				if lErr != nil {
					t.Fatalf("NewLoggerWithOptions failed: %v", lErr)
				}

				mockClient := new(mockBulkClient{
					bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
						body := fmt.Sprintf(`{"took": 1, "errors": true, "items": [{"create": {"status": %d, "error": {"type": "es_err", "reason": %q}}}]}`, tc.esStatus, tc.esReason)
						return newMockESResponse(http.StatusOK, []byte(body)), nil
					},
				})
				svc := NewService(mockClient, config.Default().IngestLimits)
				svc.SetLogger(logger)

				_, err := svc.IngestSingle(t.Context(), raw)
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("IngestSingle() err = %v, want %v", err, tc.wantErr)
				}
				if strings.Contains(err.Error(), tc.esReason) {
					t.Errorf("returned error leaked internal ES reason %q: %v", tc.esReason, err)
				}
				if !strings.Contains(logBuf.String(), tc.esReason) {
					t.Errorf("internal logger missing ES reason %q: %s", tc.esReason, logBuf.String())
				}
			})
		}
	})
}
