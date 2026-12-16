package ingest

import (
	"context"
	"errors"
	"time"

	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/platform"
)

var (
	ErrBatchSizeLimitExceeded = errors.New("batch payload size exceeds maximum permitted limit")
	ErrBatchCountExceeded     = errors.New("batch item count exceeds maximum permitted limit")
	ErrEmptyBatch             = errors.New("batch must contain at least 1 item")
	ErrMalformedRequestBody   = errors.New("malformed or unparseable request body")
	ErrUnsupportedMediaType   = errors.New("unsupported media type")
	ErrLineTooLarge           = errors.New("single ndjson line exceeds maximum limit of 1MB")
)

type AccessValidator interface {
	ValidateIngestAccess(ctx context.Context, subjectID, tenantID, logicalIndexID string) error
}

const (
	CodeBatchSizeLimitExceeded domain.ErrorCode = "BATCH_SIZE_LIMIT_EXCEEDED"
	CodeBatchCountExceeded     domain.ErrorCode = "BATCH_COUNT_EXCEEDED"
	CodeEmptyBatch             domain.ErrorCode = "EMPTY_BATCH"
	CodeServiceUnavailable     domain.ErrorCode = "SERVICE_UNAVAILABLE"

	DurabilityTranslogSynced = "translog_synced"
	SearchVisibilityPending  = "pending_refresh_interval"
	SearchVisibilityDelayMS  = 1000

	ActionCreated      = "created"
	ActionDeduplicated = "deduplicated"
	ActionRejected     = "rejected"

	headerIdempotencyKey = "Idempotency-Key"

	routeEventsRel        = "/events"
	routeBatchEventsRel   = "/events/batch"
	routeV1Prefix         = "/v1"
	routeAPIV1Prefix      = "/api/v1"
	routeEventsV1         = routeV1Prefix + routeEventsRel
	routeEventsAPIV1      = routeAPIV1Prefix + routeEventsRel
	routeBatchEventsV1    = routeV1Prefix + routeBatchEventsRel
	routeBatchEventsAPIV1 = routeAPIV1Prefix + routeBatchEventsRel

	defaultRetryAfterMS     = 250
	ownershipMaxConcurrency = 10
	batchIDPrefix           = "b-"

	bulkActionCreate                       = "create"
	waitActivePrimary                      = "1"
	refreshFalse                           = "false"
	defaultIndexErrorCode domain.ErrorCode = "ES_INDEX_ERROR"

	maxLineBytes          = 1 << 20
	readerBufSize         = 32 << 10
	maxPooledBufCap       = 2 << 20
	maxPooledIndicesCap   = 5000
	uuidTextLen           = 36
	maxPooledIDBufCap     = maxPooledIndicesCap * uuidTextLen
	maxRFC3339JSONLen     = 48
	estBulkBytesPerEvent  = 384
	initialBatchSliceCap  = 16
	maxSingleBodyPrealloc = 64 << 10
	minBulkTimeout        = time.Millisecond
)

var (
	supportedSingleMediaTypes = []string{platform.MediaTypeJSON}
	supportedBatchMediaTypes  = []string{platform.MediaTypeXNDJSON, platform.MediaTypeNDJSON, platform.MediaTypeJSON}
	bulkFilterPaths           = []string{
		"took",
		"errors",
		"items.*.status",
		"items.*._id",
		"items.*.result",
		"items.*.error.type",
		"items.*.error.reason",
	}
)

type SingleResult struct {
	EventID          string `json:"event_id"`
	Durability       string `json:"durability"`
	SearchVisibility string `json:"search_visibility"`
	Status           int    `json:"status"`
}

type BatchResult struct {
	BatchID                 string       `json:"batch_id"`
	Durability              string       `json:"durability"`
	SearchVisibility        string       `json:"search_visibility"`
	Items                   []ItemStatus `json:"items"`
	TotalItems              int          `json:"total_items"`
	SuccessfulItems         int          `json:"successful_items"`
	FailedItems             int          `json:"failed_items"`
	SearchVisibilityDelayMS int          `json:"search_visibility_delay_ms"`
	TookMS                  int64        `json:"took_ms"`
	AcceptedByES            bool         `json:"accepted_by_es"`
}

type ItemStatus struct {
	Error   *ItemError `json:"error,omitempty"`
	EventID string     `json:"event_id"`
	Action  string     `json:"action"`
	Index   int        `json:"index"`
	Status  int        `json:"status"`
}

type ItemError struct {
	Code    domain.ErrorCode `json:"code"`
	Message string           `json:"message"`
}

type ErrorResponse struct {
	Code         domain.ErrorCode `json:"code"`
	Error        domain.ErrorCode `json:"error"`
	Message      string           `json:"message,omitempty"`
	Supported    []string         `json:"supported,omitempty"`
	MaxBytes     int64            `json:"max_bytes,omitzero"`
	MaxItems     int              `json:"max_items,omitzero"`
	RetryAfterMS int              `json:"retry_after_ms,omitzero"`
}
