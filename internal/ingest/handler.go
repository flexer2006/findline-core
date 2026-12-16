package ingest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"

	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/platform"
)

type Handler struct {
	service *Service
	log     *zap.Logger
	limits  config.IngestLimits
}

func NewHandler(svc *Service, limits config.IngestLimits, log ...*zap.Logger) *Handler {
	var logger *zap.Logger
	if len(log) > 0 && log[0] != nil {
		logger = log[0]
		svc.attachDefaultLogger(logger)
	} else {
		logger = platform.NopLogger()
	}
	return new(Handler{
		service: svc,
		log:     logger,
		limits:  limits.WithDefaults(),
	})
}

func (h *Handler) RegisterVersionedRoutes(r chi.Router) {
	r.Post(routeEventsRel, h.handleSingle)
	r.Post(routeBatchEventsRel, h.handleBatch)
}

func (h *Handler) RegisterRoutes(r chi.Router) {
	r.Post(routeEventsV1, h.handleSingle)
	r.Post(routeEventsAPIV1, h.handleSingle)
	r.Post(routeBatchEventsV1, h.handleBatch)
	r.Post(routeBatchEventsAPIV1, h.handleBatch)
}

func readBoundedSingleBody(r io.Reader, contentLength int64) ([]byte, error) {
	if contentLength > 0 && contentLength <= maxSingleBodyPrealloc {
		var buf bytes.Buffer
		buf.Grow(int(contentLength))
		if _, err := buf.ReadFrom(r); err != nil {
			return nil, err
		}
		return buf.Bytes(), nil
	}
	return io.ReadAll(r)
}

func (h *Handler) writeBatchSizeExceeded(ctx context.Context, w http.ResponseWriter, msg string) {
	if msg == "" {
		msg = fmt.Sprintf("request body exceeds size limit of %d bytes", h.limits.MaxBatchBytes)
	}
	h.writeError(ctx, w, http.StatusRequestEntityTooLarge, new(ErrorResponse{
		Code:     CodeBatchSizeLimitExceeded,
		Error:    CodeBatchSizeLimitExceeded,
		Message:  msg,
		MaxBytes: h.limits.MaxBatchBytes,
	}))
}

func (h *Handler) readSingleBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	ctx := r.Context()
	mt := platform.ParseMediaType(r.Header.Get(platform.HeaderContentType))
	if !strings.EqualFold(mt, platform.MediaTypeJSON) {
		h.writeError(ctx, w, http.StatusUnsupportedMediaType, new(ErrorResponse{
			Code:      domain.CodeUnsupportedMediaType,
			Error:     domain.CodeUnsupportedMediaType,
			Message:   "content-type must be " + platform.MediaTypeJSON,
			Supported: supportedSingleMediaTypes,
		}))
		return nil, false
	}

	if r.ContentLength > h.limits.MaxBatchBytes {
		h.writeBatchSizeExceeded(ctx, w, "")
		return nil, false
	}

	limitedBody := http.MaxBytesReader(w, r.Body, h.limits.MaxBatchBytes)
	defer func() {
		if closeErr := limitedBody.Close(); closeErr != nil {
			platform.WithContext(ctx, h.log).Warn("failed to close request body", zap.Error(closeErr))
		}
	}()
	bodyBytes, err := readBoundedSingleBody(limitedBody, r.ContentLength)
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			h.writeBatchSizeExceeded(ctx, w, "")
			return nil, false
		}
		h.writeError(ctx, w, http.StatusBadRequest, new(ErrorResponse{
			Code:    domain.CodeMalformedRequestBody,
			Error:   domain.CodeMalformedRequestBody,
			Message: fmt.Sprintf("failed to read request body: %v", err),
		}))
		return nil, false
	}

	if int64(len(bodyBytes)) > h.limits.MaxBatchBytes {
		h.writeBatchSizeExceeded(ctx, w, "")
		return nil, false
	}

	return bodyBytes, true
}

var serviceErrorMappings = [...]struct {
	target     error
	code       domain.ErrorCode
	httpStatus int
}{
	{target: domain.ErrUnauthenticated, code: domain.CodeMissingSubject, httpStatus: http.StatusUnauthorized},
	{target: domain.ErrForbidden, code: domain.CodeForbidden, httpStatus: http.StatusForbidden},
	{target: domain.ErrSchemaValidation, code: domain.CodeSchemaValidation, httpStatus: http.StatusBadRequest},
	{target: domain.ErrIndexMismatch, code: domain.CodeIndexMismatch, httpStatus: http.StatusUnprocessableEntity},
	{target: ErrEmptyBatch, code: CodeEmptyBatch, httpStatus: http.StatusBadRequest},
	{target: ErrMalformedRequestBody, code: domain.CodeMalformedRequestBody, httpStatus: http.StatusBadRequest},
}

func (h *Handler) writeServiceError(ctx context.Context, w http.ResponseWriter, err error) {
	for _, m := range serviceErrorMappings[:] {
		if errors.Is(err, m.target) {
			h.writeError(ctx, w, m.httpStatus, new(ErrorResponse{
				Code:    m.code,
				Error:   m.code,
				Message: err.Error(),
			}))
			return
		}
	}

	switch {
	case errors.Is(err, ErrBatchSizeLimitExceeded), errors.Is(err, ErrLineTooLarge):
		h.writeBatchSizeExceeded(ctx, w, err.Error())
	case errors.Is(err, ErrBatchCountExceeded):
		h.writeError(ctx, w, http.StatusRequestEntityTooLarge, new(ErrorResponse{
			Code:     CodeBatchCountExceeded,
			Error:    CodeBatchCountExceeded,
			Message:  err.Error(),
			MaxItems: h.limits.MaxBatchItems,
		}))
	case errors.Is(err, ErrUnsupportedMediaType):
		h.writeError(ctx, w, http.StatusUnsupportedMediaType, new(ErrorResponse{
			Code:      domain.CodeUnsupportedMediaType,
			Error:     domain.CodeUnsupportedMediaType,
			Message:   err.Error(),
			Supported: supportedBatchMediaTypes,
		}))
	case errors.Is(err, domain.ErrESBackpressure):
		h.writeError(ctx, w, http.StatusTooManyRequests, new(ErrorResponse{
			Code:         domain.CodeESBackpressure,
			Error:        domain.CodeESBackpressure,
			Message:      err.Error(),
			RetryAfterMS: defaultRetryAfterMS,
		}))
	case errors.Is(err, domain.ErrStorageUnavailable):
		platform.WithContext(ctx, h.log).Warn("ingest storage backend unavailable", zap.Error(err))
		h.writeError(ctx, w, http.StatusServiceUnavailable, new(ErrorResponse{
			Code:    CodeServiceUnavailable,
			Error:   CodeServiceUnavailable,
			Message: "storage backend unavailable",
		}))
	default:
		platform.WithContext(ctx, h.log).Error("ingest internal error", zap.Error(err))
		h.writeError(ctx, w, http.StatusInternalServerError, new(ErrorResponse{
			Code:    domain.CodeInternal,
			Error:   domain.CodeInternal,
			Message: "internal server error",
		}))
	}
}

func (h *Handler) handleSingle(w http.ResponseWriter, r *http.Request) {
	startTime := time.Now()
	bodyBytes, ok := h.readSingleBody(w, r)
	if !ok {
		return
	}

	ctx := r.Context()
	result, err := h.service.IngestSingle(ctx, bodyBytes)
	if err != nil {
		h.writeServiceError(ctx, w, err)
		return
	}

	status := http.StatusCreated
	if result.Status == http.StatusConflict {
		status = http.StatusConflict
	}
	platform.WriteJSON(w, h.log, status, result)
	platform.WithContext(ctx, h.log).Info("single event ingested",
		zap.String("event_id", result.EventID),
		zap.Int("status", result.Status),
		zap.String("durability", result.Durability),
		zap.Duration("duration", time.Since(startTime)),
	)
}

func (h *Handler) handleBatch(w http.ResponseWriter, r *http.Request) {
	startTime := time.Now()
	ctx := r.Context()
	mt := platform.ParseMediaType(r.Header.Get(platform.HeaderContentType))

	if mt != platform.MediaTypeXNDJSON && mt != platform.MediaTypeNDJSON && mt != platform.MediaTypeJSON {
		h.writeError(ctx, w, http.StatusUnsupportedMediaType, new(ErrorResponse{
			Code:      domain.CodeUnsupportedMediaType,
			Error:     domain.CodeUnsupportedMediaType,
			Message:   "content-type must be " + platform.MediaTypeXNDJSON + ", " + platform.MediaTypeNDJSON + ", or " + platform.MediaTypeJSON,
			Supported: supportedBatchMediaTypes,
		}))
		return
	}

	if r.ContentLength > h.limits.MaxBatchBytes {
		h.writeBatchSizeExceeded(ctx, w, fmt.Sprintf("batch size exceeds limit of %d bytes", h.limits.MaxBatchBytes))
		return
	}

	if idempotencyKey := r.Header.Get(headerIdempotencyKey); idempotencyKey != "" {
		ctx = WithBatchID(ctx, idempotencyKey)
	}

	limitedBody := http.MaxBytesReader(w, r.Body, h.limits.MaxBatchBytes)
	defer func() {
		if closeErr := limitedBody.Close(); closeErr != nil {
			platform.WithContext(ctx, h.log).Warn("failed to close request body", zap.Error(closeErr))
		}
	}()
	result, err := h.service.IngestBatch(ctx, mt, limitedBody)
	if err != nil {
		h.writeServiceError(ctx, w, err)
		return
	}

	platform.WriteJSON(w, h.log, http.StatusOK, result)
	platform.WithContext(ctx, h.log).Info("batch events ingested",
		zap.String("batch_id", result.BatchID),
		zap.Int("total_items", result.TotalItems),
		zap.Int("successful_items", result.SuccessfulItems),
		zap.Int("failed_items", result.FailedItems),
		zap.Int64("took_ms", result.TookMS),
		zap.Duration("duration", time.Since(startTime)),
	)
}

func (h *Handler) writeError(ctx context.Context, w http.ResponseWriter, status int, resp *ErrorResponse) {
	if resp.Code == "" {
		resp.Code = resp.Error
	}
	platform.WithContext(ctx, h.log).Warn("ingest request rejected",
		zap.Int("status", status),
		zap.String("code", string(resp.Code)),
		zap.String("error", string(resp.Error)),
		zap.String("message", resp.Message),
	)
	platform.WriteJSON(w, h.log, status, resp)
}
