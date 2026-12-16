package ingest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/platform"
)

type Service struct {
	esClient  BulkClient
	validator AccessValidator
	log       atomic.Pointer[zap.Logger]
	limits    config.IngestLimits
}

func NewService(esClient BulkClient, limits config.IngestLimits, validator ...AccessValidator) *Service {
	var val AccessValidator
	if len(validator) > 0 {
		val = validator[0]
	}
	return new(Service{
		esClient:  esClient,
		validator: val,
		limits:    limits.WithDefaults(),
	})
}

func (s *Service) SetLogger(log *zap.Logger) {
	if s != nil && log != nil {
		s.log.Store(log)
	}
}

func (s *Service) attachDefaultLogger(log *zap.Logger) {
	if s != nil && log != nil {
		s.log.CompareAndSwap(nil, log)
	}
}

func (s *Service) logger() *zap.Logger {
	if s != nil {
		if l := s.log.Load(); l != nil {
			return l
		}
	}
	return platform.NopLogger()
}

func newSingleResult(eventID string, status int) *SingleResult {
	return new(SingleResult{
		EventID:          eventID,
		Status:           status,
		Durability:       DurabilityTranslogSynced,
		SearchVisibility: SearchVisibilityPending,
	})
}

func (s *Service) classifySingleItemResult(ctx context.Context, eventID string, item esBulkItem) (*SingleResult, error) {
	switch item.Status {
	case http.StatusOK, http.StatusCreated:
		return newSingleResult(eventID, http.StatusCreated), nil
	case http.StatusConflict:
		return newSingleResult(eventID, http.StatusConflict), nil
	case http.StatusTooManyRequests:
		return nil, domain.NewError(domain.ErrESBackpressure, "elasticsearch indexing backpressure on event")
	}

	var errType, reason string
	if item.Error != nil {
		errType = item.Error.Type
		reason = item.Error.Reason
	}
	platform.WithContext(ctx, s.logger()).Warn("elasticsearch bulk item rejected",
		zap.Int("es_status", item.Status),
		zap.String("es_error_type", errType),
		zap.String("es_reason", reason),
	)

	switch {
	case item.Status >= http.StatusInternalServerError:
		return nil, domain.NewError(domain.ErrStorageUnavailable, "elasticsearch bulk item rejected")
	case item.Status == http.StatusBadRequest || item.Status == http.StatusUnprocessableEntity:
		return nil, domain.NewError(domain.ErrSchemaValidation, "elasticsearch rejected event payload")
	default:
		return nil, domain.NewError(domain.ErrInternal, fmt.Sprintf("elasticsearch bulk item rejected (status %d)", item.Status))
	}
}

func (s *Service) IngestSingle(ctx context.Context, raw []byte) (*SingleResult, error) {
	if int64(len(raw)) > s.limits.MaxBatchBytes {
		return nil, ErrBatchSizeLimitExceeded
	}

	subjectID, _ := platform.SubjectIDFromContext(ctx)
	if s.validator != nil && strings.TrimSpace(subjectID) == "" {
		return nil, domain.NewError(domain.ErrUnauthenticated, "missing subject identity")
	}

	if s.limits.RequestTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.limits.RequestTimeout)
		defer cancel()
	}

	evt, err := domain.ParseEventJSONWithLimits(raw, s.limits.MaxMessageLength, s.limits.MaxPayloadProperties)
	if err != nil {
		return nil, err
	}

	if s.validator != nil {
		if valErr := s.validator.ValidateIngestAccess(ctx, subjectID, evt.TenantID, evt.LogicalIndexID); valErr != nil {
			return nil, valErr
		}
	}

	bs := getBulkScratch(1)
	defer putBulkScratch(bs)

	bs.idBuf = appendUUIDText(bs.idBuf, evt.EventID)
	ingestedAtJSON := formatJSONTimestamp(bs.ingestedAtBuf[:0], time.Now())

	if appendErr := appendBulkEvent(&bs.buf, bs.enc, evt, bs.idBuf, ingestedAtJSON); appendErr != nil {
		return nil, appendErr
	}

	bs.bodyReader.Reset(bs.buf.Bytes())
	if bulkErr := s.executeBulkInto(ctx, &bs.bodyReader, 1, &bs.esResp); bulkErr != nil {
		return nil, bulkErr
	}

	if len(bs.esResp.Items) == 0 {
		return nil, errors.New("empty items array in elasticsearch bulk response")
	}

	return s.classifySingleItemResult(ctx, string(bs.idBuf), bs.esResp.Items[0].Item)
}
