package ingest

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
	"uuid"

	"golang.org/x/sync/errgroup"

	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/platform"
)

type batchIDContextKey struct{}

func WithBatchID(ctx context.Context, batchID string) context.Context {
	return context.WithValue(ctx, batchIDContextKey{}, batchID)
}

func BatchIDFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(batchIDContextKey{}).(string); ok {
		return v
	}
	return ""
}

func newBatchID() string {
	var b [len(batchIDPrefix) + uuidTextLen]byte
	copy(b[:], batchIDPrefix)
	out := appendUUIDText(b[:len(batchIDPrefix)], uuid.New())
	return string(out)
}

type pairKey struct {
	tenantID, logicalIndexID string
}

type pairTracker struct {
	extra map[pairKey]struct{}
	first pairKey
	count int
}

func (pt *pairTracker) add(tenantID, logicalIndexID string) {
	k := pairKey{tenantID: tenantID, logicalIndexID: logicalIndexID}
	switch pt.count {
	case 0:
		pt.first = k
		pt.count = 1
	case 1:
		if k == pt.first {
			return
		}
		pt.extra = map[pairKey]struct{}{pt.first: {}, k: {}}
		pt.count = 2
	default:
		if _, exists := pt.extra[k]; !exists {
			pt.extra[k] = struct{}{}
			pt.count++
		}
	}
}

type pendingEvent struct {
	evt             *domain.Event
	index, idOffset int
}

type pooledNDJSONReader struct {
	br      *bufio.Reader
	lr      io.LimitedReader
	lineBuf bytes.Buffer
}

type pooledArrayDecoder struct {
	dec *jsontext.Decoder
	lr  io.LimitedReader
}

var (
	ndjsonReaderPool = sync.Pool{
		New: func() any {
			return new(pooledNDJSONReader{
				br: bufio.NewReaderSize(http.NoBody, readerBufSize),
			})
		},
	}

	arrayDecoderPool = sync.Pool{
		New: func() any {
			return new(pooledArrayDecoder{
				dec: jsontext.NewDecoder(http.NoBody),
			})
		},
	}
)

func getNDJSONReader(r io.Reader, maxBytes int64) *pooledNDJSONReader {
	pr, ok := ndjsonReaderPool.Get().(*pooledNDJSONReader)
	if !ok || pr == nil {
		pr = new(pooledNDJSONReader{
			br: bufio.NewReaderSize(http.NoBody, readerBufSize),
		})
	}
	pr.lr = io.LimitedReader{R: r, N: maxBytes + 1}
	pr.br.Reset(&pr.lr)
	pr.lineBuf.Reset()
	return pr
}

func putNDJSONReader(pr *pooledNDJSONReader) {
	if pr == nil {
		return
	}
	pr.lr = io.LimitedReader{}
	pr.br.Reset(http.NoBody)
	if pr.lineBuf.Cap() > maxLineBytes {
		pr.lineBuf = bytes.Buffer{}
	} else {
		pr.lineBuf.Reset()
	}
	ndjsonReaderPool.Put(pr)
}

func getArrayDecoder(r io.Reader, maxBytes int64) *pooledArrayDecoder {
	pd, ok := arrayDecoderPool.Get().(*pooledArrayDecoder)
	if !ok || pd == nil {
		pd = new(pooledArrayDecoder{
			dec: jsontext.NewDecoder(http.NoBody),
		})
	}
	pd.lr = io.LimitedReader{R: r, N: maxBytes + 1}
	pd.dec.Reset(&pd.lr)
	return pd
}

func putArrayDecoder(pd *pooledArrayDecoder) {
	if pd == nil {
		return
	}
	pd.lr = io.LimitedReader{}
	pd.dec.Reset(http.NoBody)
	arrayDecoderPool.Put(pd)
}

func normalizeBatchMediaType(contentType string) string {
	switch contentType {
	case platform.MediaTypeXNDJSON, platform.MediaTypeNDJSON, platform.MediaTypeJSON:
		return contentType
	default:
		return platform.ParseMediaType(contentType)
	}
}

func (s *Service) scanBatchInput(mediaType string, body io.Reader, onItem func(raw []byte) error) error {
	switch mediaType {
	case platform.MediaTypeXNDJSON, platform.MediaTypeNDJSON:
		return scanNDJSON(body, s.limits.MaxBatchBytes, s.limits.MaxBatchItems, onItem)
	case platform.MediaTypeJSON:
		return scanJSONArray(body, s.limits.MaxBatchBytes, s.limits.MaxBatchItems, onItem)
	default:
		return ErrUnsupportedMediaType
	}
}

func extractPartialEventID(raw []byte) string {
	var partial struct {
		EventID string `json:"event_id"`
	}
	if err := jsonv2.Unmarshal(raw, &partial); err != nil {
		return ""
	}
	return partial.EventID
}

func isBatchAbortAccessErr(err error) bool {
	return errors.Is(err, domain.ErrStorageUnavailable) ||
		errors.Is(err, domain.ErrAuthLookupFailed) ||
		errors.Is(err, domain.ErrUnauthenticated) ||
		errors.Is(err, domain.ErrForbidden)
}

func (s *Service) validateBatchAccess(ctx context.Context, subjectID string, pairs *pairTracker) (map[pairKey]error, error) {
	if s.validator == nil || pairs.count == 0 {
		return nil, nil
	}

	if pairs.count == 1 {
		valErr := s.validator.ValidateIngestAccess(ctx, subjectID, pairs.first.tenantID, pairs.first.logicalIndexID)
		if valErr == nil {
			return nil, nil
		}
		if isBatchAbortAccessErr(valErr) {
			return nil, valErr
		}
		return map[pairKey]error{pairs.first: valErr}, nil
	}

	var mu sync.Mutex
	var ownershipErrors map[pairKey]error
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(ownershipMaxConcurrency)

	for pair := range pairs.extra {
		if gctx.Err() != nil {
			break
		}
		g.Go(func() error {
			valErr := s.validator.ValidateIngestAccess(gctx, subjectID, pair.tenantID, pair.logicalIndexID)
			if valErr == nil {
				return nil
			}
			if isBatchAbortAccessErr(valErr) {
				return valErr
			}
			mu.Lock()
			if ownershipErrors == nil {
				ownershipErrors = make(map[pairKey]error)
			}
			ownershipErrors[pair] = valErr
			mu.Unlock()
			return nil
		})
	}

	if waitErr := g.Wait(); waitErr != nil {
		return nil, waitErr
	}
	return ownershipErrors, nil
}

func countBatchStats(itemStatuses []ItemStatus) (successful, failed int) {
	for _, st := range itemStatuses {
		if st.Status == http.StatusCreated || (st.Status == http.StatusConflict && st.Action == ActionDeduplicated) || st.Status == http.StatusOK {
			successful++
		} else {
			failed++
		}
	}
	return successful, failed
}

func newBatchResult(
	batchID string,
	totalItems, successful, failed int,
	acceptedByES bool,
	tookMS int64,
	items []ItemStatus,
) *BatchResult {
	return new(BatchResult{
		BatchID:                 batchID,
		TotalItems:              totalItems,
		SuccessfulItems:         successful,
		FailedItems:             failed,
		AcceptedByES:            acceptedByES,
		Durability:              DurabilityTranslogSynced,
		SearchVisibility:        SearchVisibilityPending,
		SearchVisibilityDelayMS: SearchVisibilityDelayMS,
		TookMS:                  tookMS,
		Items:                   items,
	})
}

func (s *Service) buildValidatedBulkPayload(
	ctx context.Context,
	subjectID string,
	acc *batchAccumulator,
	ingestedAtJSON []byte,
) error {
	ownershipErrors, ownErr := s.validateBatchAccess(ctx, subjectID, &acc.pairs)
	if ownErr != nil {
		return ownErr
	}

	allIDs := string(acc.bs.idBuf)
	for _, pe := range acc.pending {
		idSlice := allIDs[pe.idOffset : pe.idOffset+uuidTextLen]
		if ownershipErrors != nil {
			p := pairKey{tenantID: pe.evt.TenantID, logicalIndexID: pe.evt.LogicalIndexID}
			if ownMismatch, failed := ownershipErrors[p]; failed {
				acc.itemStatuses[pe.index] = ItemStatus{
					Index:   pe.index,
					EventID: idSlice,
					Status:  http.StatusUnprocessableEntity,
					Action:  ActionRejected,
					Error: new(ItemError{
						Code:    domain.CodeIndexMismatch,
						Message: ownMismatch.Error(),
					}),
				}
				continue
			}
		}

		idBytes := acc.bs.idBuf[pe.idOffset : pe.idOffset+uuidTextLen]
		if err := appendBulkEvent(&acc.bs.buf, acc.bs.enc, pe.evt, idBytes, ingestedAtJSON); err != nil {
			return err
		}
		acc.bs.validIndices = append(acc.bs.validIndices, pe.index)
		acc.itemStatuses[pe.index] = ItemStatus{
			Index:   pe.index,
			EventID: idSlice,
			Status:  http.StatusCreated,
			Action:  ActionCreated,
		}
	}
	return nil
}

type batchAccumulator struct {
	svc            *Service
	bs             *bulkScratch
	pairs          pairTracker
	ingestedAtJSON []byte
	itemStatuses   []ItemStatus
	pending        []pendingEvent
}

func (a *batchAccumulator) recordSchemaFailure(idx int, raw []byte, reason string) {
	a.itemStatuses = append(a.itemStatuses, ItemStatus{
		Index:   idx,
		EventID: extractPartialEventID(raw),
		Status:  http.StatusBadRequest,
		Action:  ActionRejected,
		Error: new(ItemError{
			Code:    domain.CodeSchemaValidation,
			Message: reason,
		}),
	})
}

func (a *batchAccumulator) parseEventOrReason(raw []byte) (evt *domain.Event, failReason string) {
	evt, err := domain.ParseEventJSONWithLimits(raw, a.svc.limits.MaxMessageLength, a.svc.limits.MaxPayloadProperties)
	if err != nil {
		return nil, err.Error()
	}
	return evt, ""
}

func (a *batchAccumulator) onItem(raw []byte) error {
	idx := len(a.itemStatuses)
	evt, failReason := a.parseEventOrReason(raw)
	if failReason != "" {
		a.recordSchemaFailure(idx, raw, failReason)
		return nil
	}

	idOff := len(a.bs.idBuf)
	a.bs.idBuf = appendUUIDText(a.bs.idBuf, evt.EventID)

	if a.svc.validator != nil {
		a.itemStatuses = append(a.itemStatuses, ItemStatus{Index: idx})
		a.pending = append(a.pending, pendingEvent{evt: evt, index: idx, idOffset: idOff})
		a.pairs.add(evt.TenantID, evt.LogicalIndexID)
		return nil
	}

	idBytes := a.bs.idBuf[idOff : idOff+uuidTextLen]
	if err := appendBulkEvent(&a.bs.buf, a.bs.enc, evt, idBytes, a.ingestedAtJSON); err != nil {
		return err
	}
	a.bs.validIndices = append(a.bs.validIndices, idx)
	a.itemStatuses = append(a.itemStatuses, ItemStatus{
		Index:  idx,
		Status: http.StatusCreated,
		Action: ActionCreated,
	})
	return nil
}

func assignDirectEventIDs(itemStatuses []ItemStatus, validIndices []int, idBuf []byte) {
	if len(validIndices) == 0 {
		return
	}
	allIDs := string(idBuf)
	for j, origIdx := range validIndices {
		off := j * uuidTextLen
		itemStatuses[origIdx].EventID = allIDs[off : off+uuidTextLen]
	}
}

func isSupportedBatchMediaType(mediaType string) bool {
	return mediaType == platform.MediaTypeXNDJSON ||
		mediaType == platform.MediaTypeNDJSON ||
		mediaType == platform.MediaTypeJSON
}

func resolveBatchID(ctx context.Context) string {
	if batchID := BatchIDFromContext(ctx); batchID != "" {
		return batchID
	}
	return newBatchID()
}

func (s *Service) finalizeBatchBulkPayload(
	ctx context.Context,
	subjectID string,
	acc *batchAccumulator,
	ingestedAtJSON []byte,
) error {
	if s.validator != nil && len(acc.pending) > 0 {
		return s.buildValidatedBulkPayload(ctx, subjectID, acc, ingestedAtJSON)
	}
	assignDirectEventIDs(acc.itemStatuses, acc.bs.validIndices, acc.bs.idBuf)
	return nil
}

func (s *Service) IngestBatch(ctx context.Context, contentType string, body io.Reader) (*BatchResult, error) {
	startTime := time.Now()
	mediaType := normalizeBatchMediaType(contentType)
	if !isSupportedBatchMediaType(mediaType) {
		return nil, ErrUnsupportedMediaType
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

	bs := getBulkScratch(initialBatchSliceCap)
	defer putBulkScratch(bs)

	ingestedAtJSON := formatJSONTimestamp(bs.ingestedAtBuf[:0], time.Now())
	acc := batchAccumulator{
		svc:            s,
		bs:             bs,
		ingestedAtJSON: ingestedAtJSON,
		itemStatuses:   make([]ItemStatus, 0, initialBatchSliceCap),
	}
	if s.validator != nil {
		acc.pending = make([]pendingEvent, 0, initialBatchSliceCap)
	}

	if err := s.scanBatchInput(mediaType, body, acc.onItem); err != nil {
		return nil, err
	}

	totalItems := len(acc.itemStatuses)
	if err := s.finalizeBatchBulkPayload(ctx, subjectID, &acc, ingestedAtJSON); err != nil {
		return nil, err
	}

	batchID := resolveBatchID(ctx)
	if len(bs.validIndices) == 0 {
		return newBatchResult(batchID, totalItems, 0, totalItems, false, time.Since(startTime).Milliseconds(), acc.itemStatuses), nil
	}

	bs.bodyReader.Reset(bs.buf.Bytes())
	if err := s.executeBulkInto(ctx, &bs.bodyReader, len(bs.validIndices), &bs.esResp); err != nil {
		return nil, err
	}

	applyBulkResponses(acc.itemStatuses, bs.validIndices, bs.esResp.Items)
	successful, failed := countBatchStats(acc.itemStatuses)

	tookMS := bs.esResp.Took
	if tookMS == 0 {
		tookMS = time.Since(startTime).Milliseconds()
	}

	return newBatchResult(batchID, totalItems, successful, failed, true, tookMS, acc.itemStatuses), nil
}

func readBoundedNDJSONLine(pr *pooledNDJSONReader) ([]byte, error) {
	frag, err := pr.br.ReadSlice('\n')
	if !errors.Is(err, bufio.ErrBufferFull) {
		return frag, err
	}

	pr.lineBuf.Reset()
	pr.lineBuf.Write(frag)
	if pr.lineBuf.Len() > maxLineBytes {
		return nil, ErrLineTooLarge
	}

	for errors.Is(err, bufio.ErrBufferFull) {
		frag, err = pr.br.ReadSlice('\n')
		pr.lineBuf.Write(frag)
		if pr.lineBuf.Len() > maxLineBytes {
			return nil, ErrLineTooLarge
		}
	}
	return pr.lineBuf.Bytes(), err
}

func mapStreamReadErr(lr *io.LimitedReader, err error) error {
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok || lr.N <= 0 {
		return ErrBatchSizeLimitExceeded
	}
	return fmt.Errorf("%w: failed to read NDJSON stream: %w", ErrMalformedRequestBody, err)
}

func scanNDJSON(r io.Reader, maxBytes int64, maxItems int, onItem func(raw []byte) error) error {
	pr := getNDJSONReader(r, maxBytes)
	defer putNDJSONReader(pr)

	count := 0
	for {
		line, err := readBoundedNDJSONLine(pr)
		if errors.Is(err, ErrLineTooLarge) {
			return ErrLineTooLarge
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return mapStreamReadErr(&pr.lr, err)
		}
		if pr.lr.N <= 0 {
			return ErrBatchSizeLimitExceeded
		}

		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			if count >= maxItems {
				return ErrBatchCountExceeded
			}
			count++
			if cbErr := onItem(trimmed); cbErr != nil {
				return cbErr
			}
		}

		if errors.Is(err, io.EOF) {
			break
		}
	}

	if pr.lr.N <= 0 {
		return ErrBatchSizeLimitExceeded
	}
	if count == 0 {
		return ErrEmptyBatch
	}
	return nil
}

func mapArrayDecodeErr(lr *io.LimitedReader, msg string, err error) error {
	if lr.N <= 0 {
		return ErrBatchSizeLimitExceeded
	}
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return ErrBatchSizeLimitExceeded
	}
	if err == nil {
		return fmt.Errorf("%w: %s", ErrMalformedRequestBody, msg)
	}
	return fmt.Errorf("%w: %s: %w", ErrMalformedRequestBody, msg, err)
}

func scanJSONArray(r io.Reader, maxBytes int64, maxItems int, onItem func(raw []byte) error) error {
	pd := getArrayDecoder(r, maxBytes)
	defer putArrayDecoder(pd)
	dec := pd.dec

	tok, err := dec.ReadToken()
	if err != nil {
		return mapArrayDecodeErr(&pd.lr, "failed to read array start token", err)
	}
	if tok.Kind() != '[' {
		return fmt.Errorf("%w: JSON payload must start with an array ('[')", ErrMalformedRequestBody)
	}

	count := 0
	for dec.PeekKind() != ']' {
		if dec.PeekKind() == 0 {
			_, tokErr := dec.ReadToken()
			return mapArrayDecodeErr(&pd.lr, "missing closing bracket in JSON array", tokErr)
		}
		if count >= maxItems {
			return ErrBatchCountExceeded
		}
		val, dErr := dec.ReadValue()
		if dErr != nil {
			return mapArrayDecodeErr(&pd.lr, "failed to decode JSON array item", dErr)
		}
		if pd.lr.N <= 0 {
			return ErrBatchSizeLimitExceeded
		}
		if len(val) > 0 {
			count++
			if cbErr := onItem(val); cbErr != nil {
				return cbErr
			}
		}
	}

	if _, closeErr := dec.ReadToken(); closeErr != nil {
		return mapArrayDecodeErr(&pd.lr, "missing closing bracket in JSON array", closeErr)
	}

	if _, trailErr := dec.ReadToken(); !errors.Is(trailErr, io.EOF) {
		return mapArrayDecodeErr(&pd.lr, "unexpected trailing tokens after JSON array", trailErr)
	}

	if pd.lr.N <= 0 {
		return ErrBatchSizeLimitExceeded
	}
	if count == 0 {
		return ErrEmptyBatch
	}
	return nil
}
