package ingest

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
	"uuid"

	esv9 "github.com/elastic/go-elasticsearch/v9"
	"github.com/elastic/go-elasticsearch/v9/esapi"
	"go.uber.org/zap"

	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/platform"
)

type BulkClient interface {
	Bulk(ctx context.Context, body io.Reader, waitForActiveShards, refresh string) (*esapi.Response, error)
}

type bulkAdapter struct{ client *esv9.Client }

func NewBulkAdapter(client *esv9.Client) BulkClient {
	return new(bulkAdapter{client: client})
}

func (a *bulkAdapter) Bulk(ctx context.Context, body io.Reader, waitForActiveShards, refresh string) (*esapi.Response, error) {
	if a.client == nil {
		return nil, errors.New("elasticsearch client is nil")
	}

	var optsBuf [5]func(*esapi.BulkRequest)
	opts := optsBuf[:0]
	opts = append(opts,
		a.client.Bulk.WithContext(ctx),
		a.client.Bulk.WithWaitForActiveShards(waitForActiveShards),
		a.client.Bulk.WithRefresh(refresh),
		a.client.Bulk.WithFilterPath(bulkFilterPaths...),
	)
	if deadline, ok := ctx.Deadline(); ok {
		opts = append(opts, a.client.Bulk.WithTimeout(max(time.Until(deadline), minBulkTimeout)))
	}

	return a.client.Bulk(body, opts...)
}

func isSafeBulkID(b []byte) bool {
	for _, c := range b {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') && c != '-' {
			return false
		}
	}
	return true
}

func quoteEventID(dst *[uuidTextLen + 2]byte, eventID []byte) ([]byte, bool) {
	if len(eventID) != uuidTextLen || !isSafeBulkID(eventID) {
		return nil, false
	}
	dst[0] = '"'
	copy(dst[1:uuidTextLen+1], eventID)
	dst[uuidTextLen+1] = '"'
	return dst[:], true
}

func writeEventIDValue(enc *jsontext.Encoder, quotedID, rawEventID []byte) error {
	if quotedID != nil {
		return enc.WriteValue(quotedID)
	}
	return enc.WriteToken(jsontext.String(string(rawEventID)))
}

func writeBulkActionLine(enc *jsontext.Encoder, evt *domain.Event, quotedID, rawEventID []byte) error {
	tokens := [...]jsontext.Token{
		jsontext.BeginObject,
		tokActionCreate,
		jsontext.BeginObject,
		tokMetaIndex,
		jsontext.String(domain.EventIndexPrefix + evt.LogicalIndexID),
	}
	for _, tok := range tokens {
		if err := enc.WriteToken(tok); err != nil {
			return err
		}
	}
	if err := enc.WriteToken(tokMetaID); err != nil {
		return err
	}
	if err := writeEventIDValue(enc, quotedID, rawEventID); err != nil {
		return err
	}
	if err := writeStringField(enc, tokMetaRouting, evt.TenantID); err != nil {
		return err
	}
	if err := enc.WriteToken(jsontext.EndObject); err != nil {
		return err
	}
	return enc.WriteToken(jsontext.EndObject)
}

type bulkScratch struct {
	enc           *jsontext.Encoder
	idBuf         []byte
	validIndices  []int
	buf           bytes.Buffer
	esResp        esBulkResponse
	bodyReader    bytes.Reader
	ingestedAtBuf [maxRFC3339JSONLen]byte
}

var (
	bulkEncodeOpt = jsontext.AllowDuplicateNames(true)

	tokActionCreate        = jsontext.String(bulkActionCreate)
	tokMetaIndex           = jsontext.String("_index")
	tokMetaID              = jsontext.String("_id")
	tokMetaRouting         = jsontext.String("routing")
	tokFieldAtTimestamp    = jsontext.String("@timestamp")
	tokFieldIngestedAt     = jsontext.String("ingested_at")
	tokFieldEventID        = jsontext.String("event_id")
	tokFieldLogicalIndexID = jsontext.String("logical_index_id")
	tokFieldTenantID       = jsontext.String("tenant_id")
	tokFieldService        = jsontext.String("service")
	tokFieldSeverity       = jsontext.String("severity")
	tokFieldEventCode      = jsontext.String("event_code")
	tokFieldMessage        = jsontext.String("message")
	tokFieldHost           = jsontext.String("host")
	tokFieldTraceID        = jsontext.String("trace_id")
	tokFieldSchemaVersion  = jsontext.String("schema_version")
	tokFieldPayload        = jsontext.String("payload")
	tokValSchemaVersion    = jsontext.String(domain.EventSchemaVersion)

	bulkScratchPool = sync.Pool{
		New: func() any {
			return new(bulkScratch{
				enc: jsontext.NewEncoder(io.Discard, bulkEncodeOpt),
			})
		},
	}
)

func getBulkScratch(estEvents int) *bulkScratch {
	bs, ok := bulkScratchPool.Get().(*bulkScratch)
	if !ok || bs == nil {
		bs = new(bulkScratch{
			enc: jsontext.NewEncoder(io.Discard, bulkEncodeOpt),
		})
	}
	bs.buf.Reset()
	if need := estEvents * estBulkBytesPerEvent; need > bs.buf.Cap() && need <= maxPooledBufCap {
		bs.buf.Grow(need)
	}
	bs.idBuf = bs.idBuf[:0]
	bs.validIndices = bs.validIndices[:0]
	bs.esResp.Took = 0
	bs.esResp.Errors = false
	bs.esResp.Items = bs.esResp.Items[:0]
	return bs
}

func putBulkScratch(bs *bulkScratch) {
	if bs == nil {
		return
	}
	if bs.buf.Cap() > maxPooledBufCap {
		bs.buf = bytes.Buffer{}
	} else {
		bs.buf.Reset()
	}
	if cap(bs.idBuf) > maxPooledIDBufCap {
		bs.idBuf = nil
	} else {
		bs.idBuf = bs.idBuf[:0]
	}
	if cap(bs.validIndices) > maxPooledIndicesCap {
		bs.validIndices = nil
	} else {
		bs.validIndices = bs.validIndices[:0]
	}
	clear(bs.esResp.Items)
	if cap(bs.esResp.Items) > maxPooledIndicesCap {
		bs.esResp.Items = nil
	} else {
		bs.esResp.Items = bs.esResp.Items[:0]
	}
	bs.esResp.Took = 0
	bs.esResp.Errors = false
	bs.bodyReader.Reset(nil)
	bs.enc.Reset(io.Discard)
	bulkScratchPool.Put(bs)
}

func formatJSONTimestamp(dst []byte, t time.Time) []byte {
	dst = append(dst[:0], '"')
	dst = t.UTC().AppendFormat(dst, time.RFC3339Nano)
	return append(dst, '"')
}

func appendUUIDText(dst []byte, id uuid.UUID) []byte {
	out, err := id.AppendText(dst)
	if err != nil {
		return append(dst, id.String()...)
	}
	return out
}

func writeStringField(enc *jsontext.Encoder, name jsontext.Token, val string) error {
	if err := enc.WriteToken(name); err != nil {
		return err
	}
	return enc.WriteToken(jsontext.String(val))
}

func encodeJSONMap(enc *jsontext.Encoder, m map[string]any) error {
	if m == nil {
		return enc.WriteToken(jsontext.Null)
	}
	if err := enc.WriteToken(jsontext.BeginObject); err != nil {
		return err
	}
	for k, v := range m {
		if err := enc.WriteToken(jsontext.String(k)); err != nil {
			return err
		}
		if err := encodeJSONValue(enc, v); err != nil {
			return err
		}
	}
	return enc.WriteToken(jsontext.EndObject)
}

func encodeJSONValue(enc *jsontext.Encoder, v any) error {
	switch val := v.(type) {
	case nil:
		return enc.WriteToken(jsontext.Null)
	case string:
		return enc.WriteToken(jsontext.String(val))
	case bool:
		return enc.WriteToken(jsontext.Bool(val))
	case float64:
		return enc.WriteToken(jsontext.Float(val))
	case int64:
		return enc.WriteToken(jsontext.Int(val))
	case int:
		return enc.WriteToken(jsontext.Int(int64(val)))
	case jsontext.Value:
		return enc.WriteValue(val)
	case map[string]any:
		return encodeJSONMap(enc, val)
	case []any:
		if err := enc.WriteToken(jsontext.BeginArray); err != nil {
			return err
		}
		for _, elem := range val {
			if err := encodeJSONValue(enc, elem); err != nil {
				return err
			}
		}
		return enc.WriteToken(jsontext.EndArray)
	default:
		return jsonv2.MarshalEncode(enc, v)
	}
}

func writeEventCoreFields(enc *jsontext.Encoder, evt *domain.Event, quotedID, rawEventID, ingestedAtJSON []byte) error {
	var tsBuf [maxRFC3339JSONLen]byte
	tsJSON := formatJSONTimestamp(tsBuf[:0], evt.Timestamp)

	if err := enc.WriteToken(tokFieldAtTimestamp); err != nil {
		return err
	}
	if err := enc.WriteValue(tsJSON); err != nil {
		return err
	}
	if err := enc.WriteToken(tokFieldIngestedAt); err != nil {
		return err
	}
	if err := enc.WriteValue(ingestedAtJSON); err != nil {
		return err
	}
	if err := enc.WriteToken(tokFieldEventID); err != nil {
		return err
	}
	if err := writeEventIDValue(enc, quotedID, rawEventID); err != nil {
		return err
	}
	if err := writeStringField(enc, tokFieldLogicalIndexID, evt.LogicalIndexID); err != nil {
		return err
	}
	if err := writeStringField(enc, tokFieldTenantID, evt.TenantID); err != nil {
		return err
	}
	return writeStringField(enc, tokFieldService, evt.Service)
}

func writeEventDetailFields(enc *jsontext.Encoder, evt *domain.Event) error {
	if err := writeStringField(enc, tokFieldSeverity, string(evt.Severity)); err != nil {
		return err
	}
	if err := writeStringField(enc, tokFieldEventCode, evt.EventCode); err != nil {
		return err
	}
	if err := writeStringField(enc, tokFieldMessage, evt.Message); err != nil {
		return err
	}
	if err := writeStringField(enc, tokFieldHost, evt.Host); err != nil {
		return err
	}
	if err := writeStringField(enc, tokFieldTraceID, evt.TraceID); err != nil {
		return err
	}
	if err := enc.WriteToken(tokFieldSchemaVersion); err != nil {
		return err
	}
	if err := enc.WriteToken(tokValSchemaVersion); err != nil {
		return err
	}
	if err := enc.WriteToken(tokFieldPayload); err != nil {
		return err
	}
	return encodeJSONMap(enc, evt.Payload)
}

func appendBulkEvent(buf *bytes.Buffer, enc *jsontext.Encoder, evt *domain.Event, eventID, ingestedAtJSON []byte) error {
	var idBuf [uuidTextLen + 2]byte
	quotedID, _ := quoteEventID(&idBuf, eventID)

	enc.Reset(buf, bulkEncodeOpt)
	if err := writeBulkActionLine(enc, evt, quotedID, eventID); err != nil {
		return fmt.Errorf("failed to marshal bulk action line: %w", err)
	}

	if err := enc.WriteToken(jsontext.BeginObject); err != nil {
		return fmt.Errorf("failed to marshal event document: %w", err)
	}
	if err := writeEventCoreFields(enc, evt, quotedID, eventID, ingestedAtJSON); err != nil {
		return fmt.Errorf("failed to marshal event document: %w", err)
	}
	if err := writeEventDetailFields(enc, evt); err != nil {
		return fmt.Errorf("failed to marshal event document: %w", err)
	}
	if err := enc.WriteToken(jsontext.EndObject); err != nil {
		return fmt.Errorf("failed to marshal event document: %w", err)
	}
	return nil
}

type esBulkItemError struct {
	Type   string `json:"type"`
	Reason string `json:"reason"`
}

type esBulkItem struct {
	Error  *esBulkItemError `json:"error,omitempty"`
	Status int              `json:"status"`
}

type esBulkItemEntry struct {
	Item esBulkItem
}

func (e *esBulkItemEntry) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	tok, err := dec.ReadToken()
	if err != nil {
		return err
	}
	if tok.Kind() != '{' {
		return fmt.Errorf("expected bulk item object, got %s", tok.Kind())
	}

	e.Item = esBulkItem{}
	first := true
	for dec.PeekKind() != '}' {
		if skipErr := dec.SkipValue(); skipErr != nil {
			return skipErr
		}
		if first {
			if unmErr := jsonv2.UnmarshalDecode(dec, &e.Item); unmErr != nil {
				return unmErr
			}
			first = false
		} else if skipErr := dec.SkipValue(); skipErr != nil {
			return skipErr
		}
	}

	_, err = dec.ReadToken()
	return err
}

type esBulkResponse struct {
	Items  []esBulkItemEntry `json:"items"`
	Took   int64             `json:"took"`
	Errors bool              `json:"errors"`
}

func (s *Service) executeBulkInto(ctx context.Context, body io.Reader, expectedItems int, dst *esBulkResponse) (err error) {
	if s.esClient == nil {
		return domain.NewError(domain.ErrStorageUnavailable, "elasticsearch client is uninitialized")
	}

	res, err := s.esClient.Bulk(ctx, body, waitActivePrimary, refreshFalse)
	if err != nil {
		return domain.NewError(domain.ErrStorageUnavailable, fmt.Sprintf("elasticsearch bulk network failure: %v", err))
	}
	if res == nil {
		return domain.NewError(domain.ErrStorageUnavailable, "elasticsearch bulk response is nil")
	}
	defer func() { err = platform.CloseWithErr(res.Body, err) }()

	if res.IsError() {
		if res.StatusCode == http.StatusTooManyRequests {
			return domain.NewError(domain.ErrESBackpressure, "elasticsearch indexing queue saturated")
		}
		snippet := platform.ReadBodySnippet(res.Body, platform.DefaultSnippetLimit)
		platform.WithContext(ctx, s.logger()).Warn("elasticsearch bulk request failed",
			zap.Int("es_status", res.StatusCode),
			zap.String("es_error_snippet", snippet),
		)
		return domain.NewError(
			domain.ErrStorageUnavailable,
			fmt.Sprintf("elasticsearch bulk error (status %d)", res.StatusCode),
		)
	}

	dst.Took = 0
	dst.Errors = false
	if cap(dst.Items) < expectedItems {
		dst.Items = make([]esBulkItemEntry, 0, expectedItems)
	} else {
		dst.Items = dst.Items[:0]
	}

	if unmErr := jsonv2.UnmarshalRead(res.Body, dst); unmErr != nil {
		return fmt.Errorf("failed to decode elasticsearch bulk response: %w", unmErr)
	}
	return nil
}

func updateBatchItemStatus(status *ItemStatus, item esBulkItem) {
	switch item.Status {
	case http.StatusOK, http.StatusCreated:
		status.Status = http.StatusCreated
		status.Action = ActionCreated
		status.Error = nil
	case http.StatusConflict:
		status.Status = http.StatusConflict
		status.Action = ActionDeduplicated
		status.Error = nil
	case http.StatusTooManyRequests:
		status.Status = http.StatusTooManyRequests
		status.Action = ActionRejected
		msg := "indexing queue saturated"
		if item.Error != nil && item.Error.Reason != "" {
			msg = item.Error.Reason
		}
		status.Error = new(ItemError{
			Code:    domain.CodeESBackpressure,
			Message: msg,
		})
	default:
		status.Status = item.Status
		status.Action = ActionRejected
		code := defaultIndexErrorCode
		msg := "elasticsearch indexing error"
		if item.Error != nil {
			if item.Error.Type != "" {
				code = domain.ErrorCode(item.Error.Type)
			}
			if item.Error.Reason != "" {
				msg = item.Error.Reason
			}
		}
		status.Error = new(ItemError{
			Code:    code,
			Message: msg,
		})
	}
}

func applyBulkResponses(itemStatuses []ItemStatus, validIndices []int, items []esBulkItemEntry) {
	processedCount := min(len(items), len(validIndices))
	for j := range processedCount {
		origIdx := validIndices[j]
		updateBatchItemStatus(&itemStatuses[origIdx], items[j].Item)
	}
	for j := processedCount; j < len(validIndices); j++ {
		origIdx := validIndices[j]
		itemStatuses[origIdx].Status = http.StatusInternalServerError
		itemStatuses[origIdx].Action = ActionRejected
		itemStatuses[origIdx].Error = new(ItemError{
			Code:    CodeServiceUnavailable,
			Message: "elasticsearch truncated bulk response: item unacknowledged",
		})
	}
}
