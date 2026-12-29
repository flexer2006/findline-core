package platform

import (
	"bytes"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"

	"go.uber.org/zap"
)

const (
	HeaderContentType = "Content-Type"
	MediaTypeJSON     = "application/json"
	MediaTypeXNDJSON  = "application/x-ndjson"
	MediaTypeNDJSON   = "application/ndjson"

	DefaultSnippetLimit int64 = 4096
	maxPooledJSONBufCap       = 64 << 10

	fallbackJSONErrorBody = `{"error":"INTERNAL_SERVER_ERROR","message":"failed to encode response"}` + "\n"
)

var (
	jsonNumberUnmarshalOption = jsonv2.WithUnmarshalers(
		jsonv2.UnmarshalFromFunc(func(dec *jsontext.Decoder, out *any) error {
			if dec.PeekKind() == '0' {
				val, err := dec.ReadValue()
				if err != nil {
					return err
				}
				*out = val.Clone()
				return nil
			}
			return errors.ErrUnsupported
		}),
	)

	jsonResponseBufPool = sync.Pool{
		New: func() any {
			return new(bytes.Buffer)
		},
	}
)

func PreserveJSONNumbers() jsonv2.Options {
	return jsonNumberUnmarshalOption
}

func getJSONResponseBuf() *bytes.Buffer {
	buf, ok := jsonResponseBufPool.Get().(*bytes.Buffer)
	if !ok || buf == nil {
		return new(bytes.Buffer)
	}
	buf.Reset()
	return buf
}

func putJSONResponseBuf(buf *bytes.Buffer) {
	if buf == nil || buf.Cap() > maxPooledJSONBufCap {
		return
	}
	buf.Reset()
	jsonResponseBufPool.Put(buf)
}

func WriteJSON(w http.ResponseWriter, logger *zap.Logger, status int, body any) {
	buf := getJSONResponseBuf()
	defer putJSONResponseBuf(buf)

	if err := jsonv2.MarshalWrite(buf, body); err != nil {
		if logger != nil {
			logger.Error("failed to marshal JSON response", zap.Error(err))
		}
		w.Header().Set(HeaderContentType, MediaTypeJSON)
		w.WriteHeader(http.StatusInternalServerError)
		if _, writeErr := io.WriteString(w, fallbackJSONErrorBody); writeErr != nil && logger != nil {
			logger.Warn("failed to write fallback HTTP error body", zap.Error(writeErr))
		}
		return
	}

	buf.WriteByte('\n')
	w.Header().Set(HeaderContentType, MediaTypeJSON)
	w.WriteHeader(status)
	if _, writeErr := w.Write(buf.Bytes()); writeErr != nil && logger != nil {
		logger.Warn("failed to write HTTP response body", zap.Error(writeErr))
	}
}

func ParseMediaType(contentType string) string {
	switch contentType {
	case MediaTypeJSON, MediaTypeXNDJSON, MediaTypeNDJSON:
		return contentType
	}
	mt, _, _ := strings.Cut(contentType, ";")
	mt = strings.TrimSpace(mt)
	switch mt {
	case MediaTypeJSON, MediaTypeXNDJSON, MediaTypeNDJSON:
		return mt
	}
	return strings.ToLower(mt)
}

func CloseBody(c io.Closer, logger *zap.Logger, msg string) {
	if c == nil {
		return
	}
	if err := c.Close(); err != nil && logger != nil {
		if msg == "" {
			msg = "failed to close body"
		}
		logger.Warn(msg, zap.Error(err))
	}
}

func CloseWithErr(c io.Closer, existing error) error {
	if c == nil {
		return existing
	}
	closeErr := c.Close()
	if existing != nil {
		return existing
	}
	if closeErr != nil {
		return fmt.Errorf("close response body: %w", closeErr)
	}
	return nil
}

func ReadBodySnippet(r io.Reader, limit int64) string {
	if r == nil {
		return ""
	}
	if limit <= 0 {
		limit = DefaultSnippetLimit
	}
	b, err := io.ReadAll(io.LimitReader(r, limit))
	if err != nil && len(b) == 0 {
		return ""
	}
	return strings.TrimSpace(string(b))
}
