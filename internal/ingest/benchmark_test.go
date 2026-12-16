package ingest

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"uuid"

	"github.com/elastic/go-elasticsearch/v9/esapi"

	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/platform"
)

func BenchmarkParseEventJSON(b *testing.B) {
	raw := []byte(makeValidEventJSON(uuid.New(), ""))
	b.ReportAllocs()
	for b.Loop() {
		evt, err := domain.ParseEventJSON(raw)
		if err != nil {
			b.Fatalf("ParseEventJSON failed: %v", err)
		}
		_ = evt
	}
}

func runIngestBatchBenchmark(b *testing.B, limits config.IngestLimits, payloadBytes, respBytes []byte) {
	b.Helper()
	mockClient := new(mockBulkClient{
		bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
			return newMockESResponse(http.StatusOK, respBytes), nil
		},
	})
	svc := NewService(mockClient, limits)
	ctx := b.Context()

	b.ReportAllocs()
	for b.Loop() {
		reader := bytes.NewReader(payloadBytes)
		res, err := svc.IngestBatch(ctx, platform.MediaTypeXNDJSON, reader)
		if err != nil {
			b.Fatalf("IngestBatch failed: %v", err)
		}
		_ = res
	}
}

func BenchmarkIngestBatch(b *testing.B) {
	const batchCount = 500
	limits := config.Default().IngestLimits
	limits.MaxBatchItems = batchCount

	var ndjsonBuf bytes.Buffer
	for range batchCount {
		if _, err := ndjsonBuf.WriteString(makeValidEventJSON(uuid.New(), "")); err != nil {
			b.Fatalf("failed to write payload: %v", err)
		}
		if err := ndjsonBuf.WriteByte('\n'); err != nil {
			b.Fatalf("failed to write newline: %v", err)
		}
	}
	payloadBytes := ndjsonBuf.Bytes()
	respBytes := []byte(`{"took": 10, "errors": false, "items": []}`)

	runIngestBatchBenchmark(b, limits, payloadBytes, respBytes)
}

func BenchmarkIngestBatch_FullBulkResponse(b *testing.B) {
	const batchCount = 500
	limits := config.Default().IngestLimits
	limits.MaxBatchItems = batchCount

	var ndjsonBuf bytes.Buffer
	respItems := make([]string, batchCount)
	for i := range batchCount {
		id := uuid.New()
		if _, err := ndjsonBuf.WriteString(makeValidEventJSON(id, "")); err != nil {
			b.Fatalf("failed to write payload: %v", err)
		}
		if err := ndjsonBuf.WriteByte('\n'); err != nil {
			b.Fatalf("failed to write newline: %v", err)
		}
		respItems[i] = fmt.Sprintf(`{"create":{"_id":%q,"status":201,"result":"created"}}`, id.String())
	}
	payloadBytes := ndjsonBuf.Bytes()
	respBytes := []byte(`{"took":10,"errors":false,"items":[` + strings.Join(respItems, ",") + `]}`)

	runIngestBatchBenchmark(b, limits, payloadBytes, respBytes)
}
