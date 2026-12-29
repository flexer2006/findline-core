package ingest

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"uuid"

	esv9 "github.com/elastic/go-elasticsearch/v9"
	"github.com/elastic/go-elasticsearch/v9/esapi"

	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/platform"
)

func TestNewBulkAdapter(t *testing.T) {
	t.Parallel()

	t.Run("nil client returns error", func(t *testing.T) {
		t.Parallel()
		adapter := NewBulkAdapter(nil)
		_, err := adapter.Bulk(t.Context(), strings.NewReader(""), waitActivePrimary, refreshFalse)
		if err == nil {
			t.Fatal("expected error with nil client, got nil")
		}
	})

	t.Run("wires filter_path, timeout, wait_for_active_shards, and refresh", func(t *testing.T) {
		t.Parallel()
		var gotQuery string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotQuery = r.URL.RawQuery
			w.Header().Set("X-Elastic-Product", "Elasticsearch")
			w.Header().Set(platform.HeaderContentType, platform.MediaTypeJSON)
			w.WriteHeader(http.StatusOK)
			if _, wErr := io.WriteString(w, `{"took":1,"errors":false,"items":[]}`); wErr != nil {
				t.Errorf("write response failed: %v", wErr)
			}
		}))
		defer srv.Close()

		esClient, err := esv9.New(esv9.WithAddresses(srv.URL))
		if err != nil {
			t.Fatalf("esv9.New failed: %v", err)
		}

		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()

		resp, err := NewBulkAdapter(esClient).Bulk(ctx, strings.NewReader("{}\n"), waitActivePrimary, refreshFalse)
		if err != nil {
			t.Fatalf("adapter.Bulk failed: %v", err)
		}
		if closeErr := resp.Body.Close(); closeErr != nil {
			t.Fatalf("close body failed: %v", closeErr)
		}

		for _, want := range [...]string{"wait_for_active_shards=1", "refresh=false", "filter_path=", "timeout="} {
			if !strings.Contains(gotQuery, want) {
				t.Errorf("bulk query %q missing %q", gotQuery, want)
			}
		}
	})
}

func TestAppendBulkEvent_SchemaAndRoutingAlignment(t *testing.T) {
	t.Parallel()
	id := uuid.New()
	evt, err := domain.ParseEventJSON([]byte(makeValidEventJSON(id, testTimestamp01)))
	if err != nil {
		t.Fatalf("ParseEventJSON failed: %v", err)
	}

	bs := getBulkScratch(1)
	defer putBulkScratch(bs)

	idBytes := appendUUIDText(bs.idBuf, id)
	ingestedAtJSON := []byte(`"` + testTimestamp02 + `"`)
	if appendErr := appendBulkEvent(&bs.buf, bs.enc, evt, idBytes, ingestedAtJSON); appendErr != nil {
		t.Fatalf("appendBulkEvent failed: %v", appendErr)
	}

	lines := strings.Split(strings.TrimSuffix(bs.buf.String(), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 NDJSON bulk lines, got %d: %q", len(lines), bs.buf.String())
	}

	var action map[string]map[string]string
	if actionErr := jsonv2.Unmarshal([]byte(lines[0]), &action); actionErr != nil {
		t.Fatalf("failed to decode action line: %v", actionErr)
	}
	createMeta := action[bulkActionCreate]
	if createMeta["_index"] != domain.EventIndexPrefix+testIndexTok01 {
		t.Errorf("_index = %q, want %q", createMeta["_index"], domain.EventIndexPrefix+testIndexTok01)
	}
	if createMeta["_id"] != id.String() {
		t.Errorf("_id = %q, want %q", createMeta["_id"], id.String())
	}
	if createMeta["routing"] != evt.TenantID {
		t.Errorf("routing = %q, want tenant_id %q", createMeta["routing"], evt.TenantID)
	}

	var doc map[string]any
	if docErr := jsonv2.Unmarshal([]byte(lines[1]), &doc); docErr != nil {
		t.Fatalf("failed to decode doc line: %v", docErr)
	}
	wantTS := evt.Timestamp.UTC().Format(time.RFC3339Nano)
	if doc["@timestamp"] != wantTS {
		t.Errorf("@timestamp = %v, want %q", doc["@timestamp"], wantTS)
	}
	if _, hasDupTimestamp := doc["timestamp"]; hasDupTimestamp {
		t.Errorf("bulk document must not emit duplicate 'timestamp' field (alias of @timestamp): %v", doc)
	}
	if doc["ingested_at"] != testTimestamp02 {
		t.Errorf("ingested_at = %v, want %q", doc["ingested_at"], testTimestamp02)
	}
	if doc["schema_version"] != domain.EventSchemaVersion {
		t.Errorf("schema_version = %v, want %q", doc["schema_version"], domain.EventSchemaVersion)
	}
}

func TestQuoteEventID_AndAppendBulkEventFallback(t *testing.T) {
	t.Parallel()
	id := uuid.New()
	evt, err := domain.ParseEventJSON([]byte(makeValidEventJSON(id, testTimestamp01)))
	if err != nil {
		t.Fatalf("ParseEventJSON failed: %v", err)
	}

	cases := [...]struct {
		name     string
		rawID    string
		wantFast bool
	}{
		{name: "canonical 36-byte UUID uses fast path", rawID: id.String(), wantFast: true},
		{name: "oversized eventID (>=37 bytes) falls back without panic", rawID: strings.Repeat("a", uuidTextLen+5), wantFast: false},
		{name: "quote and backslash eventID escaped safely", rawID: `tok"quoted\id`, wantFast: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var idBuf [uuidTextLen + 2]byte
			quoted, ok := quoteEventID(&idBuf, []byte(tc.rawID))
			if ok != tc.wantFast {
				t.Fatalf("quoteEventID ok = %v, want %v", ok, tc.wantFast)
			}
			if ok && string(quoted) != `"`+tc.rawID+`"` {
				t.Errorf("quoted = %q, want %q", quoted, `"`+tc.rawID+`"`)
			}

			bs := getBulkScratch(1)
			defer putBulkScratch(bs)
			if appendErr := appendBulkEvent(&bs.buf, bs.enc, evt, []byte(tc.rawID), []byte(`"`+testTimestamp02+`"`)); appendErr != nil {
				t.Fatalf("appendBulkEvent failed: %v", appendErr)
			}
			lines := strings.Split(strings.TrimSuffix(bs.buf.String(), "\n"), "\n")
			if len(lines) != 2 {
				t.Fatalf("expected 2 NDJSON lines, got %d: %q", len(lines), bs.buf.String())
			}
			var action map[string]map[string]string
			if aErr := jsonv2.Unmarshal([]byte(lines[0]), &action); aErr != nil {
				t.Fatalf("action JSON invalid: %v (%s)", aErr, lines[0])
			}
			if action[bulkActionCreate]["_id"] != tc.rawID {
				t.Errorf("action _id = %q, want %q", action[bulkActionCreate]["_id"], tc.rawID)
			}
			var doc map[string]any
			if dErr := jsonv2.Unmarshal([]byte(lines[1]), &doc); dErr != nil {
				t.Fatalf("doc JSON invalid: %v (%s)", dErr, lines[1])
			}
			if doc["event_id"] != tc.rawID {
				t.Errorf("doc event_id = %v, want %q", doc["event_id"], tc.rawID)
			}
		})
	}
}

func TestExecuteBulk_Errors(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		esClient BulkClient
		wantErr  error
		name     string
	}{
		{
			name:     "nil es client returns ErrStorageUnavailable",
			esClient: nil,
			wantErr:  domain.ErrStorageUnavailable,
		},
		{
			name: "nil response with nil error returns ErrStorageUnavailable",
			esClient: new(mockBulkClient{
				bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
					return nil, nil
				},
			}),
			wantErr: domain.ErrStorageUnavailable,
		},
		{
			name: "es transport failure returns ErrStorageUnavailable",
			esClient: new(mockBulkClient{
				bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
					return nil, errors.New("err_net_01")
				},
			}),
			wantErr: domain.ErrStorageUnavailable,
		},
		{
			name: "es 429 returns ErrESBackpressure",
			esClient: new(mockBulkClient{
				bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
					return newMockESResponse(http.StatusTooManyRequests, []byte(`{"error": "es_rejected_execution_exception"}`)), nil
				},
			}),
			wantErr: domain.ErrESBackpressure,
		},
		{
			name: "es 500 returns ErrStorageUnavailable",
			esClient: new(mockBulkClient{
				bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
					return newMockESResponse(http.StatusInternalServerError, []byte("err_es_500")), nil
				},
			}),
			wantErr: domain.ErrStorageUnavailable,
		},
		{
			name: "es invalid json decode failure",
			esClient: new(mockBulkClient{
				bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
					return newMockESResponse(http.StatusOK, []byte("not-json")), nil
				},
			}),
			wantErr: nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			svc := new(Service{
				limits:   config.Default().IngestLimits,
				esClient: tc.esClient,
			})
			var decoded esBulkResponse
			err := svc.executeBulkInto(t.Context(), bytes.NewReader([]byte(`{}`)), 1, &decoded)
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Errorf("executeBulk() error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestIngestBatch_TruncatedBulkResponse_MarksUnreturnedAsRejected(t *testing.T) {
	t.Parallel()
	const eventCount = 3
	const esReturned = 1

	lines := make([]string, eventCount)
	for i := range eventCount {
		lines[i] = makeValidEventJSON(uuid.New(), "")
	}
	eventsNDJSON := buildNDJSONLines(t, lines...)

	mockES := new(mockBulkClient{
		bulkFunc: func(_ context.Context, _ io.Reader, _, _ string) (*esapi.Response, error) {
			respJSON := `{"took":5,"errors":false,"items":[{"create":{"_id":"tok_id_0","status":201,"result":"created"}}]}`
			return newMockESResponse(http.StatusOK, []byte(respJSON)), nil
		},
	})

	svc := NewService(mockES, config.IngestLimits{MaxBatchItems: 100, MaxBatchBytes: 10 * maxLineBytes})
	result, err := svc.IngestBatch(t.Context(), platform.MediaTypeXNDJSON, strings.NewReader(eventsNDJSON))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	assertBatchCounts(t, result, eventCount, esReturned, eventCount-esReturned)

	for idx := esReturned; idx < eventCount; idx++ {
		st := result.Items[idx]
		if st.Status != http.StatusInternalServerError {
			t.Errorf("item[%d] status = %d, want 500", idx, st.Status)
		}
		if st.Action != ActionRejected {
			t.Errorf("item[%d] action = %s, want %s", idx, st.Action, ActionRejected)
		}
		if st.Error == nil || st.Error.Code != CodeServiceUnavailable {
			t.Errorf("item[%d] error = %v, want code %s", idx, st.Error, CodeServiceUnavailable)
		}
	}
}
