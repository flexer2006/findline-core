package ingest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"uuid"

	"github.com/elastic/go-elasticsearch/v9/esapi"

	"github.com/flexer2006/findline-core/tests/testutil"
)

const (
	testIndexTok01     = "tok_idx_01"
	testIndexTok02     = "tok_idx_02"
	testTenantTok01    = "tok_t01"
	testTenantTok02    = "tok_t02"
	testSubjectTok01   = "tok_sub_01"
	testServiceTok01   = "tok_svc_01"
	testEventCodeTok01 = "EVT_X01"
	testEventCodeTok02 = "EVT_X02"
	testHostTok01      = "h01.synth.invalid"
	testTraceTok01     = "tr_x01"
	testTraceTok02     = "tr_x02"
	testTimestamp01    = "2000-01-01T00:00:00.100Z"
	testTimestamp02    = "2000-01-01T00:00:01.200Z"
	testMediaTextPlain = "text/plain"
	testMediaAppXML    = "application/xml"
)

func TestMain(m *testing.M) {
	testutil.VerifyTestMain(m)
}

type mockBulkClient struct {
	bulkFunc func(ctx context.Context, body io.Reader, waitForActiveShards, refresh string) (*esapi.Response, error)
}

func (m *mockBulkClient) Bulk(ctx context.Context, body io.Reader, waitForActiveShards, refresh string) (*esapi.Response, error) {
	if m.bulkFunc != nil {
		return m.bulkFunc(ctx, body, waitForActiveShards, refresh)
	}
	return nil, errors.New("mockBulkClient: unimplemented Bulk")
}

type mockValidator struct {
	valFn func(ctx context.Context, subjectID, tenantID, logicalIndexID string) error
}

func (m *mockValidator) ValidateIngestAccess(ctx context.Context, subjectID, tenantID, logicalIndexID string) error {
	if m.valFn != nil {
		return m.valFn(ctx, subjectID, tenantID, logicalIndexID)
	}
	return nil
}

func newMockESResponse(status int, body []byte) *esapi.Response {
	return new(esapi.Response{
		StatusCode: status,
		Body:       io.NopCloser(bytes.NewReader(body)),
	})
}

func makeValidEventJSON(id uuid.UUID, ts string) string {
	return makeValidEventJSONForTarget(id, ts, testTenantTok01, testIndexTok01)
}

func makeValidEventJSONForTarget(id uuid.UUID, ts, tenantID, logicalIndexID string) string {
	if ts == "" {
		ts = testTimestamp01
	}
	return fmt.Sprintf(
		`{"event_id":%q,"timestamp":%q,"logical_index_id":%q,"tenant_id":%q,"service":%q,"severity":"INFO","event_code":%q,"message":"msg_x01","payload":{"k01":"v01","k02":"192.0.2.1"},"host":%q,"trace_id":%q}`,
		id.String(), ts, logicalIndexID, tenantID, testServiceTok01, testEventCodeTok01, testHostTok01, testTraceTok01,
	)
}

func buildNDJSONLines(t *testing.T, lines ...string) string {
	t.Helper()
	var sb strings.Builder
	for _, line := range lines {
		if _, err := sb.WriteString(line); err != nil {
			t.Fatalf("failed to write line: %v", err)
		}
		if err := sb.WriteByte('\n'); err != nil {
			t.Fatalf("failed to write newline: %v", err)
		}
	}
	return sb.String()
}

func assertBatchCounts(t *testing.T, res *BatchResult, total, successful, failed int) {
	t.Helper()
	if res.TotalItems != total {
		t.Errorf("TotalItems = %d, want %d", res.TotalItems, total)
	}
	if res.SuccessfulItems != successful {
		t.Errorf("SuccessfulItems = %d, want %d", res.SuccessfulItems, successful)
	}
	if res.FailedItems != failed {
		t.Errorf("FailedItems = %d, want %d", res.FailedItems, failed)
	}
}

func assertBatchDeliveryMetadata(t *testing.T, res *BatchResult, wantAccepted bool) {
	t.Helper()
	if res.AcceptedByES != wantAccepted {
		t.Errorf("AcceptedByES = %v, want %v", res.AcceptedByES, wantAccepted)
	}
	if res.Durability != DurabilityTranslogSynced {
		t.Errorf("Durability = %s, want %s", res.Durability, DurabilityTranslogSynced)
	}
	if res.SearchVisibility != SearchVisibilityPending {
		t.Errorf("SearchVisibility = %s, want %s", res.SearchVisibility, SearchVisibilityPending)
	}
	if res.SearchVisibilityDelayMS != SearchVisibilityDelayMS {
		t.Errorf("SearchVisibilityDelayMS = %d, want %d", res.SearchVisibilityDelayMS, SearchVisibilityDelayMS)
	}
}

func assertSingleDeliveryMetadata(t *testing.T, res *SingleResult) {
	t.Helper()
	if res.Durability != DurabilityTranslogSynced {
		t.Errorf("Durability = %s, want %s", res.Durability, DurabilityTranslogSynced)
	}
	if res.SearchVisibility != SearchVisibilityPending {
		t.Errorf("SearchVisibility = %s, want %s", res.SearchVisibility, SearchVisibilityPending)
	}
}
