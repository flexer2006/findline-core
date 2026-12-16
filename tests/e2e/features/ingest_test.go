package features_test

import (
	"fmt"
	"net/http"
	"testing"
	"uuid"

	"github.com/flexer2006/findline-core/internal/auth"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/ingest"
	"github.com/flexer2006/findline-core/internal/platform"
	"github.com/flexer2006/findline-core/internal/query"
	"github.com/flexer2006/findline-core/tests/e2e/harness"
)

func TestIngest_NDJSONMicroBatch(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)

	ndjson := harness.BuildNDJSON(
		harness.MakeEventJSON(uuid.New().String(), harness.IdxTok01, harness.TenantTok01, harness.SvcTok01, string(domain.SeverityInfo), harness.EvtCodeX01, "synth_msg_01"),
		harness.MakeEventJSON(uuid.New().String(), harness.IdxTok01, harness.TenantTok01, harness.SvcTok01, string(domain.SeverityWarn), harness.EvtCodeX02, "synth_msg_02"),
		harness.MakeEventJSON(uuid.New().String(), harness.IdxTok03, harness.TenantTok01, harness.SvcTok02, string(domain.SeverityInfo), harness.EvtCodeX03, "synth_msg_03"),
	)

	resp, err := server.Client().PostBatch(t.Context(), harness.SubPipeline, ndjson, platform.MediaTypeXNDJSON, "")
	result := harness.MustDecode[ingest.BatchResult](t, resp, err, http.StatusOK)

	if !result.AcceptedByES {
		t.Error("expected AcceptedByES == true")
	}
	if result.Durability != ingest.DurabilityTranslogSynced {
		t.Errorf("durability = %q, want %q", result.Durability, ingest.DurabilityTranslogSynced)
	}
	if result.SearchVisibility != ingest.SearchVisibilityPending {
		t.Errorf("search_visibility = %q, want %q", result.SearchVisibility, ingest.SearchVisibilityPending)
	}
	if result.SearchVisibilityDelayMS != ingest.SearchVisibilityDelayMS {
		t.Errorf("search_visibility_delay_ms = %d, want %d", result.SearchVisibilityDelayMS, ingest.SearchVisibilityDelayMS)
	}
	if result.TotalItems != 3 || result.SuccessfulItems != 3 || result.FailedItems != 0 {
		t.Fatalf("unexpected batch counts: total=%d succ=%d fail=%d", result.TotalItems, result.SuccessfulItems, result.FailedItems)
	}
	for i, item := range result.Items {
		if item.Status != http.StatusCreated || item.Action != ingest.ActionCreated {
			t.Errorf("item %d = (%d, %s), want (%d, %s)", i, item.Status, item.Action, http.StatusCreated, ingest.ActionCreated)
		}
	}
	routings := server.ES().BulkRoutings()
	if len(routings) != 3 {
		t.Fatalf("expected 3 bulk routing entries, got %d", len(routings))
	}
	for i, routing := range routings {
		if routing != harness.TenantTok01 {
			t.Errorf("ARCH-008 violation: bulk routing[%d] = %q, want %q", i, routing, harness.TenantTok01)
		}
	}
}

func TestIngest_JSONArrayBatch(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)

	jsonArray := fmt.Sprintf("[%s,%s]",
		harness.MakeEventJSON(uuid.New().String(), harness.IdxTok01, harness.TenantTok01, harness.SvcTok01, string(domain.SeverityInfo), harness.EvtCodeX01, "synth_msg_01"),
		harness.MakeEventJSON(uuid.New().String(), harness.IdxTok01, harness.TenantTok01, harness.SvcTok01, string(domain.SeverityInfo), harness.EvtCodeX02, "synth_msg_02"),
	)

	resp, err := server.Client().PostBatch(t.Context(), harness.SubPipeline, jsonArray, platform.MediaTypeJSON, "")
	result := harness.MustDecode[ingest.BatchResult](t, resp, err, http.StatusOK)

	if result.Durability != ingest.DurabilityTranslogSynced {
		t.Errorf("durability = %q, want %q", result.Durability, ingest.DurabilityTranslogSynced)
	}
	if result.TotalItems != 2 || result.SuccessfulItems != 2 {
		t.Errorf("batch counts = (total=%d, succ=%d), want (2, 2)", result.TotalItems, result.SuccessfulItems)
	}
}

func TestIngest_SingleEvent_V1AndAPIRoutes(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name, endpoint string
	}{
		{name: "canonical /api/v1/events", endpoint: harness.RouteEventsAPIV1},
		{name: "alias /v1/events", endpoint: harness.RouteEventsV1},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := harness.NewServer(t)

			id := uuid.New().String()
			eventJSON := harness.MakeEventJSON(id, harness.IdxTok01, harness.TenantTok01, harness.SvcTok01, string(domain.SeverityInfo), harness.EvtCodeX01, "synth_msg_01")

			resp, err := server.Client().Post(
				t.Context(),
				tc.endpoint,
				eventJSON,
				map[string]string{auth.DefaultSubjectHeader: harness.SubPipeline},
			)
			singleResult := harness.MustDecode[ingest.SingleResult](t, resp, err, http.StatusCreated)

			if singleResult.EventID != id {
				t.Errorf("event_id = %q, want %q", singleResult.EventID, id)
			}
			if singleResult.Durability != ingest.DurabilityTranslogSynced {
				t.Errorf("durability = %q, want %q", singleResult.Durability, ingest.DurabilityTranslogSynced)
			}
			if singleResult.SearchVisibility != ingest.SearchVisibilityPending {
				t.Errorf("search_visibility = %q, want %q", singleResult.SearchVisibility, ingest.SearchVisibilityPending)
			}
		})
	}
}

func TestIngest_PartialFailureBatch(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)

	ndjson := harness.BuildNDJSON(
		harness.MakeEventJSON(uuid.New().String(), harness.IdxTok01, harness.TenantTok01, harness.SvcTok01, string(domain.SeverityInfo), harness.EvtCodeX01, "synth_msg_01"),
		harness.MakeEventJSON(uuid.New().String(), harness.IdxTok01, harness.TenantTok01, harness.SvcTok01, "INVALID_SEV", harness.EvtCodeX02, "synth_msg_02"),
		harness.MakeEventJSON(uuid.New().String(), harness.IdxTok01, harness.TenantTok01, harness.SvcTok01, string(domain.SeverityWarn), harness.EvtCodeX03, "synth_msg_03"),
	)

	resp, err := server.Client().PostBatch(t.Context(), harness.SubPipeline, ndjson, platform.MediaTypeXNDJSON, "")
	result := harness.MustDecode[ingest.BatchResult](t, resp, err, http.StatusOK)

	if result.TotalItems != 3 || result.SuccessfulItems != 2 || result.FailedItems != 1 || len(result.Items) != 3 {
		t.Fatalf("unexpected batch result: total=%d succ=%d fail=%d items=%d",
			result.TotalItems, result.SuccessfulItems, result.FailedItems, len(result.Items))
	}
	if result.Items[0].Status != http.StatusCreated || result.Items[0].Action != ingest.ActionCreated {
		t.Errorf("item 0 = (%d, %s), want (201, created)", result.Items[0].Status, result.Items[0].Action)
	}
	if result.Items[1].Status != http.StatusBadRequest || result.Items[1].Action != ingest.ActionRejected {
		t.Errorf("item 1 = (%d, %s), want (400, rejected)", result.Items[1].Status, result.Items[1].Action)
	}
	if result.Items[1].Error == nil || result.Items[1].Error.Code != domain.CodeSchemaValidation {
		t.Errorf("item 1 error = %v, want %q", result.Items[1].Error, domain.CodeSchemaValidation)
	}
	if result.Items[2].Status != http.StatusCreated || result.Items[2].Action != ingest.ActionCreated {
		t.Errorf("item 2 = (%d, %s), want (201, created)", result.Items[2].Status, result.Items[2].Action)
	}
}

func TestIngest_NRTVisibilityLag(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		ingestFn func(t *testing.T, server *harness.Server, eventJSON string)
		name     string
	}{
		{
			name: "single event fsync honest ack and NRT visibility lag",
			ingestFn: func(t *testing.T, server *harness.Server, eventJSON string) {
				t.Helper()
				resp, err := server.Client().PostEvent(t.Context(), harness.SubPipeline, eventJSON)
				res := harness.MustDecode[ingest.SingleResult](t, resp, err, http.StatusCreated)
				if res.Durability != ingest.DurabilityTranslogSynced {
					t.Errorf("INV-INGEST-001 violation: durability = %q, want %q", res.Durability, ingest.DurabilityTranslogSynced)
				}
			},
		},
		{
			name: "batch ndjson fsync honest ack and NRT visibility lag",
			ingestFn: func(t *testing.T, server *harness.Server, eventJSON string) {
				t.Helper()
				resp, err := server.Client().PostBatch(t.Context(), harness.SubPipeline, harness.BuildNDJSON(eventJSON), platform.MediaTypeXNDJSON, "")
				res := harness.MustDecode[ingest.BatchResult](t, resp, err, http.StatusOK)
				if res.Durability != ingest.DurabilityTranslogSynced {
					t.Errorf("INV-INGEST-001 violation: durability = %q, want %q", res.Durability, ingest.DurabilityTranslogSynced)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := harness.NewServer(t)

			const queryNeedle = "synth_nrt_01"
			eventJSON := harness.MakeEventJSON(
				uuid.New().String(), harness.IdxTok01, harness.TenantTok01, harness.SvcTok01,
				string(domain.SeverityInfo), harness.EvtCodeX01, queryNeedle,
			)
			tc.ingestFn(t, server, eventJSON)

			preResp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, query.SearchRequest{Query: queryNeedle})
			pre := harness.MustDecode[query.SearchResponse](t, preResp, err, http.StatusOK)
			if pre.Total.Value != 0 {
				t.Errorf("INV-INGEST-001 violation: expected 0 hits pre-refresh, got %d", pre.Total.Value)
			}

			server.Refresh()

			postResp, err := server.Client().PostSearch(t.Context(), harness.SubTok01, query.SearchRequest{Query: queryNeedle})
			post := harness.MustDecode[query.SearchResponse](t, postResp, err, http.StatusOK)
			if post.Total.Value != 1 || len(post.Hits) != 1 {
				t.Errorf("expected 1 hit post-refresh, got total=%d hits=%d", post.Total.Value, len(post.Hits))
			}
		})
	}
}

func TestIngest_AuthorizationMediaTypesAndItemErrorMapping(t *testing.T) {
	t.Parallel()

	rejectedCases := [...]struct {
		name, subjectID, idxID, msg string
		wantCode                    domain.ErrorCode
		wantStatus                  int
		isBatch                     bool
	}{
		{
			name:       "unauthenticated single ingest returns 401 MISSING_SUBJECT_IDENTITY",
			subjectID:  "",
			idxID:      harness.IdxTok01,
			msg:        "synth_unauth",
			wantCode:   domain.CodeMissingSubject,
			wantStatus: http.StatusUnauthorized,
			isBatch:    false,
		},
		{
			name:       "unauthenticated batch ingest returns 401 MISSING_SUBJECT_IDENTITY",
			subjectID:  "",
			idxID:      harness.IdxTok01,
			msg:        "synth_unauth",
			wantCode:   domain.CodeMissingSubject,
			wantStatus: http.StatusUnauthorized,
			isBatch:    true,
		},
		{
			name:       "unauthorized subject ingest returns 403 FORBIDDEN",
			subjectID:  harness.SubTok02,
			idxID:      harness.IdxTok01,
			msg:        "synth_forbid",
			wantCode:   domain.CodeForbidden,
			wantStatus: http.StatusForbidden,
			isBatch:    false,
		},
		{
			name:       "index tenant mismatch returns 422 INVALID_LOGICAL_INDEX_OWNERSHIP",
			subjectID:  harness.SubPipeline,
			idxID:      harness.IdxTok04,
			msg:        "synth_mismatch",
			wantCode:   domain.CodeIndexMismatch,
			wantStatus: http.StatusUnprocessableEntity,
			isBatch:    false,
		},
	}

	for _, tc := range rejectedCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := harness.NewServer(t)
			eventJSON := harness.MakeEventJSON(uuid.New().String(), tc.idxID, harness.TenantTok01, harness.SvcTok01, string(domain.SeverityInfo), harness.EvtCodeX01, tc.msg)
			var (
				resp *harness.Response
				err  error
			)
			if tc.isBatch {
				resp, err = server.Client().PostBatch(t.Context(), tc.subjectID, harness.BuildNDJSON(eventJSON), platform.MediaTypeXNDJSON, "")
			} else {
				resp, err = server.Client().PostEvent(t.Context(), tc.subjectID, eventJSON)
			}
			errResp := harness.MustDecode[ingest.ErrorResponse](t, resp, err, tc.wantStatus)
			if errResp.Code != tc.wantCode {
				t.Errorf("code = %q, want %q", errResp.Code, tc.wantCode)
			}
			if calls := server.ES().BulkCalls(); calls != 0 {
				t.Errorf("BulkCalls = %d, want 0", calls)
			}
		})
	}

	t.Run("application/ndjson media type accepted for batch ingest", func(t *testing.T) {
		t.Parallel()
		server := harness.NewServer(t)
		ndjson := harness.BuildNDJSON(harness.MakeEventJSON(uuid.New().String(), harness.IdxTok01, harness.TenantTok01, harness.SvcTok01, string(domain.SeverityInfo), harness.EvtCodeX01, "synth_ndjson"))
		resp, err := server.Client().PostBatch(t.Context(), harness.SubPipeline, ndjson, platform.MediaTypeNDJSON, "")
		res := harness.MustDecode[ingest.BatchResult](t, resp, err, http.StatusOK)
		if res.SuccessfulItems != 1 || res.FailedItems != 0 {
			t.Errorf("unexpected counts: succ=%d fail=%d", res.SuccessfulItems, res.FailedItems)
		}
	})

	t.Run("CODE-008: ES 503 bulk item error maps to 503 SERVICE_UNAVAILABLE", func(t *testing.T) {
		t.Parallel()
		server := harness.NewServer(t)
		server.ES().SetBulkItemError(http.StatusServiceUnavailable, "es_rejected_execution_exception", "shard unavailable")
		eventJSON := harness.MakeEventJSON(uuid.New().String(), harness.IdxTok01, harness.TenantTok01, harness.SvcTok01, string(domain.SeverityInfo), harness.EvtCodeX01, "synth_503")
		resp, err := server.Client().PostEvent(t.Context(), harness.SubPipeline, eventJSON)
		errResp := harness.MustDecode[ingest.ErrorResponse](t, resp, err, http.StatusServiceUnavailable)
		if errResp.Code != ingest.CodeServiceUnavailable {
			t.Errorf("code = %q, want %q", errResp.Code, ingest.CodeServiceUnavailable)
		}
	})
}
