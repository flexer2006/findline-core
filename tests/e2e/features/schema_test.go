package features_test

import (
	"fmt"
	"net/http"
	"testing"
	"uuid"

	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/tests/e2e/harness"
)

func TestSchema_PayloadArbitraryFields(t *testing.T) {
	t.Parallel()
	server := harness.NewServer(t)

	eventWithPayload := fmt.Sprintf(`{
		"event_id": %q,
		"timestamp": %q,
		"logical_index_id": %q,
		"tenant_id": %q,
		"service": %q,
		"severity": %q,
		"event_code": %q,
		"message": "synth_msg_payload_01",
		"host": %q,
		"trace_id": %q,
		"payload": {
			"k_str": "v_str_01",
			"k_int": 42,
			"k_flt": 99.9,
			"k_bool": true,
			"k_ip": %q,
			"k_ua": %q
		}
	}`,
		uuid.New().String(), harness.SynthEpochTS, harness.IdxTok01, harness.TenantTok01,
		harness.SvcTok01, string(domain.SeverityInfo), harness.EvtCodeX01,
		harness.SynthHost01, harness.SynthTrace01, harness.SynthIP01, harness.SynthAgent01,
	)

	resp, err := server.Client().PostEvent(t.Context(), harness.SubPipeline, eventWithPayload)
	harness.MustStatus(t, resp, err, http.StatusCreated)
}

func TestSchema_InvalidEventRejections(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		buildEvent func(id string) string
		name       string
	}{
		{
			name: "invalid UUID event_id rejected with 400",
			buildEvent: func(_ string) string {
				return harness.MakeEventJSON("not-a-valid-uuid", harness.IdxTok01, harness.TenantTok01, harness.SvcTok01, string(domain.SeverityInfo), harness.EvtCodeX01, "synth_msg_01")
			},
		},
		{
			name: "non-UTC timestamp offset rejected with 400",
			buildEvent: func(id string) string {
				return harness.MakeEventAtJSON(id, "2000-01-01T00:00:00+03:00", harness.IdxTok01, harness.TenantTok01, harness.SvcTok01, string(domain.SeverityInfo), harness.EvtCodeX01, "synth_msg_01")
			},
		},
		{
			name: "unrecognized severity enum rejected with 400",
			buildEvent: func(id string) string {
				return harness.MakeEventJSON(id, harness.IdxTok01, harness.TenantTok01, harness.SvcTok01, "INVALID_SEV", harness.EvtCodeX01, "synth_msg_01")
			},
		},
		{
			name: "missing required service and event_code rejected with 400",
			buildEvent: func(id string) string {
				return fmt.Sprintf(`{"event_id":%q,"timestamp":%q,"logical_index_id":%q,"tenant_id":%q,"severity":%q,"message":"synth_msg_01","payload":{},"host":%q,"trace_id":%q}`,
					id, harness.SynthEpochTS, harness.IdxTok01, harness.TenantTok01, string(domain.SeverityInfo), harness.SynthHost01, harness.SynthTrace01,
				)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := harness.NewServer(t)

			resp, err := server.Client().PostEvent(t.Context(), harness.SubPipeline, tc.buildEvent(uuid.New().String()))
			harness.MustStatus(t, resp, err, http.StatusBadRequest)
		})
	}
}
