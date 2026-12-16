package features_test

import (
	"errors"
	"net/http"
	"testing"

	"github.com/flexer2006/findline-core/tests/e2e/harness"
)

func TestProbes_LivenessAndReadinessSeparation(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		setup        func(server *harness.Server)
		name         string
		route        string
		wantState    string
		wantStatus   int
		checkDetails bool
	}{
		{
			name:       "healthz returns 200 ok when healthy",
			route:      harness.RouteHealthz,
			wantStatus: http.StatusOK,
			wantState:  "ok",
		},
		{
			name:  "healthz stays 200 ok when datastores are down (INV-OPS-001)",
			route: harness.RouteHealthz,
			setup: func(server *harness.Server) {
				server.SetPostgresPingError(errors.New("synth_pg_down"))
				server.SetElasticsearchPingError(errors.New("synth_es_down"))
			},
			wantStatus: http.StatusOK,
			wantState:  "ok",
		},
		{
			name:       "livez returns 200 ok",
			route:      harness.RouteLivez,
			wantStatus: http.StatusOK,
			wantState:  "ok",
		},
		{
			name:         "readyz returns 200 ready with healthy datastore details",
			route:        harness.RouteReadyz,
			wantStatus:   http.StatusOK,
			wantState:    "ready",
			checkDetails: true,
		},
		{
			name:  "readyz returns 503 not_ready when postgres is down",
			route: harness.RouteReadyz,
			setup: func(server *harness.Server) {
				server.SetPostgresPingError(errors.New("synth_pg_timeout"))
			},
			wantStatus: http.StatusServiceUnavailable,
			wantState:  "not_ready",
		},
		{
			name:  "readyz returns 503 not_ready when elasticsearch is down",
			route: harness.RouteReadyz,
			setup: func(server *harness.Server) {
				server.SetElasticsearchPingError(errors.New("synth_es_unhealthy"))
			},
			wantStatus: http.StatusServiceUnavailable,
			wantState:  "not_ready",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := harness.NewServer(t)
			if tc.setup != nil {
				tc.setup(server)
			}

			resp, err := server.Client().Get(t.Context(), tc.route)
			body := harness.MustDecode[map[string]any](t, resp, err, tc.wantStatus)

			if body["status"] != tc.wantState {
				t.Errorf("%s status = %v, want %q", tc.route, body["status"], tc.wantState)
			}
			if tc.checkDetails {
				details, ok := body["details"].(map[string]any)
				if !ok || details["postgres"] != "ok" || details["elasticsearch"] != "ok" {
					t.Errorf("unexpected readyz details: %v", details)
				}
			}
		})
	}
}
