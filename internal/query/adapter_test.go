package query

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/elastic/elastic-transport-go/v8/elastictransport"
	esv9 "github.com/elastic/go-elasticsearch/v9"

	"github.com/flexer2006/findline-core/internal/domain"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func newRoundTripESClient(t *testing.T, fn roundTripFunc) ESClient {
	t.Helper()
	client, err := esv9.New(
		esv9.WithAddresses("http://localhost:9200"),
		esv9.WithTransportOptions(elastictransport.WithTransport(fn)),
	)
	if err != nil {
		t.Fatalf("esv9.New failed: %v", err)
	}
	return NewESClient(client)
}

func newHTTPResponse(status int, body string) *http.Response {
	return new(http.Response{
		StatusCode: status,
		Header:     http.Header{"X-Elastic-Product": []string{"Elasticsearch"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	})
}

func TestESClientAdapter_Search(t *testing.T) {
	t.Parallel()

	t.Run("non-PIT search sets index, ignore_unavailable, allow_no_indices, and timeout", func(t *testing.T) {
		t.Parallel()
		var gotPath, gotQuery string
		adapter := newRoundTripESClient(t, func(r *http.Request) (*http.Response, error) {
			gotPath = r.URL.Path
			gotQuery = r.URL.RawQuery
			return newHTTPResponse(http.StatusOK, `{"took":1,"hits":{"total":{"value":0,"relation":"eq"},"hits":[]}}`), nil
		})

		res, err := adapter.Search(t.Context(), strings.NewReader(`{}`), []string{"findline-events-idx1", "findline-events-idx2"}, 3*time.Second)
		if err != nil {
			t.Fatalf("Search failed: %v", err)
		}
		_ = res.Body.Close()

		if !strings.Contains(gotPath, "/findline-events-idx1%2Cfindline-events-idx2/_search") &&
			!strings.Contains(gotPath, "/findline-events-idx1,findline-events-idx2/_search") {
			t.Errorf("unexpected Search path: %s", gotPath)
		}
		for _, param := range [...]string{"ignore_unavailable=true", "allow_no_indices=true", "track_total_hits=true", "timeout=3000ms"} {
			if !strings.Contains(gotQuery, param) {
				t.Errorf("query %q missing %q", gotQuery, param)
			}
		}
	})

	t.Run("PIT search omits index path and unavailable flags", func(t *testing.T) {
		t.Parallel()
		var gotPath, gotQuery string
		adapter := newRoundTripESClient(t, func(r *http.Request) (*http.Response, error) {
			gotPath = r.URL.Path
			gotQuery = r.URL.RawQuery
			return newHTTPResponse(http.StatusOK, `{"took":1,"hits":{"total":{"value":0,"relation":"eq"},"hits":[]}}`), nil
		})

		res, err := adapter.Search(t.Context(), strings.NewReader(`{"pit":{"id":"p1"}}`), nil, 3*time.Second)
		if err != nil {
			t.Fatalf("Search failed: %v", err)
		}
		_ = res.Body.Close()

		if gotPath != "/_search" {
			t.Errorf("path = %q, want /_search", gotPath)
		}
		if strings.Contains(gotQuery, "ignore_unavailable") || strings.Contains(gotQuery, "allow_no_indices") {
			t.Errorf("PIT search should not set index flags, got query %q", gotQuery)
		}
	})
}

func TestESClientAdapter_OpenPointInTime(t *testing.T) {
	t.Parallel()

	t.Run("opens PIT with ignore_unavailable=true and decodes ID", func(t *testing.T) {
		t.Parallel()
		var gotPath, gotQuery string
		adapter := newRoundTripESClient(t, func(r *http.Request) (*http.Response, error) {
			gotPath = r.URL.Path
			gotQuery = r.URL.RawQuery
			return newHTTPResponse(http.StatusOK, `{"id":"pit_abc"}`), nil
		})

		pitID, err := adapter.OpenPointInTime(t.Context(), []string{"findline-events-idx1"}, 0)
		if err != nil {
			t.Fatalf("OpenPointInTime failed: %v", err)
		}
		if pitID != "pit_abc" {
			t.Errorf("pitID = %q, want pit_abc", pitID)
		}
		if !strings.Contains(gotPath, "/findline-events-idx1/_pit") {
			t.Errorf("path = %q, want /findline-events-idx1/_pit", gotPath)
		}
		if !strings.Contains(gotQuery, "ignore_unavailable=true") || !strings.Contains(gotQuery, "keep_alive=120000ms") {
			t.Errorf("query = %q, want ignore_unavailable=true and keep_alive=120000ms", gotQuery)
		}
	})

	t.Run("maps error statuses and transport failures", func(t *testing.T) {
		t.Parallel()
		cases := [...]struct {
			wantErr, rtErr error
			name, body     string
			status         int
		}{
			{name: "504 timeout", status: http.StatusGatewayTimeout, body: `{"error":"timeout"}`, wantErr: domain.ErrQueryTimeout},
			{name: "503 storage unavailable", status: http.StatusServiceUnavailable, body: `{"error":"down"}`, wantErr: domain.ErrStorageUnavailable},
			{name: "transport deadline", rtErr: context.DeadlineExceeded, wantErr: context.DeadlineExceeded},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				adapter := newRoundTripESClient(t, func(_ *http.Request) (*http.Response, error) {
					if tc.rtErr != nil {
						return nil, tc.rtErr
					}
					return newHTTPResponse(tc.status, tc.body), nil
				})
				_, err := adapter.OpenPointInTime(t.Context(), []string{"findline-events-idx1"}, time.Minute)
				if !errors.Is(err, tc.wantErr) {
					t.Errorf("got %v, want %v", err, tc.wantErr)
				}
			})
		}

		badJSON := newRoundTripESClient(t, func(_ *http.Request) (*http.Response, error) {
			return newHTTPResponse(http.StatusOK, `{not-json`), nil
		})
		if _, err := badJSON.OpenPointInTime(t.Context(), []string{"findline-events-idx1"}, time.Minute); err == nil {
			t.Error("expected decode error for malformed JSON")
		}
	})
}

func TestESClientAdapter_ClosePointInTime(t *testing.T) {
	t.Parallel()

	t.Run("closes PIT successfully", func(t *testing.T) {
		t.Parallel()
		var gotMethod, gotPath, gotBody string
		adapter := newRoundTripESClient(t, func(r *http.Request) (*http.Response, error) {
			gotMethod = r.Method
			gotPath = r.URL.Path
			b, readErr := io.ReadAll(r.Body)
			if readErr != nil {
				return nil, readErr
			}
			gotBody = string(b)
			return newHTTPResponse(http.StatusOK, `{"succeeded":true,"num_freed":1}`), nil
		})

		if err := adapter.ClosePointInTime(t.Context(), "pit_xyz"); err != nil {
			t.Fatalf("ClosePointInTime failed: %v", err)
		}
		if gotMethod != http.MethodDelete || gotPath != "/_pit" || gotBody != `{"id":"pit_xyz"}` {
			t.Errorf("got %s %s body=%s", gotMethod, gotPath, gotBody)
		}
	})

	t.Run("maps 404, search_context_missing_exception, num_freed=0, 504, and 503", func(t *testing.T) {
		t.Parallel()
		cases := [...]struct {
			wantErr, rtErr error
			name, body     string
			status         int
		}{
			{name: "404 not found", status: http.StatusNotFound, body: `{"error":"not_found"}`, wantErr: ErrPITNotFound},
			{name: "400 search_context_missing", status: http.StatusBadRequest, body: `{"error":{"type":"search_context_missing_exception"}}`, wantErr: ErrPITNotFound},
			{name: "200 num_freed=0", status: http.StatusOK, body: `{"succeeded":false,"num_freed":0}`, wantErr: ErrPITNotFound},
			{name: "504 timeout", status: http.StatusGatewayTimeout, body: `{"error":"timeout"}`, wantErr: domain.ErrQueryTimeout},
			{name: "503 unavailable", status: http.StatusServiceUnavailable, body: `{"error":"down"}`, wantErr: domain.ErrStorageUnavailable},
			{name: "transport error", rtErr: errors.New("dial failed"), wantErr: nil},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				adapter := newRoundTripESClient(t, func(_ *http.Request) (*http.Response, error) {
					if tc.rtErr != nil {
						return nil, tc.rtErr
					}
					return newHTTPResponse(tc.status, tc.body), nil
				})
				err := adapter.ClosePointInTime(t.Context(), "pit_xyz")
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
					t.Errorf("got %v, want %v", err, tc.wantErr)
				}
			})
		}

		emptyBody := newRoundTripESClient(t, func(_ *http.Request) (*http.Response, error) {
			return newHTTPResponse(http.StatusOK, ""), nil
		})
		if err := emptyBody.ClosePointInTime(t.Context(), "pit_xyz"); err != nil {
			t.Errorf("expected nil on empty 200 body, got %v", err)
		}

		badJSON := newRoundTripESClient(t, func(_ *http.Request) (*http.Response, error) {
			return newHTTPResponse(http.StatusOK, `{bad`), nil
		})
		if err := badJSON.ClosePointInTime(t.Context(), "pit_xyz"); err == nil {
			t.Error("expected decode error for malformed JSON")
		}
	})
}
