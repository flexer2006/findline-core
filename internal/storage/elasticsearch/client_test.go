package elasticsearch

import (
	"context"
	"crypto/tls"
	jsonv2 "encoding/json/v2"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	esv9 "github.com/elastic/go-elasticsearch/v9"
	"github.com/elastic/go-elasticsearch/v9/esapi"

	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/platform"
	"github.com/flexer2006/findline-core/tests/testutil"
)

const (
	testESAddress        = "http://127.0.0.1:9200"
	testHeaderProduct    = "X-Elastic-Product"
	testProductValue     = "Elasticsearch"
	testContentTypeJSON  = "application/json"
	testAckTrueBody      = `{"acknowledged": true}`
	testAckFalseBody     = `{"acknowledged": false}`
	testInvalidJSONBody  = `not-json`
	testPingOKBody       = `{"name":"tok_node_01","cluster_name":"tok_cluster_01","version":{"number":"9.5.2"}}`
	testMasterNotFound   = `{"error":{"type":"master_not_discovered_exception","reason":"tok_no_master"}}`
	testClusterBlockBody = `{"error":{"type":"cluster_block_exception","reason":"tok_blocked"}}`
	testBadRequestBody   = `{"error":{"type":"illegal_argument_exception","reason":"tok_bad_syntax"}}`

	testRequestID        = "tok_req_01"
	testTimeoutStandard  = 2 * time.Second
	testTimeoutShort     = 1 * time.Second
	testTimeoutFast      = 200 * time.Millisecond
	testDeadlineShort    = 200 * time.Millisecond
	testServerSlowDelay  = 1 * time.Second
	testBudgetSufficient = 500 * time.Millisecond
	testBudgetTooShort   = 100 * time.Millisecond
	concurrentPingCount  = 16

	testILMPath              = "/_ilm/policy/" + ILMPolicyName
	testSettingsTemplatePath = "/_component_template/" + ComponentTemplateSettingsName
	testMappingsTemplatePath = "/_component_template/" + ComponentTemplateMappingsName
	testIndexTemplatePath    = "/_index_template/" + IndexTemplateName

	testTemplateILMJSON      = `{"policy":{"phases":{"hot":{"actions":{"rollover":{"max_primary_shard_size":"20GB"}}}}}}`
	testTemplateSettingsJSON = `{"template":{"settings":{"index":{"lifecycle":{"name":"` + ILMPolicyName + `"}}}}}`
	testTemplateMappingsJSON = `{"template":{"mappings":{"dynamic":"strict","properties":{"event_id":{"type":"keyword"}}}}}`
	testTemplateIndexJSON    = `{"index_patterns":["tok-events-*"],"data_stream":{},"composed_of":["` + ComponentTemplateSettingsName + `","` + ComponentTemplateMappingsName + `"]}`

	testCACertFileName    = "tok_ca.pem"
	testPEMCertBlockType  = "CERTIFICATE"
	testFilePermOwnerOnly = 0o600
)

func TestMain(m *testing.M) {
	testutil.VerifyTestMain(m)
}

type recordedRequest struct {
	method, path, body, opaqueID string
}

func wrapClient(client *esv9.Client, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = (config.Elasticsearch{}).WithDefaults().Timeout
	}
	return new(Client{
		es:      client,
		timeout: timeout,
	})
}

func bootstrapDir(ctx context.Context, c *Client, templatesDir string) (err error) {
	if c.es == nil {
		return domain.NewError(domain.ErrInternal, "elasticsearch client is not initialized")
	}
	root, openErr := os.OpenRoot(templatesDir)
	if openErr != nil {
		return openErr
	}
	defer func() { err = platform.CloseWithErr(root, err) }()
	return c.bootstrapFS(ctx, root.FS(), bootstrapRootDir)
}

func newTestClient(t *testing.T, handler http.HandlerFunc, timeout time.Duration) *Client {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	client, err := New(config.Elasticsearch{
		Addresses: []string{server.URL},
		Timeout:   timeout,
	})
	if err != nil {
		t.Fatalf("failed to create es client: %v", err)
	}

	cleanupCtx := context.WithoutCancel(t.Context())
	t.Cleanup(func() {
		if closeErr := client.Close(cleanupCtx); closeErr != nil {
			t.Errorf("close test ES client: %v", closeErr)
		}
	})
	return client
}

func newRecordingESServer(t *testing.T) (client *Client, getRequests func() []recordedRequest) {
	t.Helper()
	var mu sync.Mutex
	var requests []recordedRequest

	client = newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		body, rErr := io.ReadAll(r.Body)
		if rErr != nil {
			t.Errorf("io.ReadAll failed: %v", rErr)
		}
		mu.Lock()
		requests = append(requests, recordedRequest{
			method:   r.Method,
			path:     r.URL.Path,
			body:     string(body),
			opaqueID: r.Header.Get(HeaderOpaqueID),
		})
		mu.Unlock()

		w.Header().Set("Content-Type", testContentTypeJSON)
		w.Header().Set(testHeaderProduct, testProductValue)
		w.WriteHeader(http.StatusOK)
		if _, wErr := w.Write([]byte(testAckTrueBody)); wErr != nil {
			t.Errorf("write failed: %v", wErr)
		}
	}, testTimeoutStandard)

	return client, func() []recordedRequest {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(requests)
	}
}

func writeTestTemplates(t *testing.T, files map[string]string) string {
	t.Helper()
	tmpDir := t.TempDir()
	for name, content := range files {
		p := filepath.Join(tmpDir, name)
		if err := os.WriteFile(p, []byte(content), testFilePermOwnerOnly); err != nil {
			t.Fatalf("WriteFile %s failed: %v", name, err)
		}
	}
	return tmpDir
}

func minimalTemplateFiles() map[string]string {
	return map[string]string{
		ILMPolicyFileName:                 `{}`,
		ComponentTemplateSettingsFileName: `{}`,
		ComponentTemplateMappingsFileName: `{}`,
		IndexTemplateFileName:             `{}`,
	}
}

func TestNew_DefaultsAndConfig(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name       string
		cfg        config.Elasticsearch
		checkTrans bool
	}{
		{
			name: "explicit configuration with timeout",
			cfg: config.Elasticsearch{
				Addresses: []string{testESAddress},
				Timeout:   testTimeoutStandard,
			},
			checkTrans: true,
		},
		{
			name:       "empty configuration defaults",
			cfg:        config.Elasticsearch{},
			checkTrans: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			client, err := New(tc.cfg)
			if err != nil {
				t.Fatalf("unexpected error creating client: %v", err)
			}
			cleanupCtx := context.WithoutCancel(t.Context())
			t.Cleanup(func() {
				if closeErr := client.Close(cleanupCtx); closeErr != nil {
					t.Errorf("close ES client: %v", closeErr)
				}
			})

			if client == nil || client.Client() == nil {
				t.Fatalf("expected non-nil client")
			}

			if tc.checkTrans {
				transport := client.Transport()
				if transport == nil {
					t.Fatalf("expected non-nil custom transport")
				}
				if transport.MaxIdleConns != defaultMaxIdleConns {
					t.Errorf("expected MaxIdleConns=%d, got %d", defaultMaxIdleConns, transport.MaxIdleConns)
				}
				if transport.MaxIdleConnsPerHost != defaultMaxIdleConnsPerHost {
					t.Errorf("expected MaxIdleConnsPerHost=%d, got %d", defaultMaxIdleConnsPerHost, transport.MaxIdleConnsPerHost)
				}
				if transport.IdleConnTimeout != defaultIdleConnTimeout {
					t.Errorf("expected IdleConnTimeout=%v, got %v", defaultIdleConnTimeout, transport.IdleConnTimeout)
				}
				if transport.ResponseHeaderTimeout != testTimeoutStandard {
					t.Errorf("expected ResponseHeaderTimeout=%v, got %v", testTimeoutStandard, transport.ResponseHeaderTimeout)
				}
				if transport.TLSClientConfig == nil || transport.TLSClientConfig.MinVersion != tls.VersionTLS13 {
					t.Errorf("expected TLSClientConfig.MinVersion=TLS 1.3, got %+v", transport.TLSClientConfig)
				}
			}
		})
	}
}

func TestNew_TLSWithCACertFile(t *testing.T) {
	t.Parallel()

	t.Run("connects over TLS 1.3 using configured CA PEM file", func(t *testing.T) {
		t.Parallel()

		var negotiatedVersion atomic.Uint32
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.TLS != nil {
				negotiatedVersion.Store(uint32(r.TLS.Version))
			}
			w.Header().Set(testHeaderProduct, testProductValue)
			w.WriteHeader(http.StatusOK)
			if _, wErr := w.Write([]byte(testPingOKBody)); wErr != nil {
				t.Errorf("write failed: %v", wErr)
			}
		}))
		t.Cleanup(srv.Close)

		certPEM := pem.EncodeToMemory(new(pem.Block{
			Type:  testPEMCertBlockType,
			Bytes: srv.Certificate().Raw,
		}))
		caPath := filepath.Join(t.TempDir(), testCACertFileName)
		if err := os.WriteFile(caPath, certPEM, testFilePermOwnerOnly); err != nil {
			t.Fatalf("write CA PEM: %v", err)
		}

		client, err := New(config.Elasticsearch{
			Addresses:  []string{srv.URL},
			CACertFile: caPath,
			Timeout:    testTimeoutStandard,
		})
		if err != nil {
			t.Fatalf("New with CACertFile failed: %v", err)
		}
		cleanupCtx := context.WithoutCancel(t.Context())
		t.Cleanup(func() {
			if closeErr := client.Close(cleanupCtx); closeErr != nil {
				t.Errorf("close ES client: %v", closeErr)
			}
		})

		if pingErr := client.Ping(t.Context()); pingErr != nil {
			t.Fatalf("Ping over TLS 1.3 failed: %v", pingErr)
		}
		if got := negotiatedVersion.Load(); got != tls.VersionTLS13 {
			t.Errorf("negotiated TLS version = 0x%x, want TLS 1.3 (0x%x)", got, tls.VersionTLS13)
		}
	})

	t.Run("missing CA cert file returns error", func(t *testing.T) {
		t.Parallel()

		_, err := New(config.Elasticsearch{
			Addresses:  []string{testESAddress},
			CACertFile: filepath.Join(t.TempDir(), "tok_missing_ca.pem"),
		})
		if err == nil {
			t.Fatal("expected error for missing CACertFile, got nil")
		}
	})

	t.Run("invalid PEM CA cert file returns error", func(t *testing.T) {
		t.Parallel()

		caPath := filepath.Join(t.TempDir(), testCACertFileName)
		if err := os.WriteFile(caPath, []byte("tok-not-a-pem-cert"), testFilePermOwnerOnly); err != nil {
			t.Fatalf("write invalid PEM: %v", err)
		}
		_, err := New(config.Elasticsearch{
			Addresses:  []string{testESAddress},
			CACertFile: caPath,
		})
		if err == nil {
			t.Fatal("expected error for malformed CACertFile, got nil")
		}
	})
}

func TestNew_OpaqueIDInterceptorAndRetryBounds(t *testing.T) {
	t.Parallel()

	t.Run("forwards X-Opaque-Id header from request context", func(t *testing.T) {
		t.Parallel()

		client, getRequests := newRecordingESServer(t)
		ctx := platform.ContextWithRequestID(t.Context(), testRequestID)
		if err := client.Ping(ctx); err != nil {
			t.Fatalf("Ping failed: %v", err)
		}
		reqs := getRequests()
		if len(reqs) != 1 {
			t.Fatalf("expected 1 ping request, got %d", len(reqs))
		}
		if reqs[0].opaqueID != testRequestID {
			t.Errorf("%s = %q, want %q", HeaderOpaqueID, reqs[0].opaqueID, testRequestID)
		}
	})

	t.Run("does not retry when context deadline expires", func(t *testing.T) {
		t.Parallel()

		var hits atomic.Int32
		client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			timer := time.NewTimer(testServerSlowDelay)
			defer timer.Stop()
			select {
			case <-r.Context().Done():
			case <-timer.C:
				w.Header().Set(testHeaderProduct, testProductValue)
				w.WriteHeader(http.StatusOK)
			}
		}, testDeadlineShort)

		err := client.Ping(t.Context())
		if !errors.Is(err, domain.ErrStorageUnavailable) {
			t.Fatalf("expected ErrStorageUnavailable on timeout, got %v", err)
		}
		if got := hits.Load(); got != 1 {
			t.Errorf("expected exactly 1 attempt on context deadline (no retries), got %d", got)
		}
	})

	t.Run("shouldRetryESError respects 250ms remaining deadline budget", func(t *testing.T) {
		t.Parallel()

		shortCtx, cancelShort := context.WithTimeout(t.Context(), testBudgetTooShort)
		defer cancelShort()
		shortReq, err := http.NewRequestWithContext(shortCtx, http.MethodGet, testESAddress, http.NoBody)
		if err != nil {
			t.Fatalf("NewRequestWithContext: %v", err)
		}
		if shouldRetryESError(shortReq, errors.New("temporary error")) {
			t.Error("expected shouldRetryESError=false when remaining deadline < 250ms")
		}

		longCtx, cancelLong := context.WithTimeout(t.Context(), testBudgetSufficient)
		defer cancelLong()
		longReq, err := http.NewRequestWithContext(longCtx, http.MethodGet, testESAddress, http.NoBody)
		if err != nil {
			t.Fatalf("NewRequestWithContext: %v", err)
		}
		if !shouldRetryESError(longReq, errors.New("temporary error")) {
			t.Error("expected shouldRetryESError=true when remaining deadline >= 250ms")
		}
	})

	t.Run("retry backoff bounds and post-final zero sleep", func(t *testing.T) {
		t.Parallel()

		if got := esRetryBackoff(0); got != 0 {
			t.Errorf("esRetryBackoff(0) = %v, want 0", got)
		}
		if got := esRetryBackoff(1); got != defaultRetryBackoffBase {
			t.Errorf("esRetryBackoff(1) = %v, want %v", got, defaultRetryBackoffBase)
		}
		if got := esRetryBackoff(defaultMaxRetries + 1); got != 0 {
			t.Errorf("esRetryBackoff(maxRetries+1) = %v, want 0", got)
		}
	})
}

func TestPing_Scenarios(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		expectedErr error
		setupClient func(t *testing.T) *Client
		name        string
		wantErr     bool
	}{
		{
			name: "successful ping returns nil",
			setupClient: func(t *testing.T) *Client {
				t.Helper()
				return newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set(testHeaderProduct, testProductValue)
					if r.Method == http.MethodHead || r.Method == http.MethodGet {
						w.WriteHeader(http.StatusOK)
						if _, wErr := w.Write([]byte(testPingOKBody)); wErr != nil {
							t.Errorf("write failed: %v", wErr)
						}
						return
					}
					http.NotFound(w, r)
				}, testTimeoutShort)
			},
			wantErr:     false,
			expectedErr: nil,
		},
		{
			name: "cluster error 503 returns ErrStorageUnavailable",
			setupClient: func(t *testing.T) *Client {
				t.Helper()
				return newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(http.StatusServiceUnavailable)
					if _, wErr := w.Write([]byte(testClusterBlockBody)); wErr != nil {
						t.Errorf("write failed: %v", wErr)
					}
				}, testTimeoutShort)
			},
			wantErr:     true,
			expectedErr: domain.ErrStorageUnavailable,
		},
		{
			name: "network failure returns ErrStorageUnavailable",
			setupClient: func(t *testing.T) *Client {
				t.Helper()
				closedSrv := httptest.NewServer(http.NotFoundHandler())
				closedURL := closedSrv.URL
				closedSrv.Close()

				esClient, err := esv9.New(esv9.WithAddresses(closedURL))
				if err != nil {
					t.Fatalf("failed to create es client: %v", err)
				}
				c := wrapClient(esClient, testTimeoutFast)
				cleanupCtx := context.WithoutCancel(t.Context())
				t.Cleanup(func() {
					if closeErr := c.Close(cleanupCtx); closeErr != nil {
						t.Errorf("close ES client: %v", closeErr)
					}
				})
				return c
			},
			wantErr:     true,
			expectedErr: domain.ErrStorageUnavailable,
		},
		{
			name: "nil inner client returns ErrStorageUnavailable",
			setupClient: func(_ *testing.T) *Client {
				return new(Client{es: nil})
			},
			wantErr:     true,
			expectedErr: domain.ErrStorageUnavailable,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			client := tc.setupClient(t)
			err := client.Ping(t.Context())
			if (err != nil) != tc.wantErr {
				t.Fatalf("client.Ping() error = %v, wantErr %v", err, tc.wantErr)
			}
			if tc.expectedErr != nil && !errors.Is(err, tc.expectedErr) {
				t.Fatalf("expected error %v, got %v", tc.expectedErr, err)
			}
		})
	}
}

func TestPing_RequireBootstrap(t *testing.T) {
	t.Parallel()

	t.Run("serializes concurrent pings and bootstraps embedded templates once", func(t *testing.T) {
		t.Parallel()

		var putCount atomic.Int32
		client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", testContentTypeJSON)
			w.Header().Set(testHeaderProduct, testProductValue)
			if r.Method == http.MethodPut {
				putCount.Add(1)
				w.WriteHeader(http.StatusOK)
				if _, wErr := w.Write([]byte(testAckTrueBody)); wErr != nil {
					t.Errorf("write failed: %v", wErr)
				}
				return
			}
			w.WriteHeader(http.StatusOK)
			if _, wErr := w.Write([]byte(testPingOKBody)); wErr != nil {
				t.Errorf("write failed: %v", wErr)
			}
		}, testTimeoutStandard)
		client.SetRequireBootstrap(true)

		errCh := make(chan error, concurrentPingCount)
		for range concurrentPingCount {
			go func() {
				errCh <- client.Ping(t.Context())
			}()
		}
		for range concurrentPingCount {
			if err := <-errCh; err != nil {
				t.Errorf("concurrent Ping() error: %v", err)
			}
		}

		if got := putCount.Load(); got != 4 {
			t.Errorf("expected exactly 4 bootstrap PUTs across %d concurrent pings, got %d", concurrentPingCount, got)
		}
	})

	t.Run("bootstrap failure surfaces ErrStorageUnavailable and allows retry", func(t *testing.T) {
		t.Parallel()

		var failPut atomic.Bool
		failPut.Store(true)
		client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", testContentTypeJSON)
			w.Header().Set(testHeaderProduct, testProductValue)
			if r.Method == http.MethodPut && failPut.Load() {
				w.WriteHeader(http.StatusBadRequest)
				if _, wErr := w.Write([]byte(testBadRequestBody)); wErr != nil {
					t.Errorf("write failed: %v", wErr)
				}
				return
			}
			w.WriteHeader(http.StatusOK)
			if r.Method == http.MethodPut {
				if _, wErr := w.Write([]byte(testAckTrueBody)); wErr != nil {
					t.Errorf("write failed: %v", wErr)
				}
				return
			}
			if _, wErr := w.Write([]byte(testPingOKBody)); wErr != nil {
				t.Errorf("write failed: %v", wErr)
			}
		}, testTimeoutStandard)
		client.SetRequireBootstrap(true)

		if err := client.Ping(t.Context()); !errors.Is(err, domain.ErrStorageUnavailable) {
			t.Fatalf("expected ErrStorageUnavailable when bootstrap fails, got: %v", err)
		}
		if client.bootstrapped.Load() {
			t.Fatal("expected bootstrapped flag to stay false on failure")
		}

		failPut.Store(false)
		if err := client.Ping(t.Context()); err != nil {
			t.Fatalf("retry Ping() unexpected error: %v", err)
		}
		if !client.bootstrapped.Load() {
			t.Fatal("expected bootstrapped flag to be true after recovery")
		}
	})
}

func TestClose(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		setupClient func(t *testing.T) *Client
		name        string
	}{
		{
			name: "nil client closes cleanly",
			setupClient: func(_ *testing.T) *Client {
				return new(Client{es: nil})
			},
		},
		{
			name: "valid client with transport closes idempotently",
			setupClient: func(t *testing.T) *Client {
				t.Helper()
				cfg := config.Elasticsearch{
					Addresses: []string{testESAddress},
					Timeout:   testTimeoutShort,
				}
				client, err := New(cfg)
				if err != nil {
					t.Fatalf("unexpected error creating client: %v", err)
				}
				return client
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			client := tc.setupClient(t)
			if err := client.Close(t.Context()); err != nil {
				t.Fatalf("expected nil error closing client, got: %v", err)
			}
			if err := client.Close(t.Context()); err != nil {
				t.Fatalf("expected nil error on second close: %v", err)
			}
		})
	}
}

func TestBootstrapTemplates_Success(t *testing.T) {
	t.Parallel()

	client, getRequests := newRecordingESServer(t)

	tmpDir := writeTestTemplates(t, map[string]string{
		ILMPolicyFileName:                 testTemplateILMJSON,
		ComponentTemplateSettingsFileName: testTemplateSettingsJSON,
		ComponentTemplateMappingsFileName: testTemplateMappingsJSON,
		IndexTemplateFileName:             testTemplateIndexJSON,
	})

	ctx := platform.ContextWithRequestID(t.Context(), testRequestID)
	if err := bootstrapDir(ctx, client, tmpDir); err != nil {
		t.Fatalf("unexpected bootstrap error: %v", err)
	}

	requests := getRequests()
	expectedPaths := [...]struct {
		method, path string
	}{
		{http.MethodPut, testILMPath},
		{http.MethodPut, testSettingsTemplatePath},
		{http.MethodPut, testMappingsTemplatePath},
		{http.MethodPut, testIndexTemplatePath},
	}

	if len(requests) != len(expectedPaths) {
		t.Fatalf("expected %d requests, got %d", len(expectedPaths), len(requests))
	}

	for i, exp := range expectedPaths {
		if requests[i].method != exp.method {
			t.Errorf("request %d: expected method %s, got %s", i, exp.method, requests[i].method)
		}
		if requests[i].path != exp.path {
			t.Errorf("request %d: expected path %s, got %s", i, exp.path, requests[i].path)
		}
		if requests[i].opaqueID != testRequestID {
			t.Errorf("request %d: %s = %q, want %q", i, HeaderOpaqueID, requests[i].opaqueID, testRequestID)
		}

		var js map[string]any
		if err := jsonv2.Unmarshal([]byte(requests[i].body), &js); err != nil {
			t.Errorf("request %d body is not valid JSON: %v", i, err)
		}
	}
}

func TestBootstrapEmbedded_RealArtifacts(t *testing.T) {
	t.Parallel()

	client, getRequests := newRecordingESServer(t)
	if err := client.BootstrapEmbedded(t.Context()); err != nil {
		t.Fatalf("BootstrapEmbedded failed: %v", err)
	}

	requests := getRequests()
	if len(requests) != 4 {
		t.Fatalf("expected 4 template requests, got %d", len(requests))
	}

	var ilm map[string]any
	if err := jsonv2.Unmarshal([]byte(requests[0].body), &ilm); err != nil {
		t.Fatalf("unmarshal ilm_policy.json: %v", err)
	}
	if !strings.Contains(requests[0].body, `"readonly"`) {
		t.Errorf("ilm_policy.json missing readonly action: %s", requests[0].body)
	}
	if !strings.Contains(requests[3].body, `"allow_auto_create": true`) && !strings.Contains(requests[3].body, `"allow_auto_create":true`) {
		t.Errorf("index_template.json missing allow_auto_create: true: %s", requests[3].body)
	}
}

func TestBootstrapTemplates_ErrorHandling(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		setup func(t *testing.T) (*Client, string)
		name  string
	}{
		{
			name: "missing template file",
			setup: func(t *testing.T) (*Client, string) {
				t.Helper()
				client := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set(testHeaderProduct, testProductValue)
					w.WriteHeader(http.StatusOK)
					if _, wErr := w.Write([]byte(testAckTrueBody)); wErr != nil {
						t.Errorf("write failed: %v", wErr)
					}
				}, testTimeoutStandard)

				tmpDir := writeTestTemplates(t, map[string]string{
					ILMPolicyFileName:                 `{}`,
					ComponentTemplateSettingsFileName: `{}`,
					ComponentTemplateMappingsFileName: `{}`,
				})
				return client, tmpDir
			},
		},
		{
			name: "symlink escaping templates directory rejected by os.OpenRoot",
			setup: func(t *testing.T) (*Client, string) {
				t.Helper()
				client := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set(testHeaderProduct, testProductValue)
					w.WriteHeader(http.StatusOK)
					if _, wErr := w.Write([]byte(testAckTrueBody)); wErr != nil {
						t.Errorf("write failed: %v", wErr)
					}
				}, testTimeoutStandard)

				outsideFile := filepath.Join(t.TempDir(), "tok_outside.json")
				if err := os.WriteFile(outsideFile, []byte(`{}`), testFilePermOwnerOnly); err != nil {
					t.Fatalf("write outside file: %v", err)
				}
				tmpDir := writeTestTemplates(t, map[string]string{
					ComponentTemplateSettingsFileName: `{}`,
					ComponentTemplateMappingsFileName: `{}`,
					IndexTemplateFileName:             `{}`,
				})
				if err := os.Symlink(outsideFile, filepath.Join(tmpDir, ILMPolicyFileName)); err != nil {
					t.Fatalf("create symlink: %v", err)
				}
				return client, tmpDir
			},
		},
		{
			name: "unacknowledged 200 OK response fails",
			setup: func(t *testing.T) (*Client, string) {
				t.Helper()
				client := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set(testHeaderProduct, testProductValue)
					w.WriteHeader(http.StatusOK)
					if _, wErr := w.Write([]byte(testAckFalseBody)); wErr != nil {
						t.Errorf("write failed: %v", wErr)
					}
				}, testTimeoutStandard)
				return client, writeTestTemplates(t, minimalTemplateFiles())
			},
		},
		{
			name: "invalid JSON in 200 OK response fails",
			setup: func(t *testing.T) (*Client, string) {
				t.Helper()
				client := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set(testHeaderProduct, testProductValue)
					w.WriteHeader(http.StatusOK)
					if _, wErr := w.Write([]byte(testInvalidJSONBody)); wErr != nil {
						t.Errorf("write failed: %v", wErr)
					}
				}, testTimeoutStandard)
				return client, writeTestTemplates(t, minimalTemplateFiles())
			},
		},
		{
			name: "nil client returns error",
			setup: func(t *testing.T) (*Client, string) {
				t.Helper()
				return new(Client{es: nil}), t.TempDir()
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			client, dir := tc.setup(t)
			if err := bootstrapDir(t.Context(), client, dir); err == nil {
				t.Fatalf("expected error in %s, got nil", tc.name)
			}
		})
	}
}

func TestBootstrapTemplates_RetryOnMasterNotDiscovered(t *testing.T) {
	t.Parallel()

	var ilmAttempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(testHeaderProduct, testProductValue)
		if r.URL.Path == testILMPath && ilmAttempts.Add(1) <= 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			if _, wErr := w.Write([]byte(testMasterNotFound)); wErr != nil {
				t.Errorf("write failed: %v", wErr)
			}
			return
		}
		w.WriteHeader(http.StatusOK)
		if _, wErr := w.Write([]byte(testAckTrueBody)); wErr != nil {
			t.Errorf("write failed: %v", wErr)
		}
	}))
	t.Cleanup(server.Close)

	esClient, err := esv9.New(esv9.WithAddresses(server.URL), esv9.WithRetry(0))
	if err != nil {
		t.Fatalf("esv9.New failed: %v", err)
	}
	client := wrapClient(esClient, testTimeoutStandard)
	cleanupCtx := context.WithoutCancel(t.Context())
	t.Cleanup(func() {
		if closeErr := client.Close(cleanupCtx); closeErr != nil {
			t.Errorf("close ES client: %v", closeErr)
		}
	})

	tmpDir := writeTestTemplates(t, minimalTemplateFiles())
	if bootErr := bootstrapDir(t.Context(), client, tmpDir); bootErr != nil {
		t.Fatalf("expected bootstrap retry to recover, got: %v", bootErr)
	}
	if got := ilmAttempts.Load(); got != 3 {
		t.Errorf("expected 3 ILM attempts (2 transient 503 + 1 success), got %d", got)
	}
}

func TestBootstrapTemplates_ErrorResponses(t *testing.T) {
	t.Parallel()

	testCases := [...]struct {
		name, failEndpoint string
	}{
		{name: "fail ILM", failEndpoint: testILMPath},
		{name: "fail settings", failEndpoint: testSettingsTemplatePath},
		{name: "fail mappings", failEndpoint: testMappingsTemplatePath},
		{name: "fail index template", failEndpoint: testIndexTemplatePath},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set(testHeaderProduct, testProductValue)
				if r.URL.Path == tc.failEndpoint {
					w.WriteHeader(http.StatusBadRequest)
					if _, wErr := w.Write([]byte(testBadRequestBody)); wErr != nil {
						t.Errorf("write failed: %v", wErr)
					}
					return
				}
				w.WriteHeader(http.StatusOK)
				if _, wErr := w.Write([]byte(testAckTrueBody)); wErr != nil {
					t.Errorf("write failed: %v", wErr)
				}
			}, testTimeoutStandard)

			tmpDir := writeTestTemplates(t, minimalTemplateFiles())
			if err := bootstrapDir(t.Context(), client, tmpDir); err == nil {
				t.Fatalf("expected error when %s fails, got nil", tc.failEndpoint)
			}
		})
	}
}

func TestInstallESResource_NilResponse(t *testing.T) {
	t.Parallel()

	tmpDir := writeTestTemplates(t, map[string]string{
		ILMPolicyFileName: `{}`,
	})
	root, err := os.OpenRoot(tmpDir)
	if err != nil {
		t.Fatalf("os.OpenRoot: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := root.Close(); closeErr != nil {
			t.Errorf("close root: %v", closeErr)
		}
	})

	err = installESResource(t.Context(), root.FS(), bootstrapRootDir, ILMPolicyFileName, resourceKindILMPolicy, ILMPolicyName, testTimeoutStandard, func(context.Context, []byte) (*esapi.Response, error) {
		return nil, nil
	})
	if err == nil {
		t.Fatal("expected error for nil response, got nil")
	}
}
