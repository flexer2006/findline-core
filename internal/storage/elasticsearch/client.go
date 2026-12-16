package elasticsearch

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/elastic/elastic-transport-go/v8/elastictransport"
	esv9 "github.com/elastic/go-elasticsearch/v9"
	"github.com/elastic/go-elasticsearch/v9/esapi"

	esassets "github.com/flexer2006/findline-core/deploy/elasticsearch"
	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/platform"
)

const (
	ILMPolicyName                 = "findline_audit_ilm_policy"
	ComponentTemplateSettingsName = "findline_events_settings_v1"
	ComponentTemplateMappingsName = "findline_events_mappings_v1"
	IndexTemplateName             = "findline_events_template_v1"

	ILMPolicyFileName                 = "ilm_policy.json"
	ComponentTemplateSettingsFileName = "component_template_settings.json"
	ComponentTemplateMappingsFileName = "component_template_mappings.json"
	IndexTemplateFileName             = "index_template.json"

	HeaderOpaqueID = "X-Opaque-Id"

	resourceKindILMPolicy         = "ILM policy"
	resourceKindComponentTemplate = "component template"
	resourceKindIndexTemplate     = "index template"

	defaultDialTimeout           = 5 * time.Second
	defaultKeepAlive             = 30 * time.Second
	defaultIdleConnTimeout       = 90 * time.Second
	defaultTLSHandshakeTimeout   = 10 * time.Second
	defaultExpectContinueTimeout = 1 * time.Second
	defaultMaxIdleConns          = 100
	defaultMaxIdleConnsPerHost   = 20

	defaultMaxRetries       = 1
	minRetryRemainingBudget = 250 * time.Millisecond
	defaultRetryBackoffBase = 50 * time.Millisecond
	defaultRetryBackoffCap  = 250 * time.Millisecond
	maxBackoffShift         = 10

	defaultBootstrapMaxAttempts  = 5
	defaultBootstrapRetryBase    = 100 * time.Millisecond
	defaultBootstrapRetryCap     = 1 * time.Second
	maxBootstrapResponseBytes    = 64 * 1024
	bootstrapMasterNotDiscovered = "master_not_discovered_exception"
	bootstrapRootDir             = "."
)

var errDefaultTransportType = errors.New("http.DefaultTransport is not *http.Transport")

type esAckResponse struct {
	Acknowledged bool `json:"acknowledged"`
}

type bootstrapPutFunc func(ctx context.Context, body []byte) (*esapi.Response, error)

type Client struct {
	es                             *esv9.Client
	transport                      *http.Transport
	bootstrapMu                    sync.Mutex
	timeout                        time.Duration
	requireBootstrap, bootstrapped atomic.Bool
}

func shouldRetryESError(req *http.Request, err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if req != nil {
		if deadline, ok := req.Context().Deadline(); ok && time.Until(deadline) < minRetryRemainingBudget {
			return false
		}
	}
	return true
}

func esRetryBackoff(attempt int) time.Duration {
	if attempt <= 0 || attempt > defaultMaxRetries {
		return 0
	}
	return min(defaultRetryBackoffBase<<min(attempt-1, maxBackoffShift), defaultRetryBackoffCap)
}

func opaqueIDInterceptor(next elastictransport.RoundTripFunc) elastictransport.RoundTripFunc {
	return func(req *http.Request) (*http.Response, error) {
		if req != nil {
			if req.Header == nil {
				req.Header = make(http.Header)
			}
			if req.Header.Get(HeaderOpaqueID) == "" {
				if reqID, ok := platform.RequestIDFromContext(req.Context()); ok && reqID != "" {
					req.Header.Set(HeaderOpaqueID, reqID)
				}
			}
		}
		return next(req)
	}
}

func loadCACertPool(caCertFile string) (pool *x509.CertPool, err error) {
	dir := filepath.Dir(caCertFile)
	base := filepath.Base(caCertFile)

	root, openErr := os.OpenRoot(dir)
	if openErr != nil {
		return nil, fmt.Errorf("failed to open elasticsearch CA cert directory %q: %w", dir, openErr)
	}
	defer func() { err = platform.CloseWithErr(root, err) }()

	pemBytes, readErr := root.ReadFile(base)
	if readErr != nil {
		return nil, fmt.Errorf("failed to read elasticsearch CA certificate %q: %w", caCertFile, readErr)
	}

	certPool := x509.NewCertPool()
	if !certPool.AppendCertsFromPEM(pemBytes) {
		return nil, fmt.Errorf("failed to parse elasticsearch CA certificate %q: no valid PEM certificates found", caCertFile)
	}
	return certPool, nil
}

func buildHTTPTransport(cfg config.Elasticsearch) (*http.Transport, error) {
	baseTransport, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return nil, errDefaultTransportType
	}
	customTransport := baseTransport.Clone()

	dialTimeout := min(cfg.Timeout, defaultDialTimeout)
	customTransport.DialContext = new(net.Dialer{
		Timeout:   dialTimeout,
		KeepAlive: defaultKeepAlive,
	}).DialContext
	customTransport.MaxIdleConns = defaultMaxIdleConns
	customTransport.MaxIdleConnsPerHost = defaultMaxIdleConnsPerHost
	customTransport.IdleConnTimeout = defaultIdleConnTimeout
	customTransport.TLSHandshakeTimeout = min(cfg.Timeout, defaultTLSHandshakeTimeout)
	customTransport.ResponseHeaderTimeout = cfg.Timeout
	customTransport.ExpectContinueTimeout = defaultExpectContinueTimeout

	tlsCfg := new(tls.Config{
		MinVersion: tls.VersionTLS13,
	})
	if caCertFile := strings.TrimSpace(cfg.CACertFile); caCertFile != "" {
		pool, err := loadCACertPool(caCertFile)
		if err != nil {
			return nil, err
		}
		tlsCfg.RootCAs = pool
	}
	customTransport.TLSClientConfig = tlsCfg
	return customTransport, nil
}

func New(cfg config.Elasticsearch) (*Client, error) {
	cfg = cfg.WithDefaults()

	customTransport, err := buildHTTPTransport(cfg)
	if err != nil {
		return nil, err
	}

	opts := []esv9.Option{
		esv9.WithAddresses(cfg.Addresses...),
		esv9.WithAutoDrainBody(),
		esv9.WithRetry(
			defaultMaxRetries,
			http.StatusBadGateway,
			http.StatusServiceUnavailable,
			http.StatusGatewayTimeout,
		),
		esv9.WithTransportOptions(
			elastictransport.WithTransport(customTransport),
			elastictransport.WithRetryOnError(shouldRetryESError),
			elastictransport.WithRetryBackoff(esRetryBackoff),
			elastictransport.WithInterceptors(opaqueIDInterceptor),
		),
	}
	if cfg.Username != "" && cfg.Password != "" {
		opts = append(opts, esv9.WithBasicAuth(cfg.Username, cfg.Password))
	}

	client, err := esv9.New(opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create elasticsearch client: %w", err)
	}

	return new(Client{
		es:        client,
		transport: customTransport,
		timeout:   cfg.Timeout,
	}), nil
}

func (c *Client) Client() *esv9.Client {
	return c.es
}

func (c *Client) Transport() *http.Transport {
	return c.transport
}

func (c *Client) SetRequireBootstrap(req bool) {
	c.requireBootstrap.Store(req)
}

func (c *Client) pingCluster(ctx context.Context) (err error) {
	pingCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	res, pingErr := c.es.Ping(c.es.Ping.WithContext(pingCtx))
	if pingErr != nil {
		return domain.NewError(domain.ErrStorageUnavailable, fmt.Sprintf("elasticsearch ping failed: %v", pingErr))
	}
	if res == nil {
		return domain.NewError(domain.ErrStorageUnavailable, "elasticsearch ping returned nil response")
	}
	defer func() { err = platform.CloseWithErr(res.Body, err) }()

	if res.IsError() {
		return domain.NewError(
			domain.ErrStorageUnavailable,
			fmt.Sprintf("elasticsearch ping returned status %d: %s", res.StatusCode, platform.ReadBodySnippet(res.Body, platform.DefaultSnippetLimit)),
		)
	}
	return nil
}

func (c *Client) Ping(ctx context.Context) error {
	if c.es == nil {
		return domain.NewError(domain.ErrStorageUnavailable, "elasticsearch client is not initialized")
	}
	if err := c.pingCluster(ctx); err != nil {
		return err
	}
	if c.requireBootstrap.Load() && !c.bootstrapped.Load() {
		c.bootstrapMu.Lock()
		defer c.bootstrapMu.Unlock()
		if !c.bootstrapped.Load() {
			if bootErr := c.BootstrapEmbedded(ctx); bootErr != nil {
				return domain.NewError(domain.ErrStorageUnavailable, fmt.Sprintf("elasticsearch bootstrap failed: %v", bootErr))
			}
		}
	}
	return nil
}

func (c *Client) Close(ctx context.Context) error {
	if c.transport != nil {
		c.transport.CloseIdleConnections()
	}
	if c.es != nil {
		if err := c.es.Close(ctx); err != nil {
			if errors.Is(err, esv9.ErrAlreadyClosed) || errors.Is(err, elastictransport.ErrAlreadyClosed) {
				return nil
			}
			return err
		}
	}
	return nil
}

func waitBootstrapBackoff(ctx context.Context, attempt int) error {
	delay := min(defaultBootstrapRetryBase<<min(attempt, maxBackoffShift), defaultBootstrapRetryCap)
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func executeBootstrapAttempt(
	ctx context.Context,
	timeout time.Duration,
	kind, name string,
	data []byte,
	put bootstrapPutFunc,
) (retryable bool, err error) {
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	res, putErr := put(reqCtx, data)
	if putErr != nil {
		return false, fmt.Errorf("failed to register %s %q: %w", kind, name, putErr)
	}
	if res == nil {
		return false, fmt.Errorf("failed to register %s %q: nil response", kind, name)
	}
	defer func() { err = platform.CloseWithErr(res.Body, err) }()

	if res.IsError() {
		snippet := platform.ReadBodySnippet(res.Body, platform.DefaultSnippetLimit)
		isMasterRetryable := res.StatusCode == http.StatusServiceUnavailable &&
			strings.Contains(snippet, bootstrapMasterNotDiscovered)
		return isMasterRetryable, fmt.Errorf("error registering %s %q (status %d): %s", kind, name, res.StatusCode, snippet)
	}

	body, readErr := io.ReadAll(io.LimitReader(res.Body, maxBootstrapResponseBytes))
	if readErr != nil {
		return false, fmt.Errorf("failed to read response for %s %q: %w", kind, name, readErr)
	}

	var ack esAckResponse
	if unmarshalErr := jsonv2.Unmarshal(body, &ack); unmarshalErr != nil {
		return false, fmt.Errorf("invalid acknowledgement JSON for %s %q: %w", kind, name, unmarshalErr)
	}
	if !ack.Acknowledged {
		return false, fmt.Errorf("elasticsearch did not acknowledge %s %q", kind, name)
	}
	return false, nil
}

func installESResource(
	ctx context.Context,
	fsys fs.FS,
	dir, fileName, kind, name string,
	timeout time.Duration,
	put bootstrapPutFunc,
) error {
	data, readErr := fs.ReadFile(fsys, path.Join(dir, fileName))
	if readErr != nil {
		return fmt.Errorf("failed to read %s file %q: %w", kind, fileName, readErr)
	}

	var lastErr error
	for attempt := range defaultBootstrapMaxAttempts {
		retryable, err := executeBootstrapAttempt(ctx, timeout, kind, name, data, put)
		if err == nil {
			return nil
		}
		lastErr = err
		if !retryable || attempt+1 >= defaultBootstrapMaxAttempts {
			return lastErr
		}
		if waitErr := waitBootstrapBackoff(ctx, attempt); waitErr != nil {
			return fmt.Errorf("bootstrap retry canceled for %s %q: %w", kind, name, waitErr)
		}
	}
	return lastErr
}

func (c *Client) bootstrapFS(ctx context.Context, fsys fs.FS, dir string) error {
	if c.es == nil {
		return domain.NewError(domain.ErrInternal, "elasticsearch client is not initialized")
	}

	reqTimeout := c.timeout
	if reqTimeout <= 0 {
		reqTimeout = (config.Elasticsearch{}).WithDefaults().Timeout
	}

	resources := [...]struct {
		put  bootstrapPutFunc
		file string
		kind string
		name string
	}{
		{
			file: ILMPolicyFileName,
			kind: resourceKindILMPolicy,
			name: ILMPolicyName,
			put: func(reqCtx context.Context, body []byte) (*esapi.Response, error) {
				return c.es.ILM.PutLifecycle(bytes.NewReader(body), ILMPolicyName, c.es.ILM.PutLifecycle.WithContext(reqCtx))
			},
		},
		{
			file: ComponentTemplateSettingsFileName,
			kind: resourceKindComponentTemplate,
			name: ComponentTemplateSettingsName,
			put: func(reqCtx context.Context, body []byte) (*esapi.Response, error) {
				return c.es.Cluster.PutComponentTemplate(ComponentTemplateSettingsName, bytes.NewReader(body), c.es.Cluster.PutComponentTemplate.WithContext(reqCtx))
			},
		},
		{
			file: ComponentTemplateMappingsFileName,
			kind: resourceKindComponentTemplate,
			name: ComponentTemplateMappingsName,
			put: func(reqCtx context.Context, body []byte) (*esapi.Response, error) {
				return c.es.Cluster.PutComponentTemplate(ComponentTemplateMappingsName, bytes.NewReader(body), c.es.Cluster.PutComponentTemplate.WithContext(reqCtx))
			},
		},
		{
			file: IndexTemplateFileName,
			kind: resourceKindIndexTemplate,
			name: IndexTemplateName,
			put: func(reqCtx context.Context, body []byte) (*esapi.Response, error) {
				return c.es.Indices.PutIndexTemplate(IndexTemplateName, bytes.NewReader(body), c.es.Indices.PutIndexTemplate.WithContext(reqCtx))
			},
		},
	}

	for _, res := range resources {
		if installErr := installESResource(ctx, fsys, dir, res.file, res.kind, res.name, reqTimeout, res.put); installErr != nil {
			return installErr
		}
	}
	return nil
}

func (c *Client) BootstrapEmbedded(ctx context.Context) error {
	if err := c.bootstrapFS(ctx, esassets.TemplatesFS, bootstrapRootDir); err != nil {
		return err
	}
	c.bootstrapped.Store(true)
	return nil
}
