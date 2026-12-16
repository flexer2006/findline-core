package config

import (
	"cmp"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"go.uber.org/config"
)

const (
	EnvConfigFile = "FINDLINE_CONFIG_FILE"

	envLogLevel          = "FINDLINE_LOG_LEVEL"
	envLegacyLogLevel    = "LOG_LEVEL"
	envPort              = "FINDLINE_PORT"
	envLegacyPort        = "PORT"
	envStartupTimeout    = "FINDLINE_STARTUP_TIMEOUT"
	envShutdownTimeout   = "FINDLINE_SHUTDOWN_TIMEOUT"
	envReadHeaderTimeout = "FINDLINE_READ_HEADER_TIMEOUT"
	envIdleTimeout       = "FINDLINE_IDLE_TIMEOUT"
	envReadinessTimeout  = "FINDLINE_READINESS_TIMEOUT"

	envPGDSN              = "FINDLINE_PG_DSN"
	envLegacyDatabaseURL  = "DATABASE_URL"
	envLegacyPostgresDSN  = "POSTGRES_DSN"
	envPGMaxConns         = "FINDLINE_PG_MAX_CONNS"
	envPGMinConns         = "FINDLINE_PG_MIN_CONNS"
	envPGMaxConnLifetime  = "FINDLINE_PG_MAX_CONN_LIFETIME"
	envPGMaxConnIdleTime  = "FINDLINE_PG_MAX_CONN_IDLE_TIME"
	envPGStatementTimeout = "FINDLINE_PG_STATEMENT_TIMEOUT"
	envPGDialTimeout      = "FINDLINE_PG_DIAL_TIMEOUT"

	envESAddresses  = "FINDLINE_ES_ADDRESSES"
	envESURL        = "FINDLINE_ES_URL"
	envLegacyESURL  = "ELASTICSEARCH_URL"
	envESTimeout    = "FINDLINE_ES_TIMEOUT"
	envESUsername   = "FINDLINE_ES_USERNAME"
	envESPassword   = "FINDLINE_ES_PASSWORD"
	envESCACertFile = "FINDLINE_ES_CA_CERT_FILE"

	envSearchMaxQueryLen     = "FINDLINE_SEARCH_MAX_QUERY_LENGTH"
	envSearchDefaultPageSize = "FINDLINE_SEARCH_DEFAULT_PAGE_SIZE"
	envSearchMaxPageSize     = "FINDLINE_SEARCH_MAX_PAGE_SIZE"
	envSearchMaxFacets       = "FINDLINE_SEARCH_MAX_FACET_BUCKETS"
	envSearchMaxTimeline     = "FINDLINE_SEARCH_MAX_TIMELINE_BUCKETS"
	envSearchQueryTimeout    = "FINDLINE_SEARCH_QUERY_TIMEOUT"

	envIngestMaxBatchItems = "FINDLINE_INGEST_MAX_BATCH_ITEMS"
	envIngestMaxBatchBytes = "FINDLINE_INGEST_MAX_BATCH_BYTES"
	envIngestMaxMessageLen = "FINDLINE_INGEST_MAX_MESSAGE_LENGTH"
	envIngestMaxPayload    = "FINDLINE_INGEST_MAX_PAYLOAD_PROPERTIES"
	envIngestReqTimeout    = "FINDLINE_INGEST_REQUEST_TIMEOUT"

	envSubjectHeader     = "FINDLINE_SUBJECT_HEADER"
	envCursorHMACKey     = "FINDLINE_CURSOR_HMAC_SECRET"
	envCursorLifetime    = "FINDLINE_CURSOR_LIFETIME"
	envPITKeepAlive      = "FINDLINE_PIT_KEEPALIVE"
	envPITKeepAliveAlias = "FINDLINE_PIT_KEEP_ALIVE"

	intBaseDecimal = 10
	intBitSize32   = 32
	intBitSize64   = 64
)

func Default() *Config {
	return new(Config{
		Server: Server{
			LogLevel:          DefaultLogLevel,
			Port:              DefaultServerPort,
			StartupTimeout:    DefaultStartupTimeout,
			ShutdownTimeout:   DefaultShutdownTimeout,
			ReadHeaderTimeout: DefaultReadHeaderTimeout,
			IdleTimeout:       DefaultIdleTimeout,
			ReadinessTimeout:  DefaultReadinessTimeout,
		},
		Postgres: Postgres{
			DSN:              DefaultPostgresDSN,
			MaxConns:         DefaultPostgresMaxConns,
			MinConns:         DefaultPostgresMinConns,
			MaxConnLifetime:  DefaultPostgresMaxConnLifetime,
			MaxConnIdleTime:  DefaultPostgresMaxConnIdleTime,
			StatementTimeout: DefaultPostgresStatementTimeout,
			DialTimeout:      DefaultPostgresDialTimeout,
		},
		Elasticsearch: Elasticsearch{
			Addresses: []string{DefaultESAddress},
			Timeout:   DefaultESTimeout,
		},
		SearchLimits: SearchLimits{
			MaxQueryLength:     DefaultSearchMaxQueryLength,
			DefaultPageSize:    DefaultSearchPageSize,
			MaxPageSize:        DefaultSearchMaxPageSize,
			MaxFacetBuckets:    DefaultSearchMaxFacetBuckets,
			MaxTimelineBuckets: DefaultSearchMaxTimelineBuckets,
			QueryTimeout:       DefaultSearchQueryTimeout,
		},
		IngestLimits: IngestLimits{
			MaxBatchItems:        DefaultIngestMaxBatchItems,
			MaxBatchBytes:        DefaultIngestMaxBatchBytes,
			MaxMessageLength:     DefaultIngestMaxMessageLen,
			MaxPayloadProperties: DefaultIngestMaxPayloadProp,
			RequestTimeout:       DefaultIngestRequestTimeout,
		},
		Security: Security{
			SubjectHeader:  DefaultSubjectHeader,
			CursorLifetime: DefaultCursorLifetime,
			PITKeepAlive:   DefaultPITKeepAlive,
		},
	})
}

func defaultIfNonPositive[T cmp.Ordered](v, fallback T) T {
	var zero T
	if v <= zero {
		return fallback
	}
	return v
}

func defaultIfBlank(v, fallback string) string {
	if strings.TrimSpace(v) == "" {
		return fallback
	}
	return v
}

func (s Server) WithDefaults() Server {
	s.LogLevel = defaultIfBlank(s.LogLevel, DefaultLogLevel)
	s.StartupTimeout = defaultIfNonPositive(s.StartupTimeout, DefaultStartupTimeout)
	s.ShutdownTimeout = defaultIfNonPositive(s.ShutdownTimeout, DefaultShutdownTimeout)
	s.ReadHeaderTimeout = defaultIfNonPositive(s.ReadHeaderTimeout, DefaultReadHeaderTimeout)
	s.IdleTimeout = defaultIfNonPositive(s.IdleTimeout, DefaultIdleTimeout)
	s.ReadinessTimeout = defaultIfNonPositive(s.ReadinessTimeout, DefaultReadinessTimeout)
	return s
}

func (p Postgres) WithDefaults() Postgres {
	p.MaxConns = defaultIfNonPositive(p.MaxConns, DefaultPostgresMaxConns)
	p.MaxConnLifetime = defaultIfNonPositive(p.MaxConnLifetime, DefaultPostgresMaxConnLifetime)
	p.MaxConnIdleTime = defaultIfNonPositive(p.MaxConnIdleTime, DefaultPostgresMaxConnIdleTime)
	p.StatementTimeout = defaultIfNonPositive(p.StatementTimeout, DefaultPostgresStatementTimeout)
	p.DialTimeout = defaultIfNonPositive(p.DialTimeout, DefaultPostgresDialTimeout)
	return p
}

func (e Elasticsearch) WithDefaults() Elasticsearch {
	if len(e.Addresses) == 0 {
		e.Addresses = []string{DefaultESAddress}
	}
	e.Timeout = defaultIfNonPositive(e.Timeout, DefaultESTimeout)
	return e
}

func (l SearchLimits) WithDefaults() SearchLimits {
	l.MaxQueryLength = defaultIfNonPositive(l.MaxQueryLength, DefaultSearchMaxQueryLength)
	l.DefaultPageSize = defaultIfNonPositive(l.DefaultPageSize, DefaultSearchPageSize)
	l.MaxPageSize = defaultIfNonPositive(l.MaxPageSize, DefaultSearchMaxPageSize)
	l.MaxFacetBuckets = defaultIfNonPositive(l.MaxFacetBuckets, DefaultSearchMaxFacetBuckets)
	l.MaxTimelineBuckets = defaultIfNonPositive(l.MaxTimelineBuckets, DefaultSearchMaxTimelineBuckets)
	l.QueryTimeout = defaultIfNonPositive(l.QueryTimeout, DefaultSearchQueryTimeout)
	return l
}

func (l IngestLimits) WithDefaults() IngestLimits {
	l.MaxBatchItems = defaultIfNonPositive(l.MaxBatchItems, DefaultIngestMaxBatchItems)
	l.MaxBatchBytes = defaultIfNonPositive(l.MaxBatchBytes, DefaultIngestMaxBatchBytes)
	l.MaxMessageLength = defaultIfNonPositive(l.MaxMessageLength, DefaultIngestMaxMessageLen)
	l.MaxPayloadProperties = defaultIfNonPositive(l.MaxPayloadProperties, DefaultIngestMaxPayloadProp)
	l.RequestTimeout = defaultIfNonPositive(l.RequestTimeout, DefaultIngestRequestTimeout)
	return l
}

func (s Security) WithDefaults() Security {
	s.SubjectHeader = defaultIfBlank(s.SubjectHeader, DefaultSubjectHeader)
	s.CursorLifetime = defaultIfNonPositive(s.CursorLifetime, DefaultCursorLifetime)
	s.PITKeepAlive = defaultIfNonPositive(s.PITKeepAlive, DefaultPITKeepAlive)
	return s
}

func openYAMLFile(path string) (config.YAMLOption, func() error, error) {
	clean := filepath.Clean(path)
	root, err := os.OpenRoot(filepath.Dir(clean))
	if err != nil {
		return nil, nil, fmt.Errorf("config file %q: %w", path, err)
	}
	base := filepath.Base(clean)
	fi, err := root.Stat(base)
	if err != nil {
		return nil, nil, errors.Join(fmt.Errorf("config file %q: %w", path, err), root.Close())
	}
	if fi.IsDir() {
		return nil, nil, errors.Join(fmt.Errorf("config file %q is a directory", path), root.Close())
	}
	f, err := root.Open(base)
	if err != nil {
		return nil, nil, errors.Join(fmt.Errorf("config file %q: %w", path, err), root.Close())
	}
	closeFn := func() error {
		return errors.Join(f.Close(), root.Close())
	}
	return config.RawSource(f), closeFn, nil
}

func discoverConfigFile() (cfgPath string, retErr error) {
	if envPath, ok := os.LookupEnv(EnvConfigFile); ok && strings.TrimSpace(envPath) != "" {
		clean := filepath.Clean(envPath)
		root, err := os.OpenRoot(filepath.Dir(clean))
		if err != nil {
			return "", fmt.Errorf("config file %q: %w", envPath, err)
		}
		defer func() {
			if closeErr := root.Close(); closeErr != nil {
				retErr = errors.Join(retErr, fmt.Errorf("close config dir %q: %w", envPath, closeErr))
			}
		}()

		fi, err := root.Stat(filepath.Base(clean))
		if err != nil {
			return "", fmt.Errorf("config file %q: %w", envPath, err)
		}
		if fi.IsDir() {
			return "", fmt.Errorf("config file %q is a directory", envPath)
		}
		return clean, nil
	}
	for _, candidate := range [...]string{
		"deploy/findline.yaml",
		"../deploy/findline.yaml",
		"../../deploy/findline.yaml",
	} {
		root, err := os.OpenRoot(filepath.Dir(candidate))
		if err != nil {
			continue
		}
		fi, statErr := root.Stat(filepath.Base(candidate))
		closeErr := root.Close()
		if statErr == nil && !fi.IsDir() {
			if closeErr != nil {
				return "", fmt.Errorf("close config dir %q: %w", candidate, closeErr)
			}
			return candidate, nil
		}
	}
	return "", nil
}

func lookupFirstEnv(keys ...string) (val, key string, ok bool) {
	for _, k := range keys {
		if v, exists := os.LookupEnv(k); exists && v != "" {
			return v, k, true
		}
	}
	return "", "", false
}

func splitCSV(raw string) []string {
	var out []string
	for part := range strings.SplitSeq(raw, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func populateYAML(cfg *Config, opts ...config.YAMLOption) error {
	provider, err := config.NewYAML(opts...)
	if err != nil {
		return fmt.Errorf("failed to initialize config provider: %w", err)
	}
	if errPopulate := provider.Get(config.Root).Populate(cfg); errPopulate != nil {
		return fmt.Errorf("failed to populate config struct: %w", errPopulate)
	}
	return nil
}

type envStringRule struct {
	dst        *string
	keys       []string
	allowEmpty bool
}

type envBinding[T any] struct {
	dst   *T
	key   string
	alias string
}

func parseInt32(val string) (int32, error) {
	n, err := strconv.ParseInt(val, intBaseDecimal, intBitSize32)
	if err != nil {
		return 0, err
	}
	return int32(n), nil
}

func parseInt64(val string) (int64, error) {
	return strconv.ParseInt(val, intBaseDecimal, intBitSize64)
}

func applyEnvBindings[T any](bindings []envBinding[T], parse func(string) (T, error)) error {
	for _, b := range bindings {
		var val, key string
		var ok bool
		if b.alias != "" {
			val, key, ok = lookupFirstEnv(b.key, b.alias)
		} else {
			val, key, ok = lookupFirstEnv(b.key)
		}
		if !ok {
			continue
		}
		parsed, err := parse(val)
		if err != nil {
			return fmt.Errorf("config env %s=%q: %w", key, val, err)
		}
		*b.dst = parsed
	}
	return nil
}

func applyStringEnvOverrides(cfg *Config) {
	rules := [...]envStringRule{
		{keys: []string{envLogLevel, envLegacyLogLevel}, dst: &cfg.Server.LogLevel},
		{keys: []string{envPGDSN, envLegacyDatabaseURL, envLegacyPostgresDSN}, dst: &cfg.Postgres.DSN},
		{keys: []string{envESUsername}, dst: &cfg.Elasticsearch.Username, allowEmpty: true},
		{keys: []string{envESPassword}, dst: &cfg.Elasticsearch.Password, allowEmpty: true},
		{keys: []string{envESCACertFile}, dst: &cfg.Elasticsearch.CACertFile, allowEmpty: true},
		{keys: []string{envSubjectHeader}, dst: &cfg.Security.SubjectHeader},
		{keys: []string{envCursorHMACKey}, dst: &cfg.Security.CursorHMACSecret, allowEmpty: true},
	}
	for _, r := range rules[:] {
		if r.allowEmpty && len(r.keys) == 1 {
			if val, ok := os.LookupEnv(r.keys[0]); ok {
				*r.dst = val
			}
			continue
		}
		if val, _, ok := lookupFirstEnv(r.keys...); ok {
			*r.dst = val
		}
	}
	if raw, _, ok := lookupFirstEnv(envESAddresses, envESURL, envLegacyESURL); ok {
		cfg.Elasticsearch.Addresses = splitCSV(raw)
	}
}

func applyTypedEnvOverrides(cfg *Config) error {
	durations := [...]envBinding[time.Duration]{
		{key: envStartupTimeout, dst: &cfg.Server.StartupTimeout},
		{key: envShutdownTimeout, dst: &cfg.Server.ShutdownTimeout},
		{key: envReadHeaderTimeout, dst: &cfg.Server.ReadHeaderTimeout},
		{key: envIdleTimeout, dst: &cfg.Server.IdleTimeout},
		{key: envReadinessTimeout, dst: &cfg.Server.ReadinessTimeout},
		{key: envPGMaxConnLifetime, dst: &cfg.Postgres.MaxConnLifetime},
		{key: envPGMaxConnIdleTime, dst: &cfg.Postgres.MaxConnIdleTime},
		{key: envPGStatementTimeout, dst: &cfg.Postgres.StatementTimeout},
		{key: envPGDialTimeout, dst: &cfg.Postgres.DialTimeout},
		{key: envESTimeout, dst: &cfg.Elasticsearch.Timeout},
		{key: envSearchQueryTimeout, dst: &cfg.SearchLimits.QueryTimeout},
		{key: envIngestReqTimeout, dst: &cfg.IngestLimits.RequestTimeout},
		{key: envCursorLifetime, dst: &cfg.Security.CursorLifetime},
		{key: envPITKeepAlive, alias: envPITKeepAliveAlias, dst: &cfg.Security.PITKeepAlive},
	}
	ints := [...]envBinding[int]{
		{key: envPort, alias: envLegacyPort, dst: &cfg.Server.Port},
		{key: envSearchMaxQueryLen, dst: &cfg.SearchLimits.MaxQueryLength},
		{key: envSearchDefaultPageSize, dst: &cfg.SearchLimits.DefaultPageSize},
		{key: envSearchMaxPageSize, dst: &cfg.SearchLimits.MaxPageSize},
		{key: envSearchMaxFacets, dst: &cfg.SearchLimits.MaxFacetBuckets},
		{key: envSearchMaxTimeline, dst: &cfg.SearchLimits.MaxTimelineBuckets},
		{key: envIngestMaxBatchItems, dst: &cfg.IngestLimits.MaxBatchItems},
		{key: envIngestMaxMessageLen, dst: &cfg.IngestLimits.MaxMessageLength},
		{key: envIngestMaxPayload, dst: &cfg.IngestLimits.MaxPayloadProperties},
	}
	int32s := [...]envBinding[int32]{
		{key: envPGMaxConns, dst: &cfg.Postgres.MaxConns},
		{key: envPGMinConns, dst: &cfg.Postgres.MinConns},
	}
	int64s := [...]envBinding[int64]{
		{key: envIngestMaxBatchBytes, dst: &cfg.IngestLimits.MaxBatchBytes},
	}
	if err := applyEnvBindings(durations[:], time.ParseDuration); err != nil {
		return err
	}
	if err := applyEnvBindings(ints[:], strconv.Atoi); err != nil {
		return err
	}
	if err := applyEnvBindings(int32s[:], parseInt32); err != nil {
		return err
	}
	return applyEnvBindings(int64s[:], parseInt64)
}

func normalizeESAddresses(cfg *Config) {
	if len(cfg.Elasticsearch.Addresses) == 1 && strings.Contains(cfg.Elasticsearch.Addresses[0], ",") {
		cfg.Elasticsearch.Addresses = splitCSV(cfg.Elasticsearch.Addresses[0])
	}
}

func applyServerTimeoutEnvs(srv *Server) {
	bindings := [...]envBinding[time.Duration]{
		{key: envStartupTimeout, dst: &srv.StartupTimeout},
		{key: envShutdownTimeout, dst: &srv.ShutdownTimeout},
		{key: envReadHeaderTimeout, dst: &srv.ReadHeaderTimeout},
		{key: envIdleTimeout, dst: &srv.IdleTimeout},
		{key: envReadinessTimeout, dst: &srv.ReadinessTimeout},
	}
	for _, b := range bindings {
		if val, _, ok := lookupFirstEnv(b.key); ok {
			if parsed, err := time.ParseDuration(val); err == nil {
				*b.dst = parsed
			}
		}
	}
}

func LoadServerTimeouts() Server {
	cfg := Default()
	if filePath, err := discoverConfigFile(); err == nil && filePath != "" {
		if fileOpt, closeFn, openErr := openYAMLFile(filePath); openErr == nil {
			popErr := populateYAML(cfg, fileOpt)
			closeErr := closeFn()
			if popErr != nil || closeErr != nil {
				cfg = Default()
			}
		}
	}
	applyServerTimeoutEnvs(&cfg.Server)
	return cfg.Server.WithDefaults()
}

func Load(customOpts ...config.YAMLOption) (*Config, error) {
	cfg := Default()

	filePath, err := discoverConfigFile()
	if err != nil {
		return nil, err
	}
	if filePath != "" {
		fileOpt, closeFn, openErr := openYAMLFile(filePath)
		if openErr != nil {
			return nil, openErr
		}
		popErr := populateYAML(cfg, fileOpt)
		if closeErr := closeFn(); closeErr != nil && popErr == nil {
			popErr = closeErr
		}
		if popErr != nil {
			return nil, popErr
		}
	}

	applyStringEnvOverrides(cfg)
	if errTypedEnv := applyTypedEnvOverrides(cfg); errTypedEnv != nil {
		return nil, errTypedEnv
	}

	if len(customOpts) > 0 {
		if errCustomYAML := populateYAML(cfg, customOpts...); errCustomYAML != nil {
			return nil, errCustomYAML
		}
	}

	normalizeESAddresses(cfg)

	if errValidate := cfg.Validate(); errValidate != nil {
		return nil, fmt.Errorf("configuration validation failed: %w", errValidate)
	}
	return cfg, nil
}
