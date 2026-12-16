package config

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
)

const (
	maxTCPPort                   = 65535
	maxPostgresStatementTimeout  = 5 * time.Second
	maxElasticsearchTimeout      = 5 * time.Second
	maxSearchQueryLength         = 1024
	maxSearchPageSize            = 100
	maxFacetBuckets              = 100
	maxTimelineBuckets           = 500
	maxSearchQueryTimeout        = 3000 * time.Millisecond
	maxIngestBatchItems          = 10000
	maxIngestBatchBytes          = 50 * miB
	maxIngestMessageLength       = 64 * kiB
	maxPayloadProperties         = 50
	maxPITKeepAlive              = 5 * time.Minute
	minCursorSecretBytes         = 32
	minCursorSecretDistinctBytes = 8
	byteAlphabetSize             = 256
)

func isValidLogLevel(level string) bool {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug", "info", "warn", "warning", "error":
		return true
	default:
		return false
	}
}

func distinctByteCount(s string) int {
	var seen [byteAlphabetSize]bool
	count := 0
	for i := range len(s) {
		b := s[i]
		if !seen[b] {
			seen[b] = true
			count++
		}
	}
	return count
}

func ValidateCursorHMACSecret(secret string) error {
	if strings.TrimSpace(secret) == "" {
		return errors.New("security.cursor_hmac_secret: must not be empty")
	}
	var errs []error
	if len(secret) < minCursorSecretBytes {
		errs = append(errs, fmt.Errorf("security.cursor_hmac_secret: length %d must be at least %d bytes", len(secret), minCursorSecretBytes))
	}
	lower := strings.ToLower(secret)
	for _, sub := range [...]string{"default-insecure", "insecure-cursor", "change-in-prod"} {
		if strings.Contains(lower, sub) {
			errs = append(errs, fmt.Errorf("security.cursor_hmac_secret: must not contain insecure placeholder %q", sub))
			break
		}
	}
	if distinct := distinctByteCount(secret); distinct < minCursorSecretDistinctBytes {
		errs = append(errs, fmt.Errorf("security.cursor_hmac_secret: insufficient entropy (%d distinct bytes, minimum %d)", distinct, minCursorSecretDistinctBytes))
	}
	return errors.Join(errs...)
}

func validatePostgresDSN(field, rawDSN string) error {
	trimmed := strings.TrimSpace(rawDSN)
	if trimmed == "" {
		return fmt.Errorf("%s: must not be empty", field)
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		if urlErr, ok := errors.AsType[*url.Error](err); ok && urlErr != nil {
			return fmt.Errorf("%s: invalid URL: %w", field, urlErr.Err)
		}
		return fmt.Errorf("%s: invalid URL", field)
	}
	if u.Scheme != "postgres" && u.Scheme != "postgresql" {
		return fmt.Errorf("%s: scheme %q must be postgres or postgresql", field, u.Scheme)
	}
	if strings.TrimSpace(u.Host) == "" {
		return fmt.Errorf("%s: host must not be empty", field)
	}
	return nil
}

type validator struct{ errs []error }

func (v *validator) add(err error) {
	if err != nil {
		v.errs = append(v.errs, err)
	}
}

func (v *validator) checkf(ok bool, format string, args ...any) {
	if !ok {
		v.errs = append(v.errs, fmt.Errorf(format, args...))
	}
}

func (v *validator) nonEmpty(field, val string) {
	v.checkf(strings.TrimSpace(val) != "", "%s: must not be empty", field)
}

func (v *validator) positiveDur(field string, d time.Duration) {
	v.checkf(d > 0, "%s: %v must be positive", field, d)
}

func (v *validator) rangeDur(field string, d, maxVal time.Duration, note string) {
	v.checkf(d > 0 && d <= maxVal, "%s: %v must be > 0 and <= %v%s", field, d, maxVal, note)
}

func (v *validator) rangeInt(field string, val, minVal, maxVal int64, note string) {
	v.checkf(val >= minVal && val <= maxVal, "%s: %d must be between %d and %d%s", field, val, minVal, maxVal, note)
}

func (v *validator) validateServer(s Server) {
	v.checkf(isValidLogLevel(s.LogLevel), "server.log_level: %q is not a supported log level", s.LogLevel)
	v.rangeInt("server.port", int64(s.Port), 0, maxTCPPort, "")
	v.positiveDur("server.startup_timeout", s.StartupTimeout)
	v.positiveDur("server.shutdown_timeout", s.ShutdownTimeout)
	v.positiveDur("server.read_header_timeout", s.ReadHeaderTimeout)
	v.positiveDur("server.idle_timeout", s.IdleTimeout)
	v.positiveDur("server.readiness_timeout", s.ReadinessTimeout)
}

func (v *validator) validatePostgres(p Postgres) {
	v.add(validatePostgresDSN("postgres.dsn", p.DSN))
	v.checkf(p.MaxConns > 0, "postgres.max_conns: %d must be greater than 0", p.MaxConns)
	v.checkf(p.MinConns >= 0, "postgres.min_conns: %d cannot be negative", p.MinConns)
	v.checkf(p.MinConns <= p.MaxConns, "postgres.min_conns (%d) cannot exceed max_conns (%d)", p.MinConns, p.MaxConns)
	v.positiveDur("postgres.max_conn_lifetime", p.MaxConnLifetime)
	v.positiveDur("postgres.max_conn_idle_time", p.MaxConnIdleTime)
	if p.MaxConnLifetime > 0 && p.MaxConnIdleTime > 0 {
		v.checkf(p.MaxConnIdleTime <= p.MaxConnLifetime,
			"postgres.max_conn_idle_time (%v) cannot exceed max_conn_lifetime (%v)", p.MaxConnIdleTime, p.MaxConnLifetime)
	}
	v.rangeDur("postgres.statement_timeout", p.StatementTimeout, maxPostgresStatementTimeout, " (INV-AUTH-007)")
	v.positiveDur("postgres.dial_timeout", p.DialTimeout)
}

func (v *validator) validateElasticsearch(e Elasticsearch) {
	if len(e.Addresses) == 0 {
		v.add(errors.New("elasticsearch.addresses: must provide at least one address"))
	}
	for _, addr := range e.Addresses {
		u, err := url.Parse(addr)
		valid := err == nil && (u.Scheme == "http" || u.Scheme == "https") && strings.TrimSpace(u.Host) != ""
		v.checkf(valid, "elasticsearch.addresses: invalid address URI %q", addr)
	}
	if e.CACertFile != "" {
		v.nonEmpty("elasticsearch.ca_cert_file", e.CACertFile)
	}
	v.rangeDur("elasticsearch.timeout", e.Timeout, maxElasticsearchTimeout, "")
}

func (v *validator) validateSearchLimits(l SearchLimits) {
	v.rangeInt("search_limits.max_query_length", int64(l.MaxQueryLength), 1, maxSearchQueryLength, " (INV-SEARCH-001)")
	v.checkf(l.DefaultPageSize > 0, "search_limits.default_page_size: %d must be positive", l.DefaultPageSize)
	v.rangeInt("search_limits.max_page_size", int64(l.MaxPageSize), 1, maxSearchPageSize, " (INV-SEARCH-001)")
	v.checkf(l.DefaultPageSize <= l.MaxPageSize, "search_limits.default_page_size (%d) cannot exceed max_page_size (%d)", l.DefaultPageSize, l.MaxPageSize)
	v.rangeInt("search_limits.max_facet_buckets", int64(l.MaxFacetBuckets), 1, maxFacetBuckets, "")
	v.rangeInt("search_limits.max_timeline_buckets", int64(l.MaxTimelineBuckets), 1, maxTimelineBuckets, "")
	v.rangeDur("search_limits.query_timeout", l.QueryTimeout, maxSearchQueryTimeout, " (INV-SEARCH-001)")
}

func (v *validator) validateIngestLimits(l IngestLimits) {
	v.rangeInt("ingest_limits.max_batch_items", int64(l.MaxBatchItems), 1, maxIngestBatchItems, "")
	v.rangeInt("ingest_limits.max_batch_bytes", l.MaxBatchBytes, 1, maxIngestBatchBytes, " (50MiB)")
	v.rangeInt("ingest_limits.max_message_length", int64(l.MaxMessageLength), 1, maxIngestMessageLength, "")
	v.rangeInt("ingest_limits.max_payload_properties", int64(l.MaxPayloadProperties), 1, maxPayloadProperties, " (INV-SEARCH-002)")
	v.positiveDur("ingest_limits.request_timeout", l.RequestTimeout)
}

func (v *validator) validateSecurity(s Security) {
	v.nonEmpty("security.subject_header", s.SubjectHeader)
	v.add(ValidateCursorHMACSecret(s.CursorHMACSecret))
	v.positiveDur("security.cursor_lifetime", s.CursorLifetime)
	v.rangeDur("security.pit_keep_alive", s.PITKeepAlive, maxPITKeepAlive, "")
	if s.CursorLifetime > 0 && s.PITKeepAlive > 0 {
		v.checkf(s.PITKeepAlive <= s.CursorLifetime,
			"security.pit_keep_alive (%v) cannot exceed cursor_lifetime (%v)", s.PITKeepAlive, s.CursorLifetime)
	}
}

func (c *Config) Validate() error {
	var v validator
	v.validateServer(c.Server)
	v.validatePostgres(c.Postgres)
	v.validateElasticsearch(c.Elasticsearch)
	v.validateSearchLimits(c.SearchLimits)
	v.validateIngestLimits(c.IngestLimits)
	v.validateSecurity(c.Security)
	return errors.Join(v.errs...)
}
