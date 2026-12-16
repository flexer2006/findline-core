package config

import (
	"net/url"
	"strings"
	"time"
)

const (
	miB = 1 << 20
	kiB = 1 << 10

	DefaultLogLevel          = "info"
	DefaultServerPort        = 10079
	DefaultStartupTimeout    = 15 * time.Second
	DefaultShutdownTimeout   = 30 * time.Second
	DefaultReadHeaderTimeout = 5 * time.Second
	DefaultIdleTimeout       = 60 * time.Second
	DefaultReadinessTimeout  = 1500 * time.Millisecond

	DefaultPostgresScheme  = "postgres"
	DefaultPostgresHost    = "localhost"
	DefaultPostgresPort    = "5432"
	DefaultPostgresDBName  = "findline"
	DefaultPostgresSSLMode = "disable"
	DefaultPostgresDSN     = DefaultPostgresScheme + "://" + DefaultPostgresHost + ":" +
		DefaultPostgresPort + "/" + DefaultPostgresDBName + "?sslmode=" + DefaultPostgresSSLMode
	DefaultPostgresMaxConns         int32 = 50
	DefaultPostgresMinConns         int32 = 5
	DefaultPostgresMaxConnLifetime        = time.Hour
	DefaultPostgresMaxConnIdleTime        = 30 * time.Minute
	DefaultPostgresStatementTimeout       = 500 * time.Millisecond
	DefaultPostgresDialTimeout            = 3 * time.Second

	DefaultESScheme  = "http"
	DefaultESHost    = "localhost"
	DefaultESPort    = "9200"
	DefaultESAddress = DefaultESScheme + "://" + DefaultESHost + ":" + DefaultESPort
	DefaultESTimeout = 3000 * time.Millisecond

	DefaultSearchMaxQueryLength     = 1024
	DefaultSearchPageSize           = 25
	DefaultSearchMaxPageSize        = 100
	DefaultSearchMaxFacetBuckets    = 100
	DefaultSearchMaxTimelineBuckets = 500
	DefaultSearchQueryTimeout       = 3000 * time.Millisecond

	DefaultIngestMaxBatchItems        = 5000
	DefaultIngestMaxBatchBytes  int64 = 10 * miB
	DefaultIngestMaxMessageLen        = 8 * kiB
	DefaultIngestMaxPayloadProp       = 50
	DefaultIngestRequestTimeout       = 10 * time.Second

	DefaultSubjectHeader  = "X-Findline-Subject-ID"
	DefaultCursorLifetime = 5 * time.Minute
	DefaultPITKeepAlive   = 2 * time.Minute

	invalidURLPlaceholder = "[INVALID_URL]"
)

type Server struct {
	LogLevel          string        `json:"log_level" yaml:"log_level"`
	ShutdownTimeout   time.Duration `json:"shutdown_timeout" yaml:"shutdown_timeout"`
	StartupTimeout    time.Duration `json:"startup_timeout" yaml:"startup_timeout"`
	ReadHeaderTimeout time.Duration `json:"read_header_timeout" yaml:"read_header_timeout"`
	IdleTimeout       time.Duration `json:"idle_timeout" yaml:"idle_timeout"`
	ReadinessTimeout  time.Duration `json:"readiness_timeout" yaml:"readiness_timeout"`
	Port              int           `json:"port" yaml:"port"`
}

type Postgres struct {
	DSN              string        `json:"-" yaml:"dsn"`
	MaxConnLifetime  time.Duration `json:"max_conn_lifetime" yaml:"max_conn_lifetime"`
	MaxConnIdleTime  time.Duration `json:"max_conn_idle_time" yaml:"max_conn_idle_time"`
	StatementTimeout time.Duration `json:"statement_timeout" yaml:"statement_timeout"`
	DialTimeout      time.Duration `json:"dial_timeout" yaml:"dial_timeout"`
	MaxConns         int32         `json:"max_conns" yaml:"max_conns"`
	MinConns         int32         `json:"min_conns" yaml:"min_conns"`
}

func (p Postgres) SanitizedDSN() string {
	trimmed := strings.TrimSpace(p.DSN)
	if trimmed == "" {
		return ""
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return invalidURLPlaceholder
	}
	return u.Redacted()
}

type Elasticsearch struct {
	Username   string        `json:"username,omitempty" yaml:"username"`
	Password   string        `json:"-" yaml:"password"`
	CACertFile string        `json:"ca_cert_file,omitempty" yaml:"ca_cert_file"`
	Addresses  []string      `json:"addresses" yaml:"addresses"`
	Timeout    time.Duration `json:"timeout" yaml:"timeout"`
}

type SearchLimits struct {
	MaxQueryLength     int           `json:"max_query_length" yaml:"max_query_length"`
	DefaultPageSize    int           `json:"default_page_size" yaml:"default_page_size"`
	MaxPageSize        int           `json:"max_page_size" yaml:"max_page_size"`
	MaxFacetBuckets    int           `json:"max_facet_buckets" yaml:"max_facet_buckets"`
	MaxTimelineBuckets int           `json:"max_timeline_buckets" yaml:"max_timeline_buckets"`
	QueryTimeout       time.Duration `json:"query_timeout" yaml:"query_timeout"`
}

type IngestLimits struct {
	MaxBatchItems        int           `json:"max_batch_items" yaml:"max_batch_items"`
	MaxBatchBytes        int64         `json:"max_batch_bytes" yaml:"max_batch_bytes"`
	MaxMessageLength     int           `json:"max_message_length" yaml:"max_message_length"`
	MaxPayloadProperties int           `json:"max_payload_properties" yaml:"max_payload_properties"`
	RequestTimeout       time.Duration `json:"request_timeout" yaml:"request_timeout"`
}

type Security struct {
	SubjectHeader    string        `json:"subject_header" yaml:"subject_header"`
	CursorHMACSecret string        `json:"-" yaml:"cursor_hmac_secret"`
	CursorLifetime   time.Duration `json:"cursor_lifetime" yaml:"cursor_lifetime"`
	PITKeepAlive     time.Duration `json:"pit_keep_alive" yaml:"pit_keep_alive"`
}

type Config struct {
	Elasticsearch Elasticsearch `json:"elasticsearch" yaml:"elasticsearch"`
	Security      Security      `json:"security" yaml:"security"`
	Postgres      Postgres      `json:"postgres" yaml:"postgres"`
	Server        Server        `json:"server" yaml:"server"`
	SearchLimits  SearchLimits  `json:"search_limits" yaml:"search_limits"`
	IngestLimits  IngestLimits  `json:"ingest_limits" yaml:"ingest_limits"`
}
