package config

import (
	"crypto/rand"
	"encoding/base64"
	jsonv2 "encoding/json/v2"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	uberconfig "go.uber.org/config"
)

const (
	testSecretRawBytes = 32
	testFileMode       = 0o600
)

func newEphemeralTestSecret(t *testing.T) string {
	t.Helper()
	buf := make([]byte, testSecretRawBytes)
	if _, err := rand.Read(buf); err != nil {
		t.Fatalf("failed to generate ephemeral secret: %v", err)
	}
	return base64.RawURLEncoding.EncodeToString(buf)
}

func TestDefault(t *testing.T) {
	t.Parallel()
	cfg := Default()

	if cfg.Security.CursorHMACSecret != "" {
		t.Fatalf("Default().Security.CursorHMACSecret = %q, want empty", cfg.Security.CursorHMACSecret)
	}
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "security.cursor_hmac_secret") {
		t.Fatalf("Default().Validate() = %v, want security.cursor_hmac_secret failure", err)
	}

	if cfg.Server.LogLevel != DefaultLogLevel || cfg.Server.Port != DefaultServerPort ||
		cfg.Server.StartupTimeout != DefaultStartupTimeout || cfg.Server.ShutdownTimeout != DefaultShutdownTimeout ||
		cfg.Server.ReadHeaderTimeout != DefaultReadHeaderTimeout || cfg.Server.IdleTimeout != DefaultIdleTimeout ||
		cfg.Server.ReadinessTimeout != DefaultReadinessTimeout {
		t.Errorf("Server defaults mismatch: %+v", cfg.Server)
	}
	if cfg.Postgres.DSN != DefaultPostgresDSN || cfg.Postgres.MaxConns != DefaultPostgresMaxConns ||
		cfg.Postgres.MinConns != DefaultPostgresMinConns || cfg.Postgres.MaxConnLifetime != DefaultPostgresMaxConnLifetime ||
		cfg.Postgres.MaxConnIdleTime != DefaultPostgresMaxConnIdleTime ||
		cfg.Postgres.StatementTimeout != DefaultPostgresStatementTimeout || cfg.Postgres.DialTimeout != DefaultPostgresDialTimeout {
		t.Errorf("Postgres defaults mismatch: %+v", cfg.Postgres)
	}
	wantESAddrs := [...]string{DefaultESAddress}
	if !slices.Equal(cfg.Elasticsearch.Addresses, wantESAddrs[:]) || cfg.Elasticsearch.Timeout != DefaultESTimeout {
		t.Errorf("Elasticsearch defaults mismatch: %+v", cfg.Elasticsearch)
	}
	if cfg.SearchLimits.MaxQueryLength != DefaultSearchMaxQueryLength || cfg.SearchLimits.DefaultPageSize != DefaultSearchPageSize ||
		cfg.SearchLimits.MaxPageSize != DefaultSearchMaxPageSize || cfg.SearchLimits.MaxFacetBuckets != DefaultSearchMaxFacetBuckets ||
		cfg.SearchLimits.MaxTimelineBuckets != DefaultSearchMaxTimelineBuckets || cfg.SearchLimits.QueryTimeout != DefaultSearchQueryTimeout {
		t.Errorf("SearchLimits defaults mismatch: %+v", cfg.SearchLimits)
	}
	if cfg.IngestLimits.MaxBatchItems != DefaultIngestMaxBatchItems || cfg.IngestLimits.MaxBatchBytes != DefaultIngestMaxBatchBytes ||
		cfg.IngestLimits.MaxMessageLength != DefaultIngestMaxMessageLen || cfg.IngestLimits.MaxPayloadProperties != DefaultIngestMaxPayloadProp ||
		cfg.IngestLimits.RequestTimeout != DefaultIngestRequestTimeout {
		t.Errorf("IngestLimits defaults mismatch: %+v", cfg.IngestLimits)
	}
	if cfg.Security.SubjectHeader != DefaultSubjectHeader || cfg.Security.CursorLifetime != DefaultCursorLifetime ||
		cfg.Security.PITKeepAlive != DefaultPITKeepAlive {
		t.Errorf("Security defaults mismatch: %+v", cfg.Security)
	}
}

func TestPostgresDSNRedactionAndJSONOmission(t *testing.T) {
	t.Parallel()

	secretPass := "tok_pass_999"
	pg := Postgres{DSN: "postgres://tok_u01:" + secretPass + "@h01.synth.invalid:5432/tok_db01?sslmode=require"}

	sanitized := pg.SanitizedDSN()
	if strings.Contains(sanitized, secretPass) {
		t.Fatalf("SanitizedDSN leaked password: %q", sanitized)
	}
	if !strings.Contains(sanitized, "h01.synth.invalid:5432") {
		t.Fatalf("SanitizedDSN lost host: %q", sanitized)
	}
	if (Postgres{}).SanitizedDSN() != "" {
		t.Errorf("empty DSN should sanitize to empty string")
	}
	if (Postgres{DSN: "://bad"}).SanitizedDSN() != invalidURLPlaceholder {
		t.Errorf("invalid DSN should sanitize to %s", invalidURLPlaceholder)
	}

	cfg := Default()
	cfg.Postgres.DSN = pg.DSN
	cfg.Elasticsearch.Password = "tok_es_secret"
	cfg.Security.CursorHMACSecret = newEphemeralTestSecret(t)
	rawJSON, err := jsonv2.Marshal(cfg, jsonv2.WithMarshalers(jsonv2.MarshalFunc(func(d time.Duration) ([]byte, error) {
		return jsonv2.Marshal(d.String())
	})))
	if err != nil {
		t.Fatalf("Marshal(cfg) failed: %v", err)
	}
	jsonText := string(rawJSON)
	for _, secret := range [...]string{secretPass, cfg.Elasticsearch.Password, cfg.Security.CursorHMACSecret} {
		if strings.Contains(jsonText, secret) {
			t.Errorf("JSON serialization leaked secret material")
		}
	}
}

func TestLoadConfigEnvOverridesAndPrecedence(t *testing.T) {
	testDSN := new(url.URL{
		Scheme: "postgres",
		User:   url.UserPassword("tok_u01", "tok_p01"),
		Host:   "h01.synth.invalid:5432",
		Path:   "/tok_db01",
	}).String()
	testSecret := newEphemeralTestSecret(t)
	yamlSpecialSecret := "k1: [a, b] # true $NOT_EXPANDED " + newEphemeralTestSecret(t)

	t.Run("AllEnvOverridesApplied", func(t *testing.T) {
		envVars := map[string]string{
			"LOG_LEVEL":                              "warn",
			"FINDLINE_PORT":                          "19090",
			"FINDLINE_STARTUP_TIMEOUT":               "20s",
			"FINDLINE_SHUTDOWN_TIMEOUT":              "15s",
			"FINDLINE_READ_HEADER_TIMEOUT":           "3s",
			"FINDLINE_IDLE_TIMEOUT":                  "45s",
			"FINDLINE_READINESS_TIMEOUT":             "2s",
			"FINDLINE_PG_DSN":                        testDSN,
			"FINDLINE_PG_MAX_CONNS":                  "100",
			"FINDLINE_PG_MIN_CONNS":                  "10",
			"FINDLINE_PG_MAX_CONN_LIFETIME":          "2h",
			"FINDLINE_PG_MAX_CONN_IDLE_TIME":         "20m",
			"FINDLINE_PG_STATEMENT_TIMEOUT":          "750ms",
			"FINDLINE_PG_DIAL_TIMEOUT":               "5s",
			"FINDLINE_ES_URL":                        "http://h01.synth.invalid:9200,https://h02.synth.invalid:9200",
			"FINDLINE_ES_TIMEOUT":                    "5000ms",
			"FINDLINE_ES_USERNAME":                   "tok_es_u01",
			"FINDLINE_ES_PASSWORD":                   "tok_es_p01",
			"FINDLINE_ES_CA_CERT_FILE":               "/etc/synth/ca.crt",
			"FINDLINE_SEARCH_MAX_QUERY_LENGTH":       "512",
			"FINDLINE_SEARCH_DEFAULT_PAGE_SIZE":      "50",
			"FINDLINE_SEARCH_MAX_PAGE_SIZE":          "100",
			"FINDLINE_SEARCH_MAX_FACET_BUCKETS":      "50",
			"FINDLINE_SEARCH_MAX_TIMELINE_BUCKETS":   "250",
			"FINDLINE_SEARCH_QUERY_TIMEOUT":          "2500ms",
			"FINDLINE_INGEST_MAX_BATCH_ITEMS":        "1000",
			"FINDLINE_INGEST_MAX_BATCH_BYTES":        "20971520",
			"FINDLINE_INGEST_MAX_MESSAGE_LENGTH":     "4096",
			"FINDLINE_INGEST_MAX_PAYLOAD_PROPERTIES": "30",
			"FINDLINE_INGEST_REQUEST_TIMEOUT":        "20s",
			"FINDLINE_SUBJECT_HEADER":                "X-Synth-Subject",
			"FINDLINE_CURSOR_HMAC_SECRET":            yamlSpecialSecret,
			"FINDLINE_CURSOR_LIFETIME":               "10m",
			"FINDLINE_PIT_KEEPALIVE":                 "3m",
		}
		for k, v := range envVars {
			t.Setenv(k, v)
		}

		cfg, err := Load()
		if err != nil {
			t.Fatalf("Load() unexpected error: %v", err)
		}
		if cfg.Server.LogLevel != "warn" || cfg.Server.Port != 19090 ||
			cfg.Server.StartupTimeout != 20*time.Second || cfg.Server.ShutdownTimeout != 15*time.Second ||
			cfg.Server.ReadHeaderTimeout != 3*time.Second || cfg.Server.IdleTimeout != 45*time.Second ||
			cfg.Server.ReadinessTimeout != 2*time.Second {
			t.Errorf("Server override mismatch: %+v", cfg.Server)
		}
		if cfg.Postgres.DSN != testDSN || cfg.Postgres.MaxConns != 100 || cfg.Postgres.MinConns != 10 ||
			cfg.Postgres.MaxConnLifetime != 2*time.Hour || cfg.Postgres.MaxConnIdleTime != 20*time.Minute ||
			cfg.Postgres.StatementTimeout != 750*time.Millisecond || cfg.Postgres.DialTimeout != 5*time.Second {
			t.Errorf("Postgres override mismatch: %+v", cfg.Postgres)
		}
		wantAddrs := [...]string{"http://h01.synth.invalid:9200", "https://h02.synth.invalid:9200"}
		if !slices.Equal(cfg.Elasticsearch.Addresses, wantAddrs[:]) || cfg.Elasticsearch.Timeout != 5*time.Second ||
			cfg.Elasticsearch.Username != "tok_es_u01" || cfg.Elasticsearch.Password != "tok_es_p01" ||
			cfg.Elasticsearch.CACertFile != "/etc/synth/ca.crt" {
			t.Errorf("Elasticsearch override mismatch: %+v", cfg.Elasticsearch)
		}
		if cfg.SearchLimits.MaxQueryLength != 512 || cfg.SearchLimits.DefaultPageSize != 50 ||
			cfg.SearchLimits.MaxPageSize != 100 || cfg.SearchLimits.MaxFacetBuckets != 50 ||
			cfg.SearchLimits.MaxTimelineBuckets != 250 || cfg.SearchLimits.QueryTimeout != 2500*time.Millisecond {
			t.Errorf("SearchLimits override mismatch: %+v", cfg.SearchLimits)
		}
		if cfg.IngestLimits.MaxBatchItems != 1000 || cfg.IngestLimits.MaxBatchBytes != 20971520 ||
			cfg.IngestLimits.MaxMessageLength != 4096 || cfg.IngestLimits.MaxPayloadProperties != 30 ||
			cfg.IngestLimits.RequestTimeout != 20*time.Second {
			t.Errorf("IngestLimits override mismatch: %+v", cfg.IngestLimits)
		}
		if cfg.Security.SubjectHeader != "X-Synth-Subject" || cfg.Security.CursorHMACSecret != yamlSpecialSecret ||
			cfg.Security.CursorLifetime != 10*time.Minute || cfg.Security.PITKeepAlive != 3*time.Minute {
			t.Errorf("Security override mismatch: %+v", cfg.Security)
		}
	})

	t.Run("Precedence_DefaultLessThanYAMLLessThanEnvLessThanCustomOpts", func(t *testing.T) {
		tmpDir := t.TempDir()
		yamlPath := filepath.Join(tmpDir, "override.yaml")
		yamlBody := "server:\n  port: 18888\npostgres:\n  max_conns: 75\n"
		if err := os.WriteFile(yamlPath, []byte(yamlBody), testFileMode); err != nil {
			t.Fatalf("write yaml: %v", err)
		}
		t.Setenv(EnvConfigFile, yamlPath)
		t.Setenv("FINDLINE_PORT", "19999")
		t.Setenv("FINDLINE_CURSOR_HMAC_SECRET", testSecret)

		cfg, err := Load(uberconfig.RawSource(strings.NewReader("postgres:\n  max_conns: 88\n")))
		if err != nil {
			t.Fatalf("Load() unexpected error: %v", err)
		}
		if cfg.Server.Port != 19999 {
			t.Errorf("env must override YAML literal: Server.Port = %d, want 19999", cfg.Server.Port)
		}
		if cfg.Postgres.MaxConns != 88 {
			t.Errorf("customOpts must override YAML: Postgres.MaxConns = %d, want 88", cfg.Postgres.MaxConns)
		}
	})

	t.Run("ExplicitMissingConfigFileFailsClosed", func(t *testing.T) {
		t.Setenv(EnvConfigFile, filepath.Join(t.TempDir(), "does-not-exist.yaml"))
		t.Setenv("FINDLINE_CURSOR_HMAC_SECRET", testSecret)
		if _, err := Load(); err == nil {
			t.Fatalf("expected error for missing explicit %s, got nil", EnvConfigFile)
		}
	})

	t.Run("ExplicitDirectoryConfigFileFailsClosed", func(t *testing.T) {
		t.Setenv(EnvConfigFile, t.TempDir())
		t.Setenv("FINDLINE_CURSOR_HMAC_SECRET", testSecret)
		if _, err := Load(); err == nil {
			t.Fatalf("expected error for directory %s, got nil", EnvConfigFile)
		}
	})

	t.Run("InvalidTypedEnvFailsClosed", func(t *testing.T) {
		t.Setenv("FINDLINE_PORT", "not-an-int")
		t.Setenv("FINDLINE_CURSOR_HMAC_SECRET", testSecret)
		if _, err := Load(); err == nil || !strings.Contains(err.Error(), "FINDLINE_PORT") {
			t.Fatalf("expected FINDLINE_PORT parse error, got %v", err)
		}
	})

	t.Run("MissingCursorSecretFailsClosed", func(t *testing.T) {
		tmpDir := t.TempDir()
		yamlPath := filepath.Join(tmpDir, "empty.yaml")
		if err := os.WriteFile(yamlPath, []byte("server:\n  port: 10079\n"), testFileMode); err != nil {
			t.Fatalf("failed to write yaml: %v", err)
		}
		t.Setenv(EnvConfigFile, yamlPath)
		t.Setenv("FINDLINE_CURSOR_HMAC_SECRET", "")

		_, err := Load()
		if err == nil || !strings.Contains(err.Error(), "security.cursor_hmac_secret") {
			t.Fatalf("Load() without cursor secret = %v, want security.cursor_hmac_secret failure", err)
		}
	})
}

func TestConfig_ValidationFailures(t *testing.T) {
	t.Parallel()
	tests := [...]struct {
		modifyFn  func(c *Config)
		name      string
		wantError string
	}{
		{name: "invalid server log_level", modifyFn: func(c *Config) { c.Server.LogLevel = "trace" }, wantError: "server.log_level"},
		{name: "invalid server port negative", modifyFn: func(c *Config) { c.Server.Port = -1 }, wantError: "server.port"},
		{name: "invalid server port above max", modifyFn: func(c *Config) { c.Server.Port = maxTCPPort + 1 }, wantError: "server.port"},
		{name: "invalid server startup_timeout", modifyFn: func(c *Config) { c.Server.StartupTimeout = 0 }, wantError: "server.startup_timeout"},
		{name: "invalid server shutdown_timeout", modifyFn: func(c *Config) { c.Server.ShutdownTimeout = 0 }, wantError: "server.shutdown_timeout"},
		{name: "invalid server read_header_timeout", modifyFn: func(c *Config) { c.Server.ReadHeaderTimeout = 0 }, wantError: "server.read_header_timeout"},
		{name: "invalid server idle_timeout", modifyFn: func(c *Config) { c.Server.IdleTimeout = 0 }, wantError: "server.idle_timeout"},
		{name: "invalid server readiness_timeout", modifyFn: func(c *Config) { c.Server.ReadinessTimeout = 0 }, wantError: "server.readiness_timeout"},
		{name: "empty postgres dsn", modifyFn: func(c *Config) { c.Postgres.DSN = "" }, wantError: "postgres.dsn"},
		{name: "invalid postgres dsn url syntax", modifyFn: func(c *Config) { c.Postgres.DSN = "://bad%zz" }, wantError: "postgres.dsn"},
		{name: "invalid postgres dsn scheme", modifyFn: func(c *Config) { c.Postgres.DSN = "http://h01.synth.invalid:5432/db" }, wantError: "postgres.dsn"},
		{name: "invalid postgres dsn missing host", modifyFn: func(c *Config) { c.Postgres.DSN = "postgres:///tok_db01" }, wantError: "postgres.dsn"},
		{name: "postgres max_conns zero", modifyFn: func(c *Config) { c.Postgres.MaxConns = 0 }, wantError: "postgres.max_conns"},
		{name: "postgres min_conns negative", modifyFn: func(c *Config) { c.Postgres.MinConns = -1 }, wantError: "postgres.min_conns"},
		{name: "postgres min_conns exceeds max_conns", modifyFn: func(c *Config) { c.Postgres.MinConns = c.Postgres.MaxConns + 1 }, wantError: "postgres.min_conns"},
		{name: "postgres max_conn_lifetime zero", modifyFn: func(c *Config) { c.Postgres.MaxConnLifetime = 0 }, wantError: "postgres.max_conn_lifetime"},
		{name: "postgres max_conn_idle_time zero", modifyFn: func(c *Config) { c.Postgres.MaxConnIdleTime = 0 }, wantError: "postgres.max_conn_idle_time"},
		{name: "postgres idle exceeds lifetime", modifyFn: func(c *Config) { c.Postgres.MaxConnIdleTime = 2 * time.Hour }, wantError: "postgres.max_conn_idle_time"},
		{name: "postgres statement timeout > 5s", modifyFn: func(c *Config) { c.Postgres.StatementTimeout = 10 * time.Second }, wantError: "postgres.statement_timeout"},
		{name: "postgres dial_timeout zero", modifyFn: func(c *Config) { c.Postgres.DialTimeout = 0 }, wantError: "postgres.dial_timeout"},
		{name: "empty elasticsearch addresses", modifyFn: func(c *Config) { c.Elasticsearch.Addresses = nil }, wantError: "elasticsearch.addresses"},
		{name: "invalid elasticsearch scheme", modifyFn: func(c *Config) { c.Elasticsearch.Addresses = []string{"ftp://h01.synth.invalid:9200"} }, wantError: "elasticsearch.addresses"},
		{name: "invalid elasticsearch empty host", modifyFn: func(c *Config) { c.Elasticsearch.Addresses = []string{"http://"} }, wantError: "elasticsearch.addresses"},
		{name: "blank elasticsearch ca_cert_file", modifyFn: func(c *Config) { c.Elasticsearch.CACertFile = "   " }, wantError: "elasticsearch.ca_cert_file"},
		{name: "elasticsearch timeout zero", modifyFn: func(c *Config) { c.Elasticsearch.Timeout = 0 }, wantError: "elasticsearch.timeout"},
		{name: "elasticsearch timeout > 5s", modifyFn: func(c *Config) { c.Elasticsearch.Timeout = maxElasticsearchTimeout + time.Millisecond }, wantError: "elasticsearch.timeout"},
		{name: "search max_query_length > 1024", modifyFn: func(c *Config) { c.SearchLimits.MaxQueryLength = maxSearchQueryLength + 1 }, wantError: "search_limits.max_query_length"},
		{name: "search default_page_size zero", modifyFn: func(c *Config) { c.SearchLimits.DefaultPageSize = 0 }, wantError: "search_limits.default_page_size"},
		{name: "search default_page_size > max_page_size", modifyFn: func(c *Config) { c.SearchLimits.DefaultPageSize = c.SearchLimits.MaxPageSize + 1 }, wantError: "search_limits.default_page_size"},
		{name: "search max_page_size > 100", modifyFn: func(c *Config) { c.SearchLimits.MaxPageSize = maxSearchPageSize + 1 }, wantError: "search_limits.max_page_size"},
		{name: "search max_facet_buckets zero", modifyFn: func(c *Config) { c.SearchLimits.MaxFacetBuckets = 0 }, wantError: "search_limits.max_facet_buckets"},
		{name: "search max_timeline_buckets zero", modifyFn: func(c *Config) { c.SearchLimits.MaxTimelineBuckets = 0 }, wantError: "search_limits.max_timeline_buckets"},
		{name: "search query_timeout > 3000ms", modifyFn: func(c *Config) { c.SearchLimits.QueryTimeout = 5 * time.Second }, wantError: "search_limits.query_timeout"},
		{name: "ingest max_batch_items zero", modifyFn: func(c *Config) { c.IngestLimits.MaxBatchItems = 0 }, wantError: "ingest_limits.max_batch_items"},
		{name: "ingest max_batch_bytes zero", modifyFn: func(c *Config) { c.IngestLimits.MaxBatchBytes = 0 }, wantError: "ingest_limits.max_batch_bytes"},
		{name: "ingest max_message_length > 64KiB", modifyFn: func(c *Config) { c.IngestLimits.MaxMessageLength = maxIngestMessageLength + 1 }, wantError: "ingest_limits.max_message_length"},
		{name: "ingest max_payload_properties > 50", modifyFn: func(c *Config) { c.IngestLimits.MaxPayloadProperties = maxPayloadProperties + 1 }, wantError: "ingest_limits.max_payload_properties"},
		{name: "ingest request_timeout zero", modifyFn: func(c *Config) { c.IngestLimits.RequestTimeout = 0 }, wantError: "ingest_limits.request_timeout"},
		{name: "empty security subject_header", modifyFn: func(c *Config) { c.Security.SubjectHeader = "" }, wantError: "security.subject_header"},
		{name: "empty security cursor_hmac_secret", modifyFn: func(c *Config) { c.Security.CursorHMACSecret = "" }, wantError: "security.cursor_hmac_secret"},
		{name: "blank security cursor_hmac_secret", modifyFn: func(c *Config) { c.Security.CursorHMACSecret = strings.Repeat(" ", 40) }, wantError: "must not be empty"},
		{name: "short security cursor_hmac_secret 31 bytes", modifyFn: func(c *Config) { c.Security.CursorHMACSecret = strings.Repeat("abcdefgh", 4)[:minCursorSecretBytes-1] }, wantError: "at least 32 bytes"},
		{name: "low entropy security cursor_hmac_secret 7 distinct bytes", modifyFn: func(c *Config) { c.Security.CursorHMACSecret = strings.Repeat("abcdefg", 5)[:minCursorSecretBytes] }, wantError: "insufficient entropy"},
		{name: "placeholder security cursor_hmac_secret", modifyFn: func(c *Config) { c.Security.CursorHMACSecret = "default-insecure-placeholder-value-for-test-only" }, wantError: "insecure placeholder"},
		{name: "security cursor_lifetime zero", modifyFn: func(c *Config) { c.Security.CursorLifetime = 0 }, wantError: "security.cursor_lifetime"},
		{name: "security pit_keep_alive zero", modifyFn: func(c *Config) { c.Security.PITKeepAlive = 0 }, wantError: "security.pit_keep_alive"},
		{name: "security pit_keep_alive > 5m", modifyFn: func(c *Config) {
			c.Security.CursorLifetime = 10 * time.Minute
			c.Security.PITKeepAlive = maxPITKeepAlive + time.Second
		}, wantError: "security.pit_keep_alive"},
		{name: "pit_keep_alive exceeds cursor_lifetime", modifyFn: func(c *Config) { c.Security.CursorLifetime = time.Minute; c.Security.PITKeepAlive = 2 * time.Minute }, wantError: "security.pit_keep_alive"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := Default()
			cfg.Security.CursorHMACSecret = newEphemeralTestSecret(t)
			tc.modifyFn(cfg)
			err := cfg.Validate()
			if err == nil {
				t.Fatalf("expected validation error containing %q, got nil", tc.wantError)
			}
			if !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("expected validation error containing %q, got %v", tc.wantError, err)
			}
		})
	}
}

func TestConfig_YAMLFileLoading(t *testing.T) {
	tests := [...]struct {
		assert      func(t *testing.T, cfg *Config)
		name        string
		yamlContent string
		wantErr     bool
	}{
		{
			name:        "ValidCustomYAML",
			yamlContent: "server:\n  port: 18888\npostgres:\n  max_conns: 75\n",
			assert: func(t *testing.T, cfg *Config) {
				t.Helper()
				if cfg.Server.Port != 18888 {
					t.Errorf("Server.Port = %d, want 18888", cfg.Server.Port)
				}
				if cfg.Postgres.MaxConns != 75 {
					t.Errorf("Postgres.MaxConns = %d, want 75", cfg.Postgres.MaxConns)
				}
				if cfg.Server.IdleTimeout != DefaultIdleTimeout {
					t.Errorf("omitted IdleTimeout = %v, want %v", cfg.Server.IdleTimeout, DefaultIdleTimeout)
				}
			},
		},
		{
			name:        "InvalidYAML_FailsLoad",
			yamlContent: "server:\n  port: [broken_yaml:::\n",
			wantErr:     true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			yamlPath := filepath.Join(t.TempDir(), "custom.yaml")
			if err := os.WriteFile(yamlPath, []byte(tc.yamlContent), testFileMode); err != nil {
				t.Fatalf("failed to write custom yaml: %v", err)
			}
			t.Setenv(EnvConfigFile, yamlPath)
			t.Setenv("FINDLINE_CURSOR_HMAC_SECRET", newEphemeralTestSecret(t))

			cfg, err := Load()
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error loading invalid yaml, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("Load() unexpected error: %v", err)
			}
			if tc.assert != nil {
				tc.assert(t, cfg)
			}
		})
	}
}

func TestConfig_WithDefaultsAndEnvIsolation(t *testing.T) {
	t.Setenv("FINDLINE_PORT", "19999")
	d := Default()
	if d.Server.Port != DefaultServerPort {
		t.Fatalf("Default().Server.Port = %d, want %d regardless of env", d.Server.Port, DefaultServerPort)
	}

	srv := (Server{Port: 0}).WithDefaults()
	if srv.Port != 0 || srv.LogLevel != DefaultLogLevel || srv.StartupTimeout != DefaultStartupTimeout || srv.ReadinessTimeout != DefaultReadinessTimeout {
		t.Fatalf("Server.WithDefaults() mismatch: %+v", srv)
	}
	pg := (Postgres{}).WithDefaults()
	if pg.DialTimeout != DefaultPostgresDialTimeout || pg.StatementTimeout != DefaultPostgresStatementTimeout || pg.MaxConns != DefaultPostgresMaxConns {
		t.Fatalf("Postgres.WithDefaults() mismatch: %+v", pg)
	}
	es := (Elasticsearch{}).WithDefaults()
	if len(es.Addresses) != 1 || es.Timeout != DefaultESTimeout {
		t.Fatalf("Elasticsearch.WithDefaults() mismatch: %+v", es)
	}
	sl := (SearchLimits{}).WithDefaults()
	if sl.MaxQueryLength != DefaultSearchMaxQueryLength || sl.DefaultPageSize != DefaultSearchPageSize || sl.MaxPageSize != DefaultSearchMaxPageSize ||
		sl.MaxFacetBuckets != DefaultSearchMaxFacetBuckets || sl.MaxTimelineBuckets != DefaultSearchMaxTimelineBuckets || sl.QueryTimeout != DefaultSearchQueryTimeout {
		t.Fatalf("SearchLimits.WithDefaults() mismatch: %+v", sl)
	}
	ing := (IngestLimits{}).WithDefaults()
	if ing.MaxBatchItems != DefaultIngestMaxBatchItems || ing.MaxBatchBytes != DefaultIngestMaxBatchBytes || ing.RequestTimeout != DefaultIngestRequestTimeout {
		t.Fatalf("IngestLimits.WithDefaults() mismatch: %+v", ing)
	}
	sec := (Security{}).WithDefaults()
	if sec.SubjectHeader != DefaultSubjectHeader || sec.CursorLifetime != DefaultCursorLifetime || sec.PITKeepAlive != DefaultPITKeepAlive {
		t.Fatalf("Security.WithDefaults() mismatch: %+v", sec)
	}
}

func TestLoadServerTimeouts(t *testing.T) {
	t.Run("resolves YAML and env overrides even when CursorHMACSecret is missing", func(t *testing.T) {
		yamlPath := filepath.Join(t.TempDir(), "server-timeouts.yaml")
		yamlBody := "server:\n  startup_timeout: 22s\n  shutdown_timeout: 41s\n"
		if err := os.WriteFile(yamlPath, []byte(yamlBody), testFileMode); err != nil {
			t.Fatalf("write yaml: %v", err)
		}
		t.Setenv(EnvConfigFile, yamlPath)
		t.Setenv("FINDLINE_CURSOR_HMAC_SECRET", "")
		t.Setenv("FINDLINE_STARTUP_TIMEOUT", "35s")

		if _, err := Load(); err == nil {
			t.Fatal("expected full Load() to fail without CursorHMACSecret")
		}

		srv := LoadServerTimeouts()
		if srv.StartupTimeout != 35*time.Second {
			t.Errorf("StartupTimeout = %v, want 35s", srv.StartupTimeout)
		}
		if srv.ShutdownTimeout != 41*time.Second {
			t.Errorf("ShutdownTimeout = %v, want 41s", srv.ShutdownTimeout)
		}
		if srv.ReadHeaderTimeout != DefaultReadHeaderTimeout {
			t.Errorf("ReadHeaderTimeout = %v, want %v", srv.ReadHeaderTimeout, DefaultReadHeaderTimeout)
		}
	})

	t.Run("falls back to defaults on invalid config file or invalid env duration", func(t *testing.T) {
		t.Setenv(EnvConfigFile, filepath.Join(t.TempDir(), "missing.yaml"))
		t.Setenv("FINDLINE_STARTUP_TIMEOUT", "not-a-duration")
		t.Setenv("FINDLINE_SHUTDOWN_TIMEOUT", "-5s")

		srv := LoadServerTimeouts()
		if srv.StartupTimeout != DefaultStartupTimeout {
			t.Errorf("StartupTimeout = %v, want %v", srv.StartupTimeout, DefaultStartupTimeout)
		}
		if srv.ShutdownTimeout != DefaultShutdownTimeout {
			t.Errorf("ShutdownTimeout = %v, want %v", srv.ShutdownTimeout, DefaultShutdownTimeout)
		}
	})
}

func TestConfig_ValidationExactBoundaries(t *testing.T) {
	t.Parallel()

	cfg := Default()
	cfg.Server.Port = maxTCPPort
	cfg.Postgres.MinConns = cfg.Postgres.MaxConns
	cfg.Postgres.MaxConnIdleTime = cfg.Postgres.MaxConnLifetime
	cfg.Postgres.StatementTimeout = maxPostgresStatementTimeout
	cfg.Elasticsearch.Timeout = maxElasticsearchTimeout
	cfg.SearchLimits.MaxQueryLength = maxSearchQueryLength
	cfg.SearchLimits.MaxPageSize = maxSearchPageSize
	cfg.SearchLimits.DefaultPageSize = maxSearchPageSize
	cfg.SearchLimits.MaxFacetBuckets = maxFacetBuckets
	cfg.SearchLimits.MaxTimelineBuckets = maxTimelineBuckets
	cfg.SearchLimits.QueryTimeout = maxSearchQueryTimeout
	cfg.IngestLimits.MaxBatchItems = maxIngestBatchItems
	cfg.IngestLimits.MaxBatchBytes = maxIngestBatchBytes
	cfg.IngestLimits.MaxMessageLength = maxIngestMessageLength
	cfg.IngestLimits.MaxPayloadProperties = maxPayloadProperties
	cfg.Security.CursorHMACSecret = strings.Repeat("abcdefgh", 4)
	cfg.Security.CursorLifetime = maxPITKeepAlive
	cfg.Security.PITKeepAlive = maxPITKeepAlive

	if err := cfg.Validate(); err != nil {
		t.Fatalf("exact inclusive boundaries should validate cleanly, got: %v", err)
	}

	cfg.Server.Port = 0
	cfg.Postgres.MinConns = 0
	if err := cfg.Validate(); err != nil {
		t.Fatalf("zero port and min_conns should validate cleanly, got: %v", err)
	}

	cfg.Elasticsearch.Addresses = []string{"http://h01.synth.invalid:9200, https://h02.synth.invalid:9200"}
	normalizeESAddresses(cfg)
	wantAddrs := []string{"http://h01.synth.invalid:9200", "https://h02.synth.invalid:9200"}
	if !slices.Equal(cfg.Elasticsearch.Addresses, wantAddrs) {
		t.Fatalf("normalizeESAddresses = %v, want %v", cfg.Elasticsearch.Addresses, wantAddrs)
	}
}
