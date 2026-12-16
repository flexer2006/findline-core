package harness

import (
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"go.uber.org/fx"

	"github.com/flexer2006/findline-core/internal/app"
	"github.com/flexer2006/findline-core/internal/auth"
	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/ingest"
	"github.com/flexer2006/findline-core/internal/query"
	"github.com/flexer2006/findline-core/tests/testutil"
)

const envE2EBaseURL = "FINDLINE_E2E_BASE_URL"

type ServerOption func(*serverOpts)

type serverOpts struct {
	skipSeeding bool
}

func WithoutDefaultSeeding() ServerOption {
	return func(sc *serverOpts) {
		sc.skipSeeding = true
	}
}

type Server struct {
	ts           *httptest.Server
	pg           *MockPG
	es           *MockES
	client       *Client
	cfg          *config.Config
	cursorSecret string
}

func NewServer(t *testing.T, opts ...ServerOption) *Server {
	t.Helper()

	cfg := config.Default()
	if strings.TrimSpace(cfg.Security.CursorHMACSecret) == "" {
		cfg.Security.CursorHMACSecret = testutil.NewEphemeralSecret(t)
	}

	if externalURL := os.Getenv(envE2EBaseURL); externalURL != "" {
		return new(Server{
			cursorSecret: cfg.Security.CursorHMACSecret,
			client:       NewClient(externalURL),
			cfg:          cfg,
		})
	}

	var sc serverOpts
	for _, opt := range opts {
		opt(&sc)
	}

	pg := NewMockPG()
	es := NewMockES()
	if !sc.skipSeeding {
		SeedDefaultAuthority(pg)
	}

	var router chi.Router
	fxApp := fx.New(
		fx.NopLogger,
		app.PlatformModule,
		app.RouterModule,
		fx.Decorate(func() *config.Config { return cfg }),
		fx.Provide(
			fx.Annotate(func() *MockPG { return pg },
				fx.As(new(auth.GrantStore)),
				fx.As(new(ingest.AccessValidator)),
			),
			fx.Annotate(func() app.Pinger { return pg }, fx.ResultTags(`name:"pg"`)),
			fx.Annotate(func() *MockES { return es },
				fx.As(new(ingest.BulkClient)),
				fx.As(new(query.ESClient)),
			),
			fx.Annotate(func() app.Pinger { return es }, fx.ResultTags(`name:"es"`)),
		),
		fx.Populate(&router),
	)
	if fxErr := fxApp.Err(); fxErr != nil {
		t.Fatalf("fx.New failed: %v", fxErr)
	}

	ts := httptest.NewServer(router)
	s := new(Server{
		cursorSecret: cfg.Security.CursorHMACSecret,
		ts:           ts,
		pg:           pg,
		es:           es,
		client:       NewClient(ts.URL, ts.Client()),
		cfg:          cfg,
	})

	t.Cleanup(s.Close)
	return s
}

func (s *Server) Client() *Client {
	return s.client
}

func (s *Server) PG() *MockPG {
	return s.pg
}

func (s *Server) ES() *MockES {
	return s.es
}

func (s *Server) Refresh() {
	if s.es != nil {
		s.es.Refresh()
	}
}

func (s *Server) CursorCodec(tb testing.TB) *query.CursorCodec {
	tb.Helper()
	codec, err := query.NewCursorCodec(s.cursorSecret, s.cfg.Security.CursorLifetime)
	if err != nil {
		tb.Fatalf("query.NewCursorCodec failed: %v", err)
	}
	return codec
}

func (s *Server) SetPostgresError(err error) {
	if s.pg != nil {
		s.pg.SetQueryErr(err)
	}
}

func (s *Server) SetPostgresPingError(err error) {
	if s.pg != nil {
		s.pg.SetPingErr(err)
	}
}

func (s *Server) SetElasticsearchPingError(err error) {
	if s.es != nil {
		s.es.SetPingErr(err)
	}
}

func (s *Server) Close() {
	if s.ts != nil {
		s.ts.CloseClientConnections()
		s.ts.Close()
		s.ts = nil
	}
	if s.client != nil && s.client.httpClient != nil {
		s.client.httpClient.CloseIdleConnections()
	}
}
