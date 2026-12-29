package app

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"go.uber.org/zap"
	"golang.org/x/sync/singleflight"

	"github.com/flexer2006/findline-core/internal/auth"
	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/ingest"
	"github.com/flexer2006/findline-core/internal/platform"
	"github.com/flexer2006/findline-core/internal/query"
	esStorage "github.com/flexer2006/findline-core/internal/storage/elasticsearch"
	"github.com/flexer2006/findline-core/internal/storage/postgres"
)

const (
	routeHealthz     = "/healthz"
	routeLivez       = "/livez"
	routeStartupz    = "/startupz"
	routeReadyz      = "/readyz"
	routePrefixV1    = "/v1"
	routePrefixAPIV1 = "/api/v1"

	probeStatusOK       = "ok"
	probeStatusStarted  = "started"
	probeStatusStarting = "starting"
	probeStatusReady    = "ready"
	probeStatusNotReady = "not_ready"

	readinessSingleflightKey = "readyz"
	depNamePostgres          = "postgres"
	depNameElasticsearch     = "elasticsearch"

	probeJSONBufSize = 96

	msgMethodNotAllowed = "method not allowed"
	msgNotFound         = "not found"
	codeNotFound        = domain.ErrorCode("NOT_FOUND")
)

type Pinger interface {
	Ping(ctx context.Context) error
}

var (
	_ auth.GrantStore        = (*postgres.Store)(nil)
	_ ingest.AccessValidator = (*postgres.Store)(nil)
)

type readinessResponse struct {
	Details   map[string]string `json:"details"`
	Status    string            `json:"status"`
	Timestamp string            `json:"timestamp"`
}

type readinessOutcome struct {
	details    map[string]string
	status     string
	httpStatus int
}

func BulkClient(esClient *esStorage.Client) ingest.BulkClient {
	if esClient != nil && esClient.Client() != nil {
		return ingest.NewBulkAdapter(esClient.Client())
	}
	return nil
}

func IngestService(bulkClient ingest.BulkClient, cfg *config.Config, validator ingest.AccessValidator) *ingest.Service {
	return ingest.NewService(bulkClient, cfg.IngestLimits, validator)
}

func IngestHandler(svc *ingest.Service, cfg *config.Config, logger *zap.Logger) *ingest.Handler {
	return ingest.NewHandler(svc, cfg.IngestLimits, logger)
}

func QueryESClient(esClient *esStorage.Client) query.ESClient {
	if esClient != nil && esClient.Client() != nil {
		return query.NewESClient(esClient.Client())
	}
	return nil
}

func AuthResolver(store auth.GrantStore) auth.Resolver {
	return auth.NewPGResolver(store)
}

func QueryService(authResolver auth.Resolver, esClient query.ESClient, cfg *config.Config, logger *zap.Logger) (*query.Service, error) {
	return query.NewService(authResolver, esClient, cfg.SearchLimits, cfg.Security, logger)
}

func QueryHandler(svc *query.Service, logger *zap.Logger) *query.Handler {
	return query.NewHandler(svc, logger)
}

func requestLogContextMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if reqID := middleware.GetReqID(r.Context()); reqID != "" {
			r = r.WithContext(platform.ContextWithRequestID(r.Context(), reqID))
		}
		next.ServeHTTP(w, r)
	})
}

type zapLogFormatter struct{ logger *zap.Logger }

type zapLogEntry struct {
	reqIDField     zap.Field
	subjectIDField zap.Field
	logger         *zap.Logger
	method         string
	path           string
	clientIP       string
	remoteAddr     string
}

func (f *zapLogFormatter) NewLogEntry(r *http.Request) middleware.LogEntry {
	ctx := r.Context()
	clientIP := cmp.Or(middleware.GetClientIP(ctx), r.RemoteAddr)
	reqIDField := zap.Skip()
	if reqID, ok := platform.RequestIDFromContext(ctx); ok {
		reqIDField = zap.String("request_id", reqID)
	} else if reqID := middleware.GetReqID(ctx); reqID != "" {
		reqIDField = zap.String("request_id", reqID)
	}
	subjectIDField := zap.Skip()
	if subjID, ok := platform.SubjectIDFromContext(ctx); ok {
		subjectIDField = zap.String("subject_id", subjID)
	}
	logger := f.logger
	if logger == nil {
		logger = platform.NopLogger()
	}
	return new(zapLogEntry{
		reqIDField:     reqIDField,
		subjectIDField: subjectIDField,
		logger:         logger,
		method:         r.Method,
		path:           r.URL.Path,
		clientIP:       clientIP,
		remoteAddr:     r.RemoteAddr,
	})
}

func (e *zapLogEntry) Write(status, bytes int, _ http.Header, elapsed time.Duration, _ any) {
	e.logger.Info("http_access",
		zap.String("method", e.method),
		zap.String("path", e.path),
		zap.Int("status", status),
		zap.Int("bytes", bytes),
		zap.Duration("duration", elapsed),
		zap.String("client_ip", e.clientIP),
		zap.String("remote_addr", e.remoteAddr),
		e.reqIDField,
		e.subjectIDField,
	)
}

func (e *zapLogEntry) Panic(v any, stack []byte) {
	e.logger.Error("http_panic_recovered",
		zap.String("method", e.method),
		zap.String("path", e.path),
		zap.Any("panic", v),
		zap.ByteString("stack", stack),
		e.reqIDField,
		e.subjectIDField,
	)
}

func writeProbeStatus(w http.ResponseWriter, statusCode int, status string) {
	var buf [probeJSONBufSize]byte
	b := buf[:0]
	b = append(b, `{"status":"`...)
	b = append(b, status...)
	b = append(b, `","timestamp":"`...)
	b = time.Now().UTC().AppendFormat(b, time.RFC3339Nano)
	b = append(b, "\"}\n"...)
	w.Header().Set(platform.HeaderContentType, platform.MediaTypeJSON)
	w.WriteHeader(statusCode)
	if _, err := w.Write(b); err != nil {
		return
	}
}

func probeStatusHandler(status string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		writeProbeStatus(w, http.StatusOK, status)
	}
}

func startupStatusHandler(startup *startupState) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		if startup != nil && !startup.ready.Load() {
			writeProbeStatus(w, http.StatusServiceUnavailable, probeStatusStarting)
			return
		}
		writeProbeStatus(w, http.StatusOK, probeStatusStarted)
	}
}

func registerProbes(r chi.Router, pg, es Pinger, readinessTimeout time.Duration, startup *startupState) {
	healthHandler := probeStatusHandler(probeStatusOK)
	r.Get(routeHealthz, healthHandler)
	r.Get(routeLivez, healthHandler)
	r.Get(routeStartupz, startupStatusHandler(startup))
	r.Get(routeReadyz, handleReadiness(pg, es, readinessTimeout))
}

func probeReadiness(ctx context.Context, pg, es Pinger, readinessTimeout time.Duration) readinessOutcome {
	pingCtx, cancel := context.WithTimeout(ctx, readinessTimeout)
	defer cancel()

	var wg sync.WaitGroup
	var pgErr, esErr error

	wg.Go(func() {
		if pg != nil {
			pgErr = pg.Ping(pingCtx)
		} else {
			pgErr = errors.New("postgres client uninitialized")
		}
	})

	wg.Go(func() {
		if es != nil {
			esErr = es.Ping(pingCtx)
		} else {
			esErr = errors.New("elasticsearch client uninitialized")
		}
	})

	wg.Wait()

	details := map[string]string{
		depNamePostgres:      probeStatusOK,
		depNameElasticsearch: probeStatusOK,
	}

	ready := true
	if pgErr != nil {
		ready = false
		details[depNamePostgres] = pgErr.Error()
	}
	if esErr != nil {
		ready = false
		details[depNameElasticsearch] = esErr.Error()
	}

	status := probeStatusReady
	httpStatus := http.StatusOK
	if !ready {
		status = probeStatusNotReady
		httpStatus = http.StatusServiceUnavailable
	}

	return readinessOutcome{
		details:    details,
		status:     status,
		httpStatus: httpStatus,
	}
}

func writeReadiness(w http.ResponseWriter, outcome readinessOutcome) {
	platform.WriteJSON(w, nil, outcome.httpStatus, readinessResponse{
		Details:   outcome.details,
		Status:    outcome.status,
		Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
	})
}

func handleReadiness(pg, es Pinger, readinessTimeout time.Duration) http.HandlerFunc {
	var sfGroup singleflight.Group
	return func(w http.ResponseWriter, r *http.Request) {
		probeCtx := context.WithoutCancel(r.Context())
		ch := sfGroup.DoChan(readinessSingleflightKey, func() (any, error) {
			return probeReadiness(probeCtx, pg, es, readinessTimeout), nil
		})

		select {
		case res := <-ch:
			if outcome, ok := res.Val.(readinessOutcome); ok {
				writeReadiness(w, outcome)
				return
			}
			writeReadiness(w, readinessOutcome{
				httpStatus: http.StatusServiceUnavailable,
				status:     probeStatusNotReady,
				details: map[string]string{
					depNamePostgres:      probeStatusNotReady,
					depNameElasticsearch: probeStatusNotReady,
				},
			})
		case <-r.Context().Done():
			errMsg := r.Context().Err().Error()
			writeReadiness(w, readinessOutcome{
				httpStatus: http.StatusServiceUnavailable,
				status:     probeStatusNotReady,
				details: map[string]string{
					depNamePostgres:      errMsg,
					depNameElasticsearch: errMsg,
				},
			})
		}
	}
}

func methodNotAllowedHandler(logger *zap.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		platform.WriteJSON(w, logger, http.StatusMethodNotAllowed, query.ErrorResponse{
			Code:    domain.CodeMethodNotAllowed,
			Message: msgMethodNotAllowed,
			Error:   msgMethodNotAllowed,
		})
	}
}

func notFoundHandler(logger *zap.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		platform.WriteJSON(w, logger, http.StatusNotFound, query.ErrorResponse{
			Code:    codeNotFound,
			Message: msgNotFound,
			Error:   msgNotFound,
		})
	}
}

func buildRouter(
	pg, es Pinger,
	ingestHandler *ingest.Handler,
	queryHandler *query.Handler,
	cfg *config.Config,
	logger *zap.Logger,
	startup *startupState,
) chi.Router {
	if logger == nil {
		logger = platform.NopLogger()
	}

	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(requestLogContextMiddleware)
	r.Use(middleware.ClientIPFromRemoteAddr)
	r.Use(middleware.RequestLogger(new(zapLogFormatter{logger: logger})))
	r.Use(middleware.Recoverer)
	r.MethodNotAllowed(methodNotAllowedHandler(logger))
	r.NotFound(notFoundHandler(logger))

	registerProbes(r, pg, es, cfg.Server.WithDefaults().ReadinessTimeout, startup)

	if ingestHandler != nil || queryHandler != nil {
		authMiddleware := auth.SubjectMiddleware(cfg.Security.SubjectHeader)
		mountVersioned := func(vr chi.Router) {
			vr.Group(func(sr chi.Router) {
				sr.Use(authMiddleware)
				if ingestHandler != nil {
					ingestHandler.RegisterVersionedRoutes(sr)
				}
				if queryHandler != nil {
					queryHandler.RegisterVersionedRoutes(sr)
				}
			})
		}
		r.Route(routePrefixV1, mountVersioned)
		r.Route(routePrefixAPIV1, mountVersioned)
	}

	return r
}
