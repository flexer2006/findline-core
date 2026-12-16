package query

import (
	"bytes"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/platform"
)

const (
	maxSearchBodyBytes   int64 = 1 << 20
	maxClosePITBodyBytes int64 = 64 << 10

	routePrefixV1    = "/v1"
	routePrefixAPIV1 = "/api/v1"
	routeSearch      = "/search"
	routeSearchPIT   = "/search/pit"

	queryParamPITID  = "pit_id"
	queryParamCursor = "cursor_token"
)

type ErrorResponse struct {
	Code    domain.ErrorCode `json:"code"`
	Message string           `json:"message"`
	Error   string           `json:"error"`
}

type Handler struct {
	service *Service
	logger  *zap.Logger
}

func NewHandler(svc *Service, loggers ...*zap.Logger) *Handler {
	var l *zap.Logger
	if len(loggers) > 0 && loggers[0] != nil {
		l = loggers[0]
	} else {
		l = platform.NopLogger()
	}
	return new(Handler{
		service: svc,
		logger:  l,
	})
}

func (h *Handler) RegisterVersionedRoutes(r chi.Router) {
	r.Post(routeSearch, h.HandleSearch)
	r.Delete(routeSearchPIT, h.HandleClosePIT)
}

func (h *Handler) RegisterRoutes(r chi.Router) {
	r.Route(routePrefixV1, h.RegisterVersionedRoutes)
	r.Route(routePrefixAPIV1, h.RegisterVersionedRoutes)
}

func (h *Handler) decodeOptionalJSONBody(
	w http.ResponseWriter,
	r *http.Request,
	limit int64,
	errCode domain.ErrorCode,
	dst any,
) bool {
	if r.Body == nil {
		return true
	}
	bodyBytes, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		h.writeError(w, http.StatusBadRequest, "failed to read request body", errCode)
		return false
	}
	if int64(len(bodyBytes)) > limit {
		h.writeError(w, http.StatusRequestEntityTooLarge, domain.ErrPayloadTooLarge.Error(), domain.CodePayloadTooLarge)
		return false
	}
	if len(bytes.TrimSpace(bodyBytes)) > 0 {
		if uErr := jsonv2.Unmarshal(bodyBytes, dst, platform.PreserveJSONNumbers()); uErr != nil {
			h.writeError(w, http.StatusBadRequest, "malformed JSON request body", errCode)
			return false
		}
	}
	return true
}

func (h *Handler) HandleSearch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		h.writeError(w, http.StatusMethodNotAllowed, domain.ErrInvalidQuery.Error(), domain.CodeMethodNotAllowed)
		return
	}

	if ct := r.Header.Get(platform.HeaderContentType); ct != "" {
		mt := platform.ParseMediaType(ct)
		if !strings.EqualFold(mt, platform.MediaTypeJSON) {
			h.writeError(w, http.StatusUnsupportedMediaType, "content-type must be "+platform.MediaTypeJSON, domain.CodeUnsupportedMediaType)
			return
		}
	}

	req := new(SearchRequest)
	if !h.decodeOptionalJSONBody(w, r, maxSearchBodyBytes, domain.CodeInvalidQuery, req) {
		return
	}

	ctx := r.Context()
	log := platform.WithContext(ctx, h.logger)
	if ce := log.Check(zapcore.DebugLevel, "search request received"); ce != nil {
		ce.Write(
			zap.String("path", r.URL.Path),
			zap.Int("query_length", utf8.RuneCountInString(req.Query)),
			zap.String("query_mode", req.QueryMode),
			zap.Int("facets_count", len(req.Facets)),
			zap.Bool("has_timeline", req.Timeline != nil),
			zap.Bool("has_time_range", req.Filters.TimeRange != nil),
			zap.Bool("has_cursor", req.Pagination != nil && req.Pagination.CursorToken != ""),
		)
	}

	resp, err := h.service.Search(ctx, req)
	if err != nil {
		log.Warn("search request failed",
			zap.String("path", r.URL.Path),
			zap.Error(err),
		)
		h.handleDomainError(w, err)
		return
	}

	log.Info("search request succeeded",
		zap.String("path", r.URL.Path),
		zap.Int64("took_ms", resp.TookMS),
		zap.Int64("total_hits", resp.Total.Value),
		zap.Int("hits_count", len(resp.Hits)),
	)

	platform.WriteJSON(w, h.logger, http.StatusOK, resp)
}

func (h *Handler) HandleClosePIT(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		h.writeError(w, http.StatusMethodNotAllowed, "method not allowed", domain.CodeMethodNotAllowed)
		return
	}

	bodyReq := new(ClosePITRequest)
	if !h.decodeOptionalJSONBody(w, r, maxClosePITBodyBytes, domain.CodeMalformedRequestBody, bodyReq) {
		return
	}

	req := new(ClosePITRequest{
		CursorToken: strings.TrimSpace(r.URL.Query().Get(queryParamCursor)),
		PITID:       strings.TrimSpace(r.URL.Query().Get(queryParamPITID)),
	})
	if req.CursorToken == "" {
		req.CursorToken = bodyReq.CursorToken
	}
	if req.PITID == "" {
		req.PITID = bodyReq.PITID
	}

	ctx := r.Context()
	log := platform.WithContext(ctx, h.logger)
	if ce := log.Check(zapcore.DebugLevel, "close PIT request received"); ce != nil {
		ce.Write(
			zap.String("path", r.URL.Path),
			zap.Bool("has_pit_id", req.PITID != ""),
			zap.Bool("has_cursor_token", req.CursorToken != ""),
		)
	}

	resp, err := h.service.ClosePIT(ctx, req)
	if err != nil {
		log.Warn("close PIT request failed",
			zap.String("path", r.URL.Path),
			zap.Error(err),
		)
		h.handleDomainError(w, err)
		return
	}

	log.Info("close PIT request succeeded",
		zap.String("path", r.URL.Path),
		zap.Bool("closed", resp.Closed),
		zap.String("pit_id", resp.PITID),
	)

	platform.WriteJSON(w, h.logger, http.StatusOK, resp)
}

func (h *Handler) handleDomainError(w http.ResponseWriter, err error) {
	status := domain.HTTPStatus(err)
	code := domain.ErrorCodeOf(err)
	message := err.Error()

	if domErr, ok := errors.AsType[*domain.Error](err); ok && domErr != nil {
		if domErr.Code != "" {
			code = domErr.Code
		}
		if domErr.Message != "" {
			message = domErr.Message
		}
	}

	if errors.Is(err, domain.ErrInternal) || status == http.StatusInternalServerError {
		message = domain.ErrInternal.Error()
	}

	h.writeError(w, status, message, code)
}

func (h *Handler) writeError(w http.ResponseWriter, status int, message string, code domain.ErrorCode) {
	platform.WriteJSON(w, h.logger, status, ErrorResponse{
		Code:    code,
		Message: message,
		Error:   message,
	})
}
