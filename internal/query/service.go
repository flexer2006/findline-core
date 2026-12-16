package query

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/flexer2006/findline-core/internal/auth"
	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/platform"
)

const (
	msgPITClosed         = "PIT successfully closed"
	pitNotFoundSubstring = "not found"
	pitReleasedSubstring = "already released"
	pitExpiredSubstring  = "expired"
	pitCleanupTimeout    = 2 * time.Second
)

type Service struct {
	aclResolver  auth.Resolver
	esClient     ESClient
	builder      *Builder
	cursorEngine *CursorCodec
	logger       *zap.Logger
	secConfig    config.Security
	limits       config.SearchLimits
}

func NewService(
	authResolver auth.Resolver,
	esClient ESClient,
	limits config.SearchLimits,
	secConfig config.Security,
	loggers ...*zap.Logger,
) (*Service, error) {
	limits = limits.WithDefaults()
	secConfig = secConfig.WithDefaults()
	cursorEngine, err := NewCursorCodec(secConfig.CursorHMACSecret, secConfig.CursorLifetime)
	if err != nil {
		return nil, fmt.Errorf("initialize cursor engine: %w", err)
	}
	var l *zap.Logger
	if len(loggers) > 0 && loggers[0] != nil {
		l = loggers[0]
	} else {
		l = platform.NopLogger()
	}
	return new(Service{
		aclResolver:  authResolver,
		esClient:     esClient,
		builder:      NewBuilder(limits, secConfig.PITKeepAlive),
		cursorEngine: cursorEngine,
		logger:       l,
		secConfig:    secConfig,
		limits:       limits,
	}), nil
}

func (s *Service) resolveGrants(ctx context.Context, subjectID string) (*auth.Scope, error) {
	if s.aclResolver == nil {
		return nil, domain.ErrAuthLookupFailed
	}
	scope, err := s.aclResolver.ResolveGrants(ctx, subjectID)
	if err != nil {
		platform.WithContext(ctx, s.logger).Warn("PostgreSQL ACL resolution failed, failing closed", zap.Error(err))
		if errors.Is(err, domain.ErrMissingSubject) || errors.Is(err, domain.ErrAuthLookupFailed) {
			return nil, err
		}
		return nil, fmt.Errorf("%w: %w", domain.ErrAuthLookupFailed, err)
	}
	return scope, nil
}

func isPureContinuationRequest(req *SearchRequest) bool {
	return strings.TrimSpace(req.Query) == "" &&
		strings.TrimSpace(req.QueryMode) == "" &&
		len(req.Sort) == 0 &&
		req.Filters.IsEmpty() &&
		len(req.Facets) == 0 &&
		req.Timeline == nil &&
		!req.Suggestions
}

func restoreContinuationDefaults(req *SearchRequest, payload *CursorPayload) {
	isContinuationOnly := isPureContinuationRequest(req)

	if strings.TrimSpace(req.Query) == "" {
		req.Query = payload.Query
	}
	if strings.TrimSpace(req.QueryMode) == "" {
		req.QueryMode = payload.QueryMode
	}
	if len(req.Sort) == 0 && len(payload.Sort) > 0 {
		req.Sort = payload.Sort
	}
	if req.Filters.IsEmpty() && payload.Filters != nil {
		req.Filters = *payload.Filters
	}
	if len(req.Facets) == 0 && len(payload.Facets) > 0 {
		req.Facets = payload.Facets
	}
	if req.Timeline == nil && payload.Timeline != nil {
		req.Timeline = payload.Timeline
	}
	if isContinuationOnly && payload.Suggestions {
		req.Suggestions = true
	}
}

func (s *Service) resolveCursor(req *SearchRequest, subjectID, scopeHash string) (pitID string, searchAfter []any, err error) {
	if req.Pagination == nil {
		return "", nil, nil
	}
	hasRawPIT := strings.TrimSpace(req.Pagination.PITID) != ""
	hasRawSearchAfter := len(req.Pagination.SearchAfter) > 0
	cursorToken := strings.TrimSpace(req.Pagination.CursorToken)
	if cursorToken == "" {
		if hasRawPIT || hasRawSearchAfter {
			return "", nil, fmt.Errorf("%w: pit_id and search_after require cursor_token", domain.ErrInvalidQuery)
		}
		return "", nil, nil
	}
	if hasRawPIT || hasRawSearchAfter {
		return "", nil, fmt.Errorf("%w: pit_id and search_after cannot be combined with cursor_token", domain.ErrInvalidQuery)
	}

	payload, vErr := s.cursorEngine.VerifyCursor(cursorToken, subjectID, scopeHash)
	if vErr != nil {
		return "", nil, vErr
	}
	restoreContinuationDefaults(req, payload)

	expectedQHash := Fingerprint(req)
	if payload.QueryHash == "" || payload.QueryHash != expectedQHash {
		return "", nil, domain.ErrCursorInvalid
	}
	return payload.PITID, payload.SearchAfter, nil
}

func (s *Service) initFirstPagePIT(ctx context.Context, targetStreams []string) (string, error) {
	if s.esClient == nil {
		return "", domain.ErrStorageUnavailable
	}
	keepAlive := s.secConfig.PITKeepAlive
	if keepAlive <= 0 {
		keepAlive = config.DefaultPITKeepAlive
	}
	openedPIT, err := s.esClient.OpenPointInTime(ctx, targetStreams, keepAlive)
	if err != nil {
		platform.WithContext(ctx, s.logger).Warn("failed to open elasticsearch PIT", zap.Error(err))
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, domain.ErrQueryTimeout) {
			return "", domain.ErrQueryTimeout
		}
		return "", domain.ErrStorageUnavailable
	}
	return openedPIT, nil
}

func (s *Service) closePITBestEffort(ctx context.Context, pitID string) {
	if pitID == "" || s.esClient == nil {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), pitCleanupTimeout)
	defer cancel()
	if err := s.esClient.ClosePointInTime(cleanupCtx, pitID); err != nil {
		platform.WithContext(ctx, s.logger).Warn("best-effort PIT cleanup failed", zap.String("pit_id", pitID), zap.Error(err))
	}
}

func emptySearchResponse() *SearchResponse {
	return new(SearchResponse{
		Total: TotalHits{Relation: defaultTotalRelation},
	})
}

type searchPlan struct {
	emptyResp        *SearchResponse
	subjectID        string
	scopeHash        string
	normQuery        string
	pitID            string
	effectiveIndices []string
	searchAfter      []any
}

func (s *Service) authorizeAndValidateSearch(ctx context.Context, req *SearchRequest) (searchPlan, error) {
	subjectID, ok := auth.SubjectFromContext(ctx)
	if !ok || strings.TrimSpace(subjectID) == "" {
		return searchPlan{}, domain.ErrMissingSubject
	}

	authorizedScope, err := s.resolveGrants(ctx, subjectID)
	if err != nil {
		return searchPlan{}, err
	}

	pitID, searchAfter, err := s.resolveCursor(req, subjectID, authorizedScope.ScopeHash)
	if err != nil {
		return searchPlan{}, err
	}

	if len(authorizedScope.LogicalIndexIDs) == 0 {
		return searchPlan{emptyResp: emptySearchResponse()}, nil
	}

	effectiveIndices, err := auth.EffectiveScope(authorizedScope, req.Filters.LogicalIndexID, req.Filters.TenantID)
	if err != nil {
		return searchPlan{}, err
	}

	normQuery, err := s.builder.validateBounds(req)
	if err != nil {
		return searchPlan{}, err
	}
	return searchPlan{
		effectiveIndices: effectiveIndices,
		searchAfter:      searchAfter,
		subjectID:        subjectID,
		scopeHash:        authorizedScope.ScopeHash,
		normQuery:        normQuery,
		pitID:            pitID,
	}, nil
}

func (s *Service) Search(ctx context.Context, req *SearchRequest) (*SearchResponse, error) {
	if s.limits.QueryTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.limits.QueryTimeout)
		defer cancel()
	}

	if req == nil {
		req = new(SearchRequest)
	}

	plan, err := s.authorizeAndValidateSearch(ctx, req)
	if err != nil {
		return nil, err
	}
	if plan.emptyResp != nil {
		return plan.emptyResp, nil
	}

	if s.esClient == nil {
		return nil, domain.ErrStorageUnavailable
	}

	targetStreams, _ := targetEventStreams(plan.effectiveIndices)
	openedNewPIT := false
	if req.Pagination != nil && plan.pitID == "" {
		plan.pitID, err = s.initFirstPagePIT(ctx, targetStreams)
		if err != nil {
			return nil, err
		}
		openedNewPIT = plan.pitID != ""
	}

	resp, err := s.runSearchAndParse(
		ctx,
		req,
		plan.normQuery,
		plan.effectiveIndices,
		targetStreams,
		plan.pitID,
		plan.searchAfter,
		plan.subjectID,
		plan.scopeHash,
	)
	if err != nil {
		if openedNewPIT {
			s.closePITBestEffort(ctx, plan.pitID)
		}
		return nil, err
	}

	if openedNewPIT && (resp.Pagination == nil || !resp.Pagination.HasMore) {
		s.closePITBestEffort(ctx, plan.pitID)
		if resp.Pagination != nil {
			resp.Pagination.PITID = ""
		}
	}
	return resp, nil
}

func (s *Service) runSearchAndParse(
	ctx context.Context,
	req *SearchRequest,
	normQuery string,
	effectiveIndices, targetStreams []string,
	pitID string,
	searchAfter []any,
	subjectID, scopeHash string,
) (*SearchResponse, error) {
	queryBytes, err := s.builder.buildQueryJSONNormalized(req, normQuery, effectiveIndices, pitID, searchAfter)
	if err != nil {
		return nil, err
	}

	body, tookMS, err := s.executeESSearch(ctx, queryBytes, pitID, targetStreams)
	if err != nil {
		return nil, err
	}
	defer platform.CloseBody(body, s.logger, "failed to close elasticsearch search response body")

	return s.parseSearchResponse(body, tookMS, pitID, subjectID, scopeHash, req)
}

func (s *Service) ClosePIT(ctx context.Context, req *ClosePITRequest) (*ClosePITResponse, error) {
	subjectID, ok := auth.SubjectFromContext(ctx)
	if !ok || strings.TrimSpace(subjectID) == "" {
		return nil, domain.ErrMissingSubject
	}

	if s.limits.QueryTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.limits.QueryTimeout)
		defer cancel()
	}

	if req == nil {
		return nil, fmt.Errorf("%w: close pit request is nil", domain.ErrInvalidQuery)
	}
	if strings.TrimSpace(req.PITID) != "" {
		return nil, domain.ErrCursorInvalid
	}
	if strings.TrimSpace(req.CursorToken) == "" {
		return nil, fmt.Errorf("%w: cursor_token is required", domain.ErrInvalidQuery)
	}

	authorizedScope, err := s.resolveGrants(ctx, subjectID)
	if err != nil {
		return nil, err
	}
	if len(authorizedScope.LogicalIndexIDs) == 0 {
		return nil, domain.ErrAuthRevokedMidSession
	}

	payload, err := s.cursorEngine.VerifyCursor(req.CursorToken, subjectID, authorizedScope.ScopeHash)
	if err != nil {
		return nil, err
	}
	pitID := strings.TrimSpace(payload.PITID)
	if pitID == "" {
		return nil, domain.ErrCursorInvalid
	}

	if s.esClient == nil {
		return nil, domain.ErrStorageUnavailable
	}
	if err = s.esClient.ClosePointInTime(ctx, pitID); err != nil {
		platform.WithContext(ctx, s.logger).Warn("failed to close elasticsearch PIT", zap.String("pit_id", pitID), zap.Error(err))
		return nil, classifyClosePITError(err)
	}

	return new(ClosePITResponse{
		Closed:  true,
		PITID:   pitID,
		FreedAt: time.Now().UTC().Format(time.RFC3339),
		Message: msgPITClosed,
	}), nil
}

func classifyClosePITError(err error) error {
	lowerErr := strings.ToLower(err.Error())
	if errors.Is(err, ErrPITNotFound) ||
		strings.Contains(lowerErr, esSearchContextMissingSub) ||
		strings.Contains(err.Error(), "404") ||
		strings.Contains(lowerErr, pitNotFoundSubstring) ||
		strings.Contains(lowerErr, pitReleasedSubstring) ||
		strings.Contains(lowerErr, pitExpiredSubstring) {
		return domain.ErrCursorExpired
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, domain.ErrQueryTimeout) {
		return domain.ErrQueryTimeout
	}
	return domain.ErrStorageUnavailable
}
