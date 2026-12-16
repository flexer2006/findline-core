package query

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/platform"
)

func (s *Service) executeESSearch(
	ctx context.Context,
	queryBytes []byte,
	pitID string,
	targetStreams []string,
) (io.ReadCloser, int64, error) {
	var targetIndices []string
	if pitID == "" {
		targetIndices = targetStreams
	}

	startTime := time.Now()
	res, err := s.esClient.Search(ctx, bytes.NewReader(queryBytes), targetIndices, s.limits.QueryTimeout)
	if err != nil {
		platform.WithContext(ctx, s.logger).Warn("elasticsearch search transport error", zap.Error(err))
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, 0, domain.ErrQueryTimeout
		}
		return nil, 0, domain.ErrStorageUnavailable
	}
	if res == nil {
		return nil, 0, domain.ErrStorageUnavailable
	}

	if res.IsError() {
		defer platform.CloseBody(res.Body, s.logger, "failed to close elasticsearch error response body")
		snippet := platform.ReadBodySnippet(res.Body, platform.DefaultSnippetLimit)
		platform.WithContext(ctx, s.logger).Warn(
			"elasticsearch search returned error status",
			zap.Int("status_code", res.StatusCode),
			zap.String("es_error", snippet),
		)
		return nil, 0, classifyESSearchStatus(res.StatusCode, pitID, snippet)
	}

	tookMS := time.Since(startTime).Milliseconds()
	return res.Body, tookMS, nil
}

func classifyESSearchStatus(statusCode int, pitID, snippet string) error {
	switch statusCode {
	case http.StatusNotFound:
		if pitID != "" || strings.Contains(strings.ToLower(snippet), esSearchContextMissingSub) {
			return domain.ErrCursorExpired
		}
		return domain.ErrStorageUnavailable
	case http.StatusRequestTimeout, http.StatusGatewayTimeout:
		return domain.ErrQueryTimeout
	case http.StatusTooManyRequests:
		return domain.ErrESBackpressure
	case http.StatusBadRequest:
		return domain.ErrInvalidQuery
	default:
		return domain.ErrStorageUnavailable
	}
}
