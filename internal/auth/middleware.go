package auth

import (
	"maps"
	"net/http"
	"strings"

	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/platform"
)

const (
	DefaultSubjectHeader  = config.DefaultSubjectHeader
	untrustedHeaderPrefix = "x-remote-"
)

type ErrorResponse struct {
	Code    domain.ErrorCode `json:"code"`
	Message string           `json:"message"`
	Error   string           `json:"error"`
}

func isUntrustedProxyHeader(key string, _ []string) bool {
	return len(key) >= len(untrustedHeaderPrefix) &&
		strings.EqualFold(key[:len(untrustedHeaderPrefix)], untrustedHeaderPrefix)
}

func SubjectMiddleware(subjectHeader string) func(http.Handler) http.Handler {
	if strings.TrimSpace(subjectHeader) == "" {
		subjectHeader = DefaultSubjectHeader
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rawSubject := r.Header.Get(subjectHeader)
			subjectID := strings.TrimSpace(rawSubject)

			if subjectID == "" {
				platform.WriteJSON(w, nil, http.StatusUnauthorized, ErrorResponse{
					Code:    domain.CodeMissingSubject,
					Message: domain.ErrMissingSubject.Error(),
					Error:   domain.ErrMissingSubject.Error(),
				})
				return
			}

			maps.DeleteFunc(r.Header, isUntrustedProxyHeader)

			ctx := ContextWithSubject(r.Context(), subjectID)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}
