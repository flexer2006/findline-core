package auth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"

	"github.com/flexer2006/findline-core/internal/platform"
)

type contextKey string

const subjectContextKey contextKey = "findline.subject_id"

const scopeHashSeparator = ","

type Scope struct {
	SubjectID       string   `json:"subject_id"`
	TenantID        string   `json:"tenant_id"`
	ScopeHash       string   `json:"scope_hash"`
	LogicalIndexIDs []string `json:"logical_index_ids"`
	TenantIDs       []string `json:"tenant_ids,omitempty"`
}

type Resolver interface {
	ResolveGrants(ctx context.Context, subjectID string) (*Scope, error)
}

func SubjectFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	v, ok := ctx.Value(subjectContextKey).(string)
	if !ok || strings.TrimSpace(v) == "" {
		return "", false
	}
	return v, true
}

func ContextWithSubject(ctx context.Context, subjectID string) context.Context {
	ctx = platform.ContextWithSubjectID(ctx, subjectID)
	return context.WithValue(ctx, subjectContextKey, subjectID)
}

func ScopeHash(logicalIndexIDs []string) string {
	unique := make([]string, 0, len(logicalIndexIDs))
	for _, id := range logicalIndexIDs {
		if trimmed := strings.TrimSpace(id); trimmed != "" {
			unique = append(unique, trimmed)
		}
	}

	if len(unique) == 0 {
		sum := sha256.Sum256(nil)
		return hex.EncodeToString(sum[:])
	}

	slices.Sort(unique)
	unique = slices.Compact(unique)
	sum := sha256.Sum256([]byte(strings.Join(unique, scopeHashSeparator)))
	return hex.EncodeToString(sum[:])
}
