package auth

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/flexer2006/findline-core/internal/domain"
)

type GrantStore interface {
	GetActiveGrants(ctx context.Context, subjectID string) ([]domain.ActiveGrant, error)
}

type PGResolver struct{ store GrantStore }

var _ Resolver = (*PGResolver)(nil)

func NewPGResolver(store GrantStore) *PGResolver {
	return new(PGResolver{store: store})
}

func (r *PGResolver) ResolveGrants(ctx context.Context, subjectID string) (*Scope, error) {
	trimmedSubject := strings.TrimSpace(subjectID)
	if trimmedSubject == "" {
		return nil, domain.ErrMissingSubject
	}

	if r.store == nil {
		return nil, fmt.Errorf("%w: grant store is nil", domain.ErrAuthLookupFailed)
	}

	grants, err := r.store.GetActiveGrants(ctx, trimmedSubject)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", domain.ErrAuthLookupFailed, err)
	}

	if len(grants) == 0 {
		return new(Scope{
			LogicalIndexIDs: []string{},
			TenantIDs:       []string{},
			SubjectID:       trimmedSubject,
			TenantID:        "",
			ScopeHash:       ScopeHash(nil),
		}), nil
	}

	uniqueIndices := make([]string, 0, len(grants))
	uniqueTenants := make([]string, 0, len(grants))

	for _, g := range grants {
		if idx := strings.TrimSpace(g.LogicalIndexID); idx != "" {
			uniqueIndices = append(uniqueIndices, idx)
		}
		if tID := strings.TrimSpace(g.TenantID); tID != "" {
			uniqueTenants = append(uniqueTenants, tID)
		}
	}

	slices.Sort(uniqueIndices)
	uniqueIndices = slices.Compact(uniqueIndices)
	slices.Sort(uniqueTenants)
	uniqueTenants = slices.Compact(uniqueTenants)
	scopeHash := ScopeHash(uniqueIndices)

	var tenantID string
	if len(uniqueTenants) > 0 {
		tenantID = uniqueTenants[0]
	}

	return new(Scope{
		LogicalIndexIDs: uniqueIndices,
		TenantIDs:       uniqueTenants,
		SubjectID:       trimmedSubject,
		TenantID:        tenantID,
		ScopeHash:       scopeHash,
	}), nil
}

func EffectiveScope(authorized *Scope, requestedIndex, requestedTenant string) ([]string, error) {
	if authorized == nil || len(authorized.LogicalIndexIDs) == 0 {
		return nil, domain.ErrAccessDenied
	}

	reqIdx := strings.TrimSpace(requestedIndex)
	reqTenant := strings.TrimSpace(requestedTenant)

	if reqTenant != "" {
		if len(authorized.TenantIDs) > 0 {
			if !slices.Contains(authorized.TenantIDs, reqTenant) {
				return nil, domain.ErrAccessDenied
			}
		} else if authorized.TenantID != "" && reqTenant != authorized.TenantID {
			return nil, domain.ErrAccessDenied
		}
	}

	if reqIdx != "" {
		if !slices.Contains(authorized.LogicalIndexIDs, reqIdx) {
			return nil, domain.ErrAccessDenied
		}
		return []string{reqIdx}, nil
	}

	return slices.Clone(authorized.LogicalIndexIDs), nil
}
