package auth

import (
	"crypto/sha256"
	"errors"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"testing/quick"

	"github.com/flexer2006/findline-core/internal/domain"
)

const (
	sha256HexLen               = sha256.Size * 2
	propMonotonicityIterations = 1000
	propPermutationIterations  = 500
	propFailClosedIterations   = 250
)

func TestProperty_ScopeIntersectionMonotonicity(t *testing.T) {
	t.Parallel()

	property := func(indices []string, tenant, reqIndex, reqTenant string) bool {
		var cleanIndices []string
		for _, idx := range indices {
			trimmed := strings.TrimSpace(idx)
			if trimmed != "" && !slices.Contains(cleanIndices, trimmed) {
				cleanIndices = append(cleanIndices, trimmed)
			}
		}

		if len(cleanIndices) == 0 {
			eff, err := EffectiveScope(nil, reqIndex, reqTenant)
			return eff == nil && err != nil
		}

		authScope := new(Scope{
			SubjectID:       testSubject01,
			LogicalIndexIDs: cleanIndices,
			TenantID:        strings.TrimSpace(tenant),
			ScopeHash:       ScopeHash(cleanIndices),
		})

		eff, err := EffectiveScope(authScope, reqIndex, reqTenant)
		if err != nil {
			return eff == nil
		}

		if len(eff) > len(authScope.LogicalIndexIDs) {
			return false
		}

		for _, eIdx := range eff {
			if !slices.Contains(authScope.LogicalIndexIDs, eIdx) {
				return false
			}
		}

		trimmedReq := strings.TrimSpace(reqIndex)
		if trimmedReq != "" {
			if len(eff) != 1 || eff[0] != trimmedReq {
				return false
			}
		}

		return true
	}

	if err := quick.Check(property, new(quick.Config{MaxCount: propMonotonicityIterations})); err != nil {
		t.Fatalf("Scope intersection monotonicity property violated: %v", err)
	}
}

func TestProperty_ScopeHashPermutationInvariance(t *testing.T) {
	t.Parallel()

	property := func(indices []string) bool {
		if len(indices) == 0 {
			return len(ScopeHash(indices)) == sha256HexLen
		}

		clean := make([]string, 0, len(indices))
		for _, s := range indices {
			if s != "" {
				clean = append(clean, s)
			}
		}
		if len(clean) == 0 {
			return true
		}

		hash1 := ScopeHash(clean)
		if len(hash1) != sha256HexLen {
			return false
		}

		perm := slices.Clone(clean)
		rand.Shuffle(len(perm), func(i, j int) {
			perm[i], perm[j] = perm[j], perm[i]
		})

		hash2 := ScopeHash(perm)
		return hash1 == hash2
	}

	if err := quick.Check(property, new(quick.Config{MaxCount: propPermutationIterations})); err != nil {
		t.Fatalf("Scope hash permutation invariance property violated: %v", err)
	}
}

func TestProperty_FailClosedOnNilOrEmptyScope(t *testing.T) {
	t.Parallel()

	property := func(reqIndex, reqTenant string) bool {
		eff1, err1 := EffectiveScope(nil, reqIndex, reqTenant)
		if eff1 != nil || !errors.Is(err1, domain.ErrAccessDenied) {
			return false
		}

		emptyScope := new(Scope{LogicalIndexIDs: []string{}})
		eff2, err2 := EffectiveScope(emptyScope, reqIndex, reqTenant)
		return eff2 == nil && errors.Is(err2, domain.ErrAccessDenied)
	}

	if err := quick.Check(property, new(quick.Config{MaxCount: propFailClosedIterations})); err != nil {
		t.Fatalf("Fail closed on nil/empty scope property violated: %v", err)
	}
}
