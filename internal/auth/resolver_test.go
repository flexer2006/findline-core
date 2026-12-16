package auth

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/flexer2006/findline-core/internal/domain"
)

const (
	testTenant01 = "tok_t01"
	testTenant02 = "tok_t02"
	testTenant99 = "tok_t99"
)

type mockGrantStore struct {
	grantsFn func(ctx context.Context, subjectID string) ([]domain.ActiveGrant, error)
}

func (m *mockGrantStore) GetActiveGrants(ctx context.Context, subjectID string) ([]domain.ActiveGrant, error) {
	if m.grantsFn != nil {
		return m.grantsFn(ctx, subjectID)
	}
	return nil, nil
}

func TestPGResolver_ResolveGrants(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	tests := [...]struct {
		store        GrantStore
		wantErr      error
		checkScope   func(t *testing.T, scope *Scope)
		name         string
		subjectID    string
		wantNilScope bool
	}{
		{
			name:         "empty subject ID returns ErrMissingSubject",
			store:        new(mockGrantStore),
			subjectID:    "",
			wantErr:      domain.ErrMissingSubject,
			wantNilScope: true,
		},
		{
			name:         "whitespace subject ID returns ErrMissingSubject",
			store:        new(mockGrantStore),
			subjectID:    "   \t\n",
			wantErr:      domain.ErrMissingSubject,
			wantNilScope: true,
		},
		{
			name:         "nil grant store fails closed with ErrAuthLookupFailed",
			store:        nil,
			subjectID:    testSubject01,
			wantErr:      domain.ErrAuthLookupFailed,
			wantNilScope: true,
		},
		{
			name: "database timeout fails closed with ErrAuthLookupFailed",
			store: new(mockGrantStore{
				grantsFn: func(_ context.Context, _ string) ([]domain.ActiveGrant, error) {
					return nil, context.DeadlineExceeded
				},
			}),
			subjectID:    testSubject01,
			wantErr:      domain.ErrAuthLookupFailed,
			wantNilScope: true,
		},
		{
			name: "zero active grants returns empty scope and nil scope hash",
			store: new(mockGrantStore{
				grantsFn: func(_ context.Context, _ string) ([]domain.ActiveGrant, error) {
					return []domain.ActiveGrant{}, nil
				},
			}),
			subjectID: testSubject01,
			wantErr:   nil,
			checkScope: func(t *testing.T, scope *Scope) {
				t.Helper()
				if len(scope.LogicalIndexIDs) != 0 {
					t.Errorf("expected 0 indices, got %v", scope.LogicalIndexIDs)
				}
				if scope.ScopeHash != ScopeHash(nil) {
					t.Errorf("expected empty scope hash, got %s", scope.ScopeHash)
				}
				if scope.TenantID != "" {
					t.Errorf("expected empty tenant ID, got %s", scope.TenantID)
				}
			},
		},
		{
			name: "active grants are deduplicated, sorted, and tenant is extracted",
			store: new(mockGrantStore{
				grantsFn: func(_ context.Context, _ string) ([]domain.ActiveGrant, error) {
					return []domain.ActiveGrant{
						{LogicalIndexID: testIndex03, TenantID: testTenant01},
						{LogicalIndexID: testIndex01, TenantID: testTenant01},
						{LogicalIndexID: testIndex03, TenantID: testTenant01},
						{LogicalIndexID: "", TenantID: testTenant01},
						{LogicalIndexID: testIndex02, TenantID: testTenant01},
					}, nil
				},
			}),
			subjectID: testSubject01,
			wantErr:   nil,
			checkScope: func(t *testing.T, scope *Scope) {
				t.Helper()
				expectedIndices := [...]string{testIndex01, testIndex02, testIndex03}
				if !slices.Equal(scope.LogicalIndexIDs, expectedIndices[:]) {
					t.Fatalf("indices = %v, want %v", scope.LogicalIndexIDs, expectedIndices)
				}
				if scope.TenantID != testTenant01 {
					t.Errorf("tenantID = %q, want %q", scope.TenantID, testTenant01)
				}
				if scope.ScopeHash != ScopeHash(expectedIndices[:]) {
					t.Errorf("scope hash mismatch: %s != %s", scope.ScopeHash, ScopeHash(expectedIndices[:]))
				}
			},
		},
		{
			name: "cross-tenant active grants sorted deterministically",
			store: new(mockGrantStore{
				grantsFn: func(_ context.Context, _ string) ([]domain.ActiveGrant, error) {
					return []domain.ActiveGrant{
						{LogicalIndexID: testIndex03, TenantID: testTenant02},
						{LogicalIndexID: testIndex01, TenantID: testTenant01},
					}, nil
				},
			}),
			subjectID: testSubject02,
			wantErr:   nil,
			checkScope: func(t *testing.T, scope *Scope) {
				t.Helper()
				wantTenants := [...]string{testTenant01, testTenant02}
				if !slices.Equal(scope.TenantIDs, wantTenants[:]) {
					t.Errorf("tenantIDs = %v, want %v", scope.TenantIDs, wantTenants)
				}
				if scope.TenantID != testTenant01 {
					t.Errorf("tenantID = %q, want %q", scope.TenantID, testTenant01)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			resolver := NewPGResolver(tc.store)
			scope, err := resolver.ResolveGrants(ctx, tc.subjectID)

			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Errorf("ResolveGrants(%q) error = %v, want %v", tc.subjectID, err, tc.wantErr)
				}
				if tc.wantNilScope && scope != nil {
					t.Errorf("expected nil scope, got %+v", scope)
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if scope == nil {
				t.Fatal("expected non-nil scope")
			}
			if tc.checkScope != nil {
				tc.checkScope(t, scope)
			}
		})
	}
}

func TestEffectiveScope(t *testing.T) {
	t.Parallel()
	tests := [...]struct {
		wantErr     error
		scope       *Scope
		name        string
		reqIndex    string
		reqTenant   string
		wantIndices []string
	}{
		{
			name:      "nil authorized scope returns ErrAccessDenied",
			scope:     nil,
			reqIndex:  testIndex01,
			reqTenant: testTenant01,
			wantErr:   domain.ErrAccessDenied,
		},
		{
			name: "empty authorized scope returns ErrAccessDenied",
			scope: new(Scope{
				SubjectID:       testSubject01,
				LogicalIndexIDs: []string{},
				TenantID:        testTenant01,
			}),
			reqIndex:  testIndex01,
			reqTenant: testTenant01,
			wantErr:   domain.ErrAccessDenied,
		},
		{
			name: "caller requests mismatched tenant returns ErrAccessDenied",
			scope: new(Scope{
				SubjectID:       testSubject01,
				LogicalIndexIDs: []string{testIndex01},
				TenantID:        testTenant01,
			}),
			reqIndex:  testIndex01,
			reqTenant: testTenant02,
			wantErr:   domain.ErrAccessDenied,
		},
		{
			name: "caller requests unpermitted logical index returns ErrAccessDenied",
			scope: new(Scope{
				SubjectID:       testSubject01,
				LogicalIndexIDs: []string{testIndex01, testIndex02},
				TenantID:        testTenant01,
			}),
			reqIndex:  testIndex03,
			reqTenant: testTenant01,
			wantErr:   domain.ErrAccessDenied,
		},
		{
			name: "caller requests permitted logical index returns single index",
			scope: new(Scope{
				SubjectID:       testSubject01,
				LogicalIndexIDs: []string{testIndex01, testIndex02, testIndex03},
				TenantID:        testTenant01,
			}),
			reqIndex:    testIndex02,
			reqTenant:   testTenant01,
			wantIndices: []string{testIndex02},
		},
		{
			name: "caller omits index filter returns all permitted indices",
			scope: new(Scope{
				SubjectID:       testSubject01,
				LogicalIndexIDs: []string{testIndex01, testIndex02},
				TenantID:        testTenant01,
			}),
			reqIndex:    "",
			reqTenant:   "",
			wantIndices: []string{testIndex01, testIndex02},
		},
		{
			name: "cross-tenant scope allows requesting second granted tenant",
			scope: new(Scope{
				LogicalIndexIDs: []string{testIndex01, testIndex03},
				TenantIDs:       []string{testTenant01, testTenant02},
				SubjectID:       testSubject01,
				TenantID:        testTenant01,
			}),
			reqIndex:    "",
			reqTenant:   testTenant02,
			wantIndices: []string{testIndex01, testIndex03},
		},
		{
			name: "cross-tenant scope rejects ungranted tenant",
			scope: new(Scope{
				LogicalIndexIDs: []string{testIndex01, testIndex03},
				TenantIDs:       []string{testTenant01, testTenant02},
				SubjectID:       testSubject01,
				TenantID:        testTenant01,
			}),
			reqIndex:  "",
			reqTenant: testTenant99,
			wantErr:   domain.ErrAccessDenied,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			effective, err := EffectiveScope(tc.scope, tc.reqIndex, tc.reqTenant)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Errorf("EffectiveScope error = %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !slices.Equal(effective, tc.wantIndices) {
				t.Errorf("effective scope = %v, want %v", effective, tc.wantIndices)
			}
		})
	}
}
