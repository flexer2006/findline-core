package harness

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"sync"

	"github.com/flexer2006/findline-core/internal/app"
	"github.com/flexer2006/findline-core/internal/auth"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/ingest"
)

var (
	_ auth.GrantStore        = (*MockPG)(nil)
	_ ingest.AccessValidator = (*MockPG)(nil)
	_ app.Pinger             = (*MockPG)(nil)
)

type MockPG struct {
	pingErr          error
	queryErr         error
	tenants          map[string]bool
	logicalIdxs      map[string]string
	pipelineSubjects map[string]string
	activeGrants     map[string]map[string]bool
	mu               sync.RWMutex
}

func NewMockPG() *MockPG {
	return new(MockPG{
		tenants:          make(map[string]bool),
		logicalIdxs:      make(map[string]string),
		pipelineSubjects: make(map[string]string),
		activeGrants:     make(map[string]map[string]bool),
	})
}

func (m *MockPG) Ping(ctx context.Context) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return m.pingErr
}

func (m *MockPG) GetActiveGrants(ctx context.Context, subjectID string) ([]domain.ActiveGrant, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if m.queryErr != nil {
		return nil, m.queryErr
	}

	indices, ok := m.activeGrants[subjectID]
	if !ok || len(indices) == 0 {
		return []domain.ActiveGrant{}, nil
	}

	res := make([]domain.ActiveGrant, 0, len(indices))
	for idx, active := range indices {
		if !active {
			continue
		}
		tenant := m.logicalIdxs[idx]
		if m.tenants[tenant] {
			res = append(res, domain.ActiveGrant{
				LogicalIndexID: idx,
				TenantID:       tenant,
			})
		}
	}
	slices.SortFunc(res, func(a, b domain.ActiveGrant) int {
		if c := cmp.Compare(a.LogicalIndexID, b.LogicalIndexID); c != 0 {
			return c
		}
		return cmp.Compare(a.TenantID, b.TenantID)
	})
	return res, nil
}

func (m *MockPG) ValidateIngestAccess(ctx context.Context, subjectID, tenantID, logicalIndexID string) error {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if ctx.Err() != nil {
		return ctx.Err()
	}
	if m.queryErr != nil {
		return domain.ErrStorageUnavailable
	}

	trimmedSubj := strings.TrimSpace(subjectID)
	if trimmedSubj == "" {
		return domain.ErrForbidden
	}

	pipelineTenant, isPipeline := m.pipelineSubjects[trimmedSubj]
	subjectAuthorized := isPipeline && (pipelineTenant == "" || pipelineTenant == tenantID)
	if !subjectAuthorized {
		if grants, ok := m.activeGrants[trimmedSubj]; ok && grants[logicalIndexID] {
			subjectAuthorized = true
		}
	}
	if !subjectAuthorized {
		return domain.ErrForbidden
	}

	if strings.TrimSpace(tenantID) == "" || strings.TrimSpace(logicalIndexID) == "" {
		return domain.ErrIndexMismatch
	}
	owner, exists := m.logicalIdxs[logicalIndexID]
	if !exists || owner != tenantID || !m.tenants[tenantID] {
		return domain.ErrIndexMismatch
	}
	return nil
}

func (m *MockPG) AddPipelineSubject(subjectID string, tenantID ...string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var scopedTenant string
	if len(tenantID) > 0 {
		scopedTenant = strings.TrimSpace(tenantID[0])
	}
	m.pipelineSubjects[subjectID] = scopedTenant
}

func (m *MockPG) AddTenant(tenantID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tenants[tenantID] = true
}

func (m *MockPG) AddLogicalIndex(idxID, tenantID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.logicalIdxs[idxID] = tenantID
}

func (m *MockPG) AddGrant(subjectID, idxID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.activeGrants[subjectID]; !ok {
		m.activeGrants[subjectID] = make(map[string]bool)
	}
	m.activeGrants[subjectID][idxID] = true
}

func (m *MockPG) RevokeGrant(subjectID, idxID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if grants, ok := m.activeGrants[subjectID]; ok {
		delete(grants, idxID)
	}
}

func (m *MockPG) SetPingErr(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pingErr = err
}

func (m *MockPG) SetQueryErr(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.queryErr = err
}
