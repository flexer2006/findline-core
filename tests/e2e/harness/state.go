package harness

import (
	"fmt"
	"strings"
)

const (
	TenantTok01 = "tok_t01"
	TenantTok02 = "tok_t02"

	IdxTok01 = "tok_idx_01"
	IdxTok02 = "tok_idx_02"
	IdxTok03 = "tok_idx_03"
	IdxTok04 = "tok_idx_04"

	SubTok01    = "tok_s01"
	SubTok02    = "tok_s02"
	SubTok03    = "tok_s03"
	SubTok99    = "tok_s99"
	SubPipeline = "tok_pipeline"

	SvcTok01 = "tok_svc_01"
	SvcTok02 = "tok_svc_02"
	SvcTok03 = "tok_svc_03"

	EvtCodeX01 = "EVT_X01"
	EvtCodeX02 = "EVT_X02"
	EvtCodeX03 = "EVT_X03"
	EvtCodeX04 = "EVT_X04"
	EvtCodeX05 = "EVT_X05"
	EvtCodeX06 = "EVT_X06"
	EvtCodeX07 = "EVT_X07"

	SynthHost01  = "h01.synth.invalid"
	SynthTrace01 = "tr_0001"
	SynthEpochTS = "2000-01-01T00:00:00Z"
	SynthIP01    = "192.0.2.1"
	SynthAgent01 = "synth-ua/1.0"
	SynthUUID01  = "10000000-0000-7000-8000-000000000001"

	RouteHealthz     = "/healthz"
	RouteLivez       = "/livez"
	RouteReadyz      = "/readyz"
	RouteEventsV1    = "/v1/events"
	RouteEventsAPIV1 = "/api/v1/events"
	RouteBatchV1     = "/v1/events/batch"
	RouteBatchAPIV1  = "/api/v1/events/batch"
	RouteSearchV1    = "/v1/search"
	RouteSearchAPIV1 = "/api/v1/search"
	RoutePITAPIV1    = "/api/v1/search/pit"

	HeaderIdempotencyKey = "Idempotency-Key"
	HeaderRemoteUser     = "X-Remote-User"
	HeaderRemoteTenant   = "X-Remote-Tenant"

	QueryWildcard  = "*"
	QueryModeFuzzy = "fuzzy"
)

type AuthorityConfig struct {
	LogicalIndexes   map[string]string
	Grants           map[string][]string
	Tenants          []string
	PipelineSubjects []string
}

func DefaultAuthorityConfig() AuthorityConfig {
	return AuthorityConfig{
		Tenants:          []string{TenantTok01, TenantTok02},
		PipelineSubjects: []string{SubPipeline},
		LogicalIndexes: map[string]string{
			IdxTok01: TenantTok01,
			IdxTok02: TenantTok01,
			IdxTok03: TenantTok01,
			IdxTok04: TenantTok02,
		},
		Grants: map[string][]string{
			SubTok01: {IdxTok01, IdxTok03},
			SubTok02: {IdxTok02},
			SubTok03: {IdxTok04},
		},
	}
}

func SeedAuthority(pg *MockPG, cfg AuthorityConfig) {
	for _, tenant := range cfg.Tenants {
		pg.AddTenant(tenant)
	}
	for _, subjectID := range cfg.PipelineSubjects {
		pg.AddPipelineSubject(subjectID)
	}
	for idxID, tenantID := range cfg.LogicalIndexes {
		pg.AddLogicalIndex(idxID, tenantID)
	}
	for subjectID, indices := range cfg.Grants {
		for _, idxID := range indices {
			pg.AddGrant(subjectID, idxID)
		}
	}
}

func SeedDefaultAuthority(pg *MockPG) {
	SeedAuthority(pg, DefaultAuthorityConfig())
}

func BuildNDJSON(rawLines ...string) string {
	if len(rawLines) == 0 {
		return ""
	}
	trimmed := make([]string, 0, len(rawLines))
	for _, line := range rawLines {
		trimmed = append(trimmed, strings.TrimSpace(line))
	}
	return strings.Join(trimmed, "\n") + "\n"
}

func MakeEventJSON(id, idx, tenant, svc, sev, code, msg string) string {
	return MakeEventAtJSON(id, SynthEpochTS, idx, tenant, svc, sev, code, msg)
}

func MakeEventAtJSON(id, ts, idx, tenant, svc, sev, code, msg string) string {
	return fmt.Sprintf(
		`{"event_id":%q,"timestamp":%q,"logical_index_id":%q,"tenant_id":%q,"service":%q,"severity":%q,"event_code":%q,"message":%q,"payload":{"k01":"v01"},"host":%q,"trace_id":%q}`,
		id, ts, idx, tenant, svc, sev, code, msg, SynthHost01, SynthTrace01,
	)
}
