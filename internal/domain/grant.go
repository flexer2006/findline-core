package domain

type ActiveGrant struct {
	LogicalIndexID string `json:"logical_index_id" db:"logical_index_id"`
	TenantID       string `json:"tenant_id" db:"tenant_id"`
}
