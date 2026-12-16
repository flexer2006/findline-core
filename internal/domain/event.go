package domain

import (
	"time"
	"uuid"
)

type Severity string

const (
	SeverityDebug    Severity = "DEBUG"
	SeverityInfo     Severity = "INFO"
	SeverityWarn     Severity = "WARN"
	SeverityError    Severity = "ERROR"
	SeverityCritical Severity = "CRITICAL"
)

func (s Severity) IsValid() bool {
	switch s {
	case SeverityDebug, SeverityInfo, SeverityWarn, SeverityError, SeverityCritical:
		return true
	default:
		return false
	}
}

type Event struct {
	Timestamp      time.Time      `json:"timestamp"`
	Payload        map[string]any `json:"payload"`
	IngestedAt     *time.Time     `json:"ingested_at,omitempty"`
	LogicalIndexID string         `json:"logical_index_id"`
	TenantID       string         `json:"tenant_id"`
	Service        string         `json:"service"`
	Severity       Severity       `json:"severity"`
	EventCode      string         `json:"event_code"`
	Message        string         `json:"message"`
	Host           string         `json:"host"`
	TraceID        string         `json:"trace_id"`
	EventID        uuid.UUID      `json:"event_id"`
}
