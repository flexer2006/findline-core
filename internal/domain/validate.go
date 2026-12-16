package domain

import (
	"bytes"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
	"uuid"
)

const (
	MinIdentifierLength = 3
	MaxIdentifierLength = 64

	minFieldLength  = 1
	maxServiceLen   = 64
	maxEventCodeLen = 64
	maxHostLen      = 255
	maxTraceIDLen   = 64
	uuidStringLen   = 36

	identifierPattern = `^[a-z0-9_-]{3,64}$`
	servicePattern    = `^[a-z0-9._-]{1,64}$`
	eventCodePattern  = `^[A-Z0-9_.-]{1,64}$`
)

var preserveJSONNumbersOpt = jsonv2.WithUnmarshalers(
	jsonv2.UnmarshalFromFunc(func(dec *jsontext.Decoder, out *any) error {
		if dec.PeekKind() == '0' {
			val, err := dec.ReadValue()
			if err != nil {
				return err
			}
			*out = val.Clone()
			return nil
		}
		return errors.ErrUnsupported
	}),
)

type eventJSONDTO struct {
	Payload        map[string]any `json:"payload"`
	IngestedAt     *string        `json:"ingested_at"`
	EventID        string         `json:"event_id"`
	Timestamp      string         `json:"timestamp"`
	LogicalIndexID string         `json:"logical_index_id"`
	TenantID       string         `json:"tenant_id"`
	Service        string         `json:"service"`
	Severity       Severity       `json:"severity"`
	EventCode      string         `json:"event_code"`
	Message        string         `json:"message"`
	Host           string         `json:"host"`
	TraceID        string         `json:"trace_id"`
}

func isLowerAlnum(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9')
}

func isUpperAlnum(b byte) bool {
	return (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9')
}

func isAlphaNum(b byte) bool {
	return isLowerAlnum(b) || (b >= 'A' && b <= 'Z')
}

func matchASCII(s string, minLen, maxLen int, ok func(byte) bool) bool {
	if len(s) < minLen || len(s) > maxLen {
		return false
	}
	for i := range len(s) {
		if !ok(s[i]) {
			return false
		}
	}
	return true
}

func isIdentifierByte(b byte) bool { return isLowerAlnum(b) || b == '_' || b == '-' }
func isServiceByte(b byte) bool    { return isLowerAlnum(b) || b == '.' || b == '_' || b == '-' }
func isEventCodeByte(b byte) bool  { return isUpperAlnum(b) || b == '_' || b == '.' || b == '-' }
func isHostByte(b byte) bool       { return isAlphaNum(b) || b == '.' || b == '-' }
func isTraceIDByte(b byte) bool    { return isAlphaNum(b) || b == '_' || b == '-' }

func isValidIdentifier(s string) bool {
	return matchASCII(s, MinIdentifierLength, MaxIdentifierLength, isIdentifierByte)
}

func isValidService(s string) bool {
	return matchASCII(s, minFieldLength, maxServiceLen, isServiceByte)
}

func isValidEventCode(s string) bool {
	return matchASCII(s, minFieldLength, maxEventCodeLen, isEventCodeByte)
}

func isValidHost(s string) bool {
	return matchASCII(s, minFieldLength, maxHostLen, isHostByte)
}

func isValidTraceID(s string) bool {
	return matchASCII(s, minFieldLength, maxTraceIDLen, isTraceIDByte)
}

func IsScalarValue(v any) bool {
	if v == nil {
		return false
	}
	switch val := v.(type) {
	case string, bool, float64, float32, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return true
	case jsontext.Value:
		k := val.Kind()
		return (k == '0' || k == '"' || k == 't' || k == 'f') && val.IsValid()
	default:
		return false
	}
}

func ParseUTCTime(s string) (time.Time, error) {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid RFC3339 timestamp %q: %w", s, err)
	}
	_, offset := t.Zone()
	if offset != 0 || (!strings.HasSuffix(s, "Z") && !strings.HasSuffix(s, "+00:00")) {
		return time.Time{}, fmt.Errorf("timestamp %q must be in UTC timezone ('Z' or '+00:00')", s)
	}
	return t.UTC(), nil
}

func parseCanonicalEventUUID(s string) (uuid.UUID, error) {
	if len(s) != uuidStringLen || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return uuid.Nil(), fmt.Errorf("%w: invalid event_id UUID %q: must match canonical 36-character hyphenated UUID format", ErrSchemaValidation, s)
	}
	id, err := uuid.Parse(s)
	if err != nil {
		return uuid.Nil(), fmt.Errorf("%w: invalid event_id UUID %q: %w", ErrSchemaValidation, s, err)
	}
	if !strings.EqualFold(s, id.String()) {
		return uuid.Nil(), fmt.Errorf("%w: invalid event_id UUID %q: must match canonical 36-character hyphenated UUID format", ErrSchemaValidation, s)
	}
	if id == uuid.Nil() {
		return uuid.Nil(), fmt.Errorf("%w: event_id cannot be nil UUID", ErrSchemaValidation)
	}
	return id, nil
}

func validateMessageLength(msg string, maxLen int) error {
	msgRuneLen := utf8.RuneCountInString(msg)
	if msgRuneLen < minFieldLength || msgRuneLen > maxLen {
		return fmt.Errorf("%w: invalid message length (%d): must be between 1 and %d characters", ErrSchemaValidation, msgRuneLen, maxLen)
	}
	return nil
}

func validatePayloadMap(payload map[string]any, maxProps int) error {
	if payload == nil {
		return fmt.Errorf("%w: payload cannot be nil", ErrSchemaValidation)
	}
	if len(payload) > maxProps {
		return fmt.Errorf("%w: payload exceeds maximum properties limit (got %d, max %d)", ErrSchemaValidation, len(payload), maxProps)
	}
	for pk, pv := range payload {
		if !IsScalarValue(pv) {
			return fmt.Errorf("%w: payload property %q has non-scalar value (%T): only string, number, and boolean allowed", ErrSchemaValidation, pk, pv)
		}
	}
	return nil
}

func ParseEventJSON(data []byte) (*Event, error) {
	return ParseEventJSONWithLimits(data, MaxMessageLength, MaxPayloadProperties)
}

func ParseEventJSONWithLimits(data []byte, maxMessageLength, maxPayloadProperties int) (*Event, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, fmt.Errorf("%w: event payload must be a non-null JSON object", ErrSchemaValidation)
	}

	var dto eventJSONDTO
	if err := jsonv2.Unmarshal(trimmed, &dto, jsonv2.RejectUnknownMembers(true), preserveJSONNumbersOpt); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrSchemaValidation, err)
	}

	eventID, err := parseCanonicalEventUUID(dto.EventID)
	if err != nil {
		return nil, err
	}

	ts, err := ParseUTCTime(dto.Timestamp)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrSchemaValidation, err)
	}

	var ingestedAt *time.Time
	if dto.IngestedAt != nil {
		parsedIng, ingErr := ParseUTCTime(*dto.IngestedAt)
		if ingErr != nil {
			return nil, fmt.Errorf("%w: %w", ErrSchemaValidation, ingErr)
		}
		ingestedAt = &parsedIng
	}

	evt := new(Event{
		Timestamp:      ts,
		LogicalIndexID: dto.LogicalIndexID,
		TenantID:       dto.TenantID,
		Service:        dto.Service,
		Severity:       dto.Severity,
		EventCode:      dto.EventCode,
		Message:        dto.Message,
		Host:           dto.Host,
		TraceID:        dto.TraceID,
		EventID:        eventID,
		Payload:        dto.Payload,
		IngestedAt:     ingestedAt,
	})
	if valErr := evt.ValidateWithLimits(maxMessageLength, maxPayloadProperties); valErr != nil {
		return nil, valErr
	}
	return evt, nil
}

func (e *Event) UnmarshalJSON(data []byte) error {
	parsed, err := ParseEventJSON(data)
	if err != nil {
		return err
	}
	*e = *parsed
	return nil
}

func (e *Event) MarshalJSON() ([]byte, error) {
	if e == nil {
		return []byte("null"), nil
	}
	type Alias Event
	aux := new(struct {
		IngestedAt *string `json:"ingested_at,omitempty"`
		EventID    string  `json:"event_id"`
		Timestamp  string  `json:"timestamp"`
		Alias
	}{
		Alias:     Alias(*e),
		EventID:   e.EventID.String(),
		Timestamp: e.Timestamp.UTC().Format(time.RFC3339Nano),
	})
	if e.IngestedAt != nil {
		aux.IngestedAt = new(e.IngestedAt.UTC().Format(time.RFC3339Nano))
	}
	return jsonv2.Marshal(aux)
}

func (e *Event) validateIngestedAt() error {
	if e.IngestedAt != nil {
		if e.IngestedAt.IsZero() {
			return fmt.Errorf("%w: ingested_at cannot be zero", ErrSchemaValidation)
		}
		if _, offset := e.IngestedAt.Zone(); offset != 0 {
			return fmt.Errorf("%w: ingested_at must be in UTC timezone", ErrSchemaValidation)
		}
	}
	return nil
}

func (e *Event) validateCoreFields() error {
	if !isValidIdentifier(e.LogicalIndexID) {
		return fmt.Errorf("%w: invalid logical_index_id %q: must match pattern %s", ErrSchemaValidation, e.LogicalIndexID, identifierPattern)
	}
	if !isValidIdentifier(e.TenantID) {
		return fmt.Errorf("%w: invalid tenant_id %q: must match pattern %s", ErrSchemaValidation, e.TenantID, identifierPattern)
	}
	if !isValidService(e.Service) {
		return fmt.Errorf("%w: invalid service %q: must match pattern %s", ErrSchemaValidation, e.Service, servicePattern)
	}
	if !e.Severity.IsValid() {
		return fmt.Errorf("%w: invalid severity %q: must be one of DEBUG, INFO, WARN, ERROR, CRITICAL", ErrSchemaValidation, e.Severity)
	}
	if !isValidEventCode(e.EventCode) {
		return fmt.Errorf("%w: invalid event_code %q: must match pattern %s", ErrSchemaValidation, e.EventCode, eventCodePattern)
	}
	return nil
}

func (e *Event) Validate() error {
	return e.ValidateWithLimits(MaxMessageLength, MaxPayloadProperties)
}

func (e *Event) ValidateWithLimits(maxMessageLength, maxPayloadProperties int) error {
	if maxMessageLength <= 0 {
		maxMessageLength = MaxMessageLength
	}
	if maxPayloadProperties <= 0 {
		maxPayloadProperties = MaxPayloadProperties
	}
	if e == nil {
		return fmt.Errorf("%w: event cannot be nil", ErrSchemaValidation)
	}
	if e.EventID == uuid.Nil() {
		return fmt.Errorf("%w: event_id cannot be nil UUID", ErrSchemaValidation)
	}
	if e.Timestamp.IsZero() {
		return fmt.Errorf("%w: timestamp cannot be zero", ErrSchemaValidation)
	}
	if _, offset := e.Timestamp.Zone(); offset != 0 {
		return fmt.Errorf("%w: timestamp must be in UTC timezone", ErrSchemaValidation)
	}
	if err := e.validateCoreFields(); err != nil {
		return err
	}
	if err := validateMessageLength(e.Message, maxMessageLength); err != nil {
		return err
	}
	if err := validatePayloadMap(e.Payload, maxPayloadProperties); err != nil {
		return err
	}
	if !isValidHost(e.Host) {
		return fmt.Errorf("%w: invalid host %q", ErrSchemaValidation, e.Host)
	}
	if !isValidTraceID(e.TraceID) {
		return fmt.Errorf("%w: invalid trace_id %q", ErrSchemaValidation, e.TraceID)
	}
	return e.validateIngestedAt()
}
