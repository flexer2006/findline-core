package domain

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
	"uuid"
)

const (
	testEventUUID      = "018e2c34-5678-7000-8000-000000000001"
	testEventTimestamp = "2000-01-01T00:00:00.100Z"
	testIngestedAt     = "2000-01-01T00:00:00.250Z"
	testLogicalIndex   = "tok_idx_01"
	testTenantID       = "tok_t01"
	testService        = "tok_svc_01"
	testEventCode      = "EVT_X01"
	testMessage        = "synth_msg_01"
	testHost           = "h01.synth.invalid"
	testTraceID        = "tok_tr_01"
)

func validTestEventJSON() string {
	return `{
		"event_id": "` + testEventUUID + `",
		"timestamp": "` + testEventTimestamp + `",
		"logical_index_id": "` + testLogicalIndex + `",
		"tenant_id": "` + testTenantID + `",
		"service": "` + testService + `",
		"severity": "INFO",
		"event_code": "` + testEventCode + `",
		"message": "` + testMessage + `",
		"payload": {
			"k_str": "tok_v01",
			"k_ip": "192.0.2.1",
			"k_num": 1,
			"k_bool": true
		},
		"host": "` + testHost + `",
		"trace_id": "` + testTraceID + `"
	}`
}

func mustMutateTestEventJSON(t *testing.T, field string, val any) []byte {
	t.Helper()
	var rawMap map[string]any
	if err := jsonv2.Unmarshal([]byte(validTestEventJSON()), &rawMap); err != nil {
		t.Fatalf("Unmarshal base valid JSON failed: %v", err)
	}
	rawMap[field] = val
	out, err := jsonv2.Marshal(rawMap)
	if err != nil {
		t.Fatalf("Marshal mutated JSON failed: %v", err)
	}
	return out
}

func assertSchemaValidationErr(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("expected schema validation error, got nil")
	}
	if !errors.Is(err, ErrSchemaValidation) {
		t.Errorf("error must wrap ErrSchemaValidation, got: %v", err)
	}
	if _, ok := errors.AsType[*Error](err); !ok {
		t.Errorf("errors.AsType[*Error](err) must succeed, got: %T (%v)", err, err)
	}
	if strings.Contains(err.Error(), "%!w(") {
		t.Errorf("error message contains malformed format directive: %q", err.Error())
	}
	if strings.Count(err.Error(), string(CodeSchemaValidation)) != 1 {
		t.Errorf("error message must contain %s exactly once, got: %q", CodeSchemaValidation, err.Error())
	}
}

func TestValidEventParsingAndRoundtrip(t *testing.T) {
	t.Parallel()
	evt, err := ParseEventJSON([]byte(validTestEventJSON()))
	if err != nil {
		t.Fatalf("ParseEventJSON failed on valid event: %v", err)
	}
	if evt.EventID.String() != testEventUUID {
		t.Errorf("EventID = %s, want %s", evt.EventID, testEventUUID)
	}
	if evt.LogicalIndexID != testLogicalIndex || evt.TenantID != testTenantID || evt.Service != testService {
		t.Errorf("routing mismatch: %+v", evt)
	}
	if evt.Severity != SeverityInfo || evt.EventCode != testEventCode || evt.Message != testMessage {
		t.Errorf("content mismatch: %+v", evt)
	}
	if len(evt.Payload) != 4 || evt.Host != testHost || evt.TraceID != testTraceID {
		t.Errorf("metadata mismatch: %+v", evt)
	}
	if vErr := evt.Validate(); vErr != nil {
		t.Fatalf("evt.Validate() failed: %v", vErr)
	}

	marshaled, mErr := jsonv2.Marshal(evt)
	if mErr != nil {
		t.Fatalf("jsonv2.Marshal(evt) failed: %v", mErr)
	}
	var roundtrip Event
	if uErr := jsonv2.Unmarshal(marshaled, &roundtrip); uErr != nil {
		t.Fatalf("jsonv2.Unmarshal(marshaled) failed: %v", uErr)
	}
	if roundtrip.EventID != evt.EventID || roundtrip.LogicalIndexID != evt.LogicalIndexID {
		t.Errorf("Roundtrip mismatch: got %+v, want %+v", roundtrip, evt)
	}
}

func TestEventWithOptionalIngestedAt(t *testing.T) {
	t.Parallel()
	tests := [...]struct {
		ingestedAt          any
		name                string
		wantErr, wantNilIng bool
	}{
		{name: "valid UTC ingested_at", ingestedAt: testIngestedAt, wantErr: false, wantNilIng: false},
		{name: "null ingested_at", ingestedAt: nil, wantErr: false, wantNilIng: true},
		{name: "non-UTC ingested_at rejected", ingestedAt: "2000-01-01T02:00:00.250+02:00", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			raw := mustMutateTestEventJSON(t, "ingested_at", tc.ingestedAt)
			evt, err := ParseEventJSON(raw)
			if tc.wantErr {
				assertSchemaValidationErr(t, err)
				return
			}
			if err != nil {
				t.Fatalf("ParseEventJSON failed: %v", err)
			}
			if tc.wantNilIng && evt.IngestedAt != nil {
				t.Fatalf("IngestedAt = %v, want nil", evt.IngestedAt)
			}
			if !tc.wantNilIng && evt.IngestedAt == nil {
				t.Fatalf("IngestedAt is nil, expected valid time")
			}
		})
	}
}

func TestMissingRequiredFields(t *testing.T) {
	t.Parallel()
	requiredFields := [...]string{
		"event_id",
		"timestamp",
		"logical_index_id",
		"tenant_id",
		"service",
		"severity",
		"event_code",
		"message",
		"payload",
		"host",
		"trace_id",
	}

	for _, field := range requiredFields {
		t.Run("missing_"+field, func(t *testing.T) {
			t.Parallel()
			var rawMap map[string]any
			if err := jsonv2.Unmarshal([]byte(validTestEventJSON()), &rawMap); err != nil {
				t.Fatalf("Unmarshal base valid JSON failed: %v", err)
			}
			delete(rawMap, field)
			corrupted, err := jsonv2.Marshal(rawMap)
			if err != nil {
				t.Fatalf("Marshal corrupted map failed: %v", err)
			}

			_, err = ParseEventJSON(corrupted)
			assertSchemaValidationErr(t, err)
		})
	}
}

func TestUndeclaredPropertiesRejected(t *testing.T) {
	t.Parallel()
	corrupted := mustMutateTestEventJSON(t, "tok_extra_field", "tok_extra_val")

	_, err := ParseEventJSON(corrupted)
	assertSchemaValidationErr(t, err)
	if !strings.Contains(err.Error(), "tok_extra_field") {
		t.Errorf("Error message must cite undeclared property name: %v", err)
	}
}

func TestInvalidUUID(t *testing.T) {
	t.Parallel()
	invalidUUIDs := [...]string{
		"tok_not_uuid",
		"00000000-0000-0000-0000-000000000000",
		"12345",
		"",
		"{" + testEventUUID + "}",
		"urn:uuid:" + testEventUUID,
		"018e2c34567870008000000000000001",
		"018e2c34-5678-7000-8000-00000000000g",
		testEventUUID + "-extra",
	}

	for _, badUUID := range invalidUUIDs {
		t.Run("uuid_"+badUUID, func(t *testing.T) {
			t.Parallel()
			corrupted := mustMutateTestEventJSON(t, "event_id", badUUID)
			_, err := ParseEventJSON(corrupted)
			assertSchemaValidationErr(t, err)
		})
	}
}

func TestNonUTCTimestampsRejected(t *testing.T) {
	t.Parallel()
	nonUTCTimes := [...]string{
		"2000-01-01T00:00:00+03:00",
		"2000-01-01T00:00:00-05:00",
		"2000-01-01T00:00:00+02:00",
		"2000-01-01T00:00:00-00:00",
		"2000-01-01T00:00:00z",
		"tok_bad_date",
		"2000-01-01",
	}

	for _, badTime := range nonUTCTimes {
		t.Run("timestamp_"+badTime, func(t *testing.T) {
			t.Parallel()
			corrupted := mustMutateTestEventJSON(t, "timestamp", badTime)
			_, err := ParseEventJSON(corrupted)
			assertSchemaValidationErr(t, err)
		})
	}
}

func TestPatternConstraints(t *testing.T) {
	t.Parallel()
	tests := [...]struct {
		field, val string
		wantErr    bool
	}{
		{"logical_index_id", "ab", true},
		{"logical_index_id", "abc", false},
		{"logical_index_id", strings.Repeat("a", MaxIdentifierLength), false},
		{"logical_index_id", "TOK_UPPER", true},
		{"logical_index_id", "tok.dot", true},
		{"logical_index_id", strings.Repeat("a", MaxIdentifierLength+1), true},
		{"logical_index_id", "tok space", true},

		{"tenant_id", "t1", true},
		{"tenant_id", "t_3", false},
		{"tenant_id", strings.Repeat("t", MaxIdentifierLength), false},
		{"tenant_id", "TOK_CAPS", true},
		{"tenant_id", "tok/slash", true},
		{"tenant_id", strings.Repeat("t", MaxIdentifierLength+1), true},

		{"service", "", true},
		{"service", "s", false},
		{"service", strings.Repeat("s", maxServiceLen), false},
		{"service", "Tok_Upper", true},
		{"service", strings.Repeat("s", maxServiceLen+1), true},

		{"event_code", "tok_lower", true},
		{"event_code", "", true},
		{"event_code", "E", false},
		{"event_code", strings.Repeat("E", maxEventCodeLen), false},
		{"event_code", strings.Repeat("E", maxEventCodeLen+1), true},

		{"host", "", true},
		{"host", "h", false},
		{"host", strings.Repeat("h", maxHostLen), false},
		{"host", "tok_underscore", true},
		{"host", strings.Repeat("h", maxHostLen+1), true},

		{"trace_id", "", true},
		{"trace_id", "x", false},
		{"trace_id", strings.Repeat("x", maxTraceIDLen), false},
		{"trace_id", "tok.dot", true},
		{"trace_id", strings.Repeat("x", maxTraceIDLen+1), true},
	}

	for _, tt := range tests {
		t.Run(tt.field+"_"+tt.val, func(t *testing.T) {
			t.Parallel()
			mutated := mustMutateTestEventJSON(t, tt.field, tt.val)
			_, err := ParseEventJSON(mutated)
			if tt.wantErr {
				assertSchemaValidationErr(t, err)
			} else if err != nil {
				t.Errorf("unexpected error for %s=%q: %v", tt.field, tt.val, err)
			}
		})
	}
}

func TestParseEventJSON_InvalidSeverityRejected(t *testing.T) {
	t.Parallel()
	for _, badSev := range [...]string{"TRACE", "FATAL", "info", "DEBUGGING", ""} {
		t.Run("invalid_"+badSev, func(t *testing.T) {
			t.Parallel()
			corrupted := mustMutateTestEventJSON(t, "severity", badSev)
			_, err := ParseEventJSON(corrupted)
			assertSchemaValidationErr(t, err)
		})
	}
}

func TestMessageLengthConstraints(t *testing.T) {
	t.Parallel()
	tests := [...]struct {
		name, msg string
		wantErr   bool
	}{
		{name: "empty message", msg: "", wantErr: true},
		{name: "oversized Latin chars", msg: strings.Repeat("A", MaxMessageLength+1), wantErr: true},
		{name: "valid 8192 Cyrillic runes", msg: strings.Repeat("Б", MaxMessageLength), wantErr: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b := mustMutateTestEventJSON(t, "message", tc.msg)
			_, err := ParseEventJSON(b)
			if tc.wantErr {
				assertSchemaValidationErr(t, err)
			} else if err != nil {
				t.Errorf("%s: unexpected error: %v", tc.name, err)
			}
		})
	}
}

func TestPayloadConstraints(t *testing.T) {
	t.Parallel()
	bigPayload := make(map[string]any, MaxPayloadProperties+1)
	for i := range MaxPayloadProperties + 1 {
		bigPayload[fmt.Sprintf("k_%d", i)] = "v"
	}
	validPayload := make(map[string]any, MaxPayloadProperties)
	for i := range MaxPayloadProperties {
		validPayload[fmt.Sprintf("k_%d", i)] = i
	}

	tests := [...]struct {
		payload map[string]any
		name    string
		wantErr bool
	}{
		{name: "nested object in payload", payload: map[string]any{"k_nest": map[string]any{"k": true}}, wantErr: true},
		{name: "array in payload", payload: map[string]any{"k_arr": []string{"v1", "v2"}}, wantErr: true},
		{name: "null value in payload", payload: map[string]any{"k_null": nil}, wantErr: true},
		{name: "payload exceeds max properties", payload: bigPayload, wantErr: true},
		{name: "valid payload with max scalar properties", payload: validPayload, wantErr: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b := mustMutateTestEventJSON(t, "payload", tc.payload)
			_, err := ParseEventJSON(b)
			if tc.wantErr {
				assertSchemaValidationErr(t, err)
			} else if err != nil {
				t.Errorf("%s: unexpected error: %v", tc.name, err)
			}
		})
	}
}

func TestParseEventJSONWithLimits(t *testing.T) {
	t.Parallel()
	b := mustMutateTestEventJSON(t, "message", strings.Repeat("x", 20))
	_, err := ParseEventJSONWithLimits(b, 10, MaxPayloadProperties)
	assertSchemaValidationErr(t, err)
	_, err = ParseEventJSONWithLimits([]byte(validTestEventJSON()), MaxMessageLength, 2)
	assertSchemaValidationErr(t, err)
}

func TestParseEventJSON_FastAndEscapedEdgeCases(t *testing.T) {
	t.Parallel()

	t.Run("empty payload returns non-nil empty map", func(t *testing.T) {
		t.Parallel()
		b := mustMutateTestEventJSON(t, "payload", map[string]any{})
		evt, err := ParseEventJSON(b)
		if err != nil {
			t.Fatalf("ParseEventJSON failed: %v", err)
		}
		if evt.Payload == nil || len(evt.Payload) != 0 {
			t.Errorf("Payload = %#v, want non-nil empty map", evt.Payload)
		}
	})

	t.Run("escaped message and payload values decode cleanly", func(t *testing.T) {
		t.Parallel()
		raw := []byte(`{
			"event_id": "018E2C34-5678-7000-8000-000000000001",
			"timestamp": "2000-02-29T23:59:59.123456789+00:00",
			"logical_index_id": "tok_idx_01",
			"tenant_id": "tok_t01",
			"service": "tok_svc_01",
			"severity": "WARN",
			"event_code": "EVT_X01",
			"message": "line1\n\"quoted\"\t\u0411",
			"payload": {"k\n1": "v\"1", "k_num": 42, "k_bool": false},
			"host": "h01.synth.invalid",
			"trace_id": "tok_tr_01"
		}`)
		evt, err := ParseEventJSON(raw)
		if err != nil {
			t.Fatalf("ParseEventJSON failed: %v", err)
		}
		if evt.Message != "line1\n\"quoted\"\tБ" {
			t.Errorf("Message = %q, want unescaped text", evt.Message)
		}
		if evt.Payload["k\n1"] != "v\"1" || evt.Payload["k_bool"] != false {
			t.Errorf("unexpected Payload: %#v", evt.Payload)
		}
		if evt.Timestamp.Nanosecond() != 123456789 || evt.Timestamp.Day() != 29 {
			t.Errorf("unexpected leap timestamp: %v", evt.Timestamp)
		}
	})

	t.Run("duplicate payload key rejected", func(t *testing.T) {
		t.Parallel()
		raw := []byte(`{
			"event_id": "` + testEventUUID + `",
			"timestamp": "` + testEventTimestamp + `",
			"logical_index_id": "` + testLogicalIndex + `",
			"tenant_id": "` + testTenantID + `",
			"service": "` + testService + `",
			"severity": "INFO",
			"event_code": "` + testEventCode + `",
			"message": "` + testMessage + `",
			"payload": {"k1": "a", "k1": "b"},
			"host": "` + testHost + `",
			"trace_id": "` + testTraceID + `"
		}`)
		_, err := ParseEventJSON(raw)
		assertSchemaValidationErr(t, err)
	})

	t.Run("non-leap feb 29 rejected", func(t *testing.T) {
		t.Parallel()
		b := mustMutateTestEventJSON(t, "timestamp", "2001-02-29T00:00:00Z")
		_, err := ParseEventJSON(b)
		assertSchemaValidationErr(t, err)
	})

	t.Run("fast RFC3339Nano UTC date and frac boundaries", func(t *testing.T) {
		t.Parallel()
		cases := [...]struct {
			ts       string
			wantErr  bool
			wantNano int
		}{
			{ts: "2000-02-29T00:00:00Z", wantErr: false},
			{ts: "2024-02-29T00:00:00Z", wantErr: false},
			{ts: "1900-02-29T00:00:00Z", wantErr: true},
			{ts: "2001-02-29T00:00:00Z", wantErr: true},
			{ts: "2024-04-30T00:00:00Z", wantErr: false},
			{ts: "2024-04-31T00:00:00Z", wantErr: true},
			{ts: "2024-01-01T24:00:00Z", wantErr: true},
			{ts: "2024-13-01T00:00:00Z", wantErr: true},
			{ts: "202a-01-01T00:00:00Z", wantErr: true},
			{ts: "2024-01-01T00:00:00.Z", wantErr: true},
			{ts: "2024-01-01T00:00:00.5Z", wantErr: false, wantNano: 500_000_000},
			{ts: "2024-01-01T00:00:00.123456789Z", wantErr: false, wantNano: 123_456_789},
			{ts: "2024-01-01T00:00:00.1234567890Z", wantErr: false, wantNano: 123_456_789},
			{ts: "2024-01-01T00:00:00.12aZ", wantErr: true},
		}
		for _, tc := range cases {
			b := mustMutateTestEventJSON(t, "timestamp", tc.ts)
			evt, err := ParseEventJSON(b)
			if tc.wantErr {
				if err == nil {
					t.Errorf("timestamp %q expected schema validation error, got nil", tc.ts)
					continue
				}
				assertSchemaValidationErr(t, err)
				continue
			}
			if err != nil {
				t.Errorf("timestamp %q unexpected error: %v", tc.ts, err)
				continue
			}
			if evt.Timestamp.Nanosecond() != tc.wantNano {
				t.Errorf("timestamp %q nsec = %d, want %d", tc.ts, evt.Timestamp.Nanosecond(), tc.wantNano)
			}
		}
	})

	t.Run("payload null, non-object, and malformed JSON surface accurate errors", func(t *testing.T) {
		t.Parallel()
		for _, tc := range [...]struct {
			name, payloadFrag string
			forbidSubstr      string
		}{
			{name: "null payload", payloadFrag: `null`},
			{name: "number payload", payloadFrag: `123`},
			{name: "array payload", payloadFrag: `[]`},
			{name: "truncated payload value", payloadFrag: `{"a":`, forbidSubstr: "non-scalar value"},
			{name: "invalid token payload", payloadFrag: `undefined`, forbidSubstr: "payload must be a JSON object"},
			{name: "invalid token payload property", payloadFrag: `{"a":undefined}`, forbidSubstr: "non-scalar value"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				raw := []byte(`{
					"event_id": "` + testEventUUID + `",
					"timestamp": "` + testEventTimestamp + `",
					"logical_index_id": "` + testLogicalIndex + `",
					"tenant_id": "` + testTenantID + `",
					"service": "` + testService + `",
					"severity": "INFO",
					"event_code": "` + testEventCode + `",
					"message": "` + testMessage + `",
					"payload": ` + tc.payloadFrag + `,
					"host": "` + testHost + `",
					"trace_id": "` + testTraceID + `"
				}`)
				_, err := ParseEventJSON(raw)
				assertSchemaValidationErr(t, err)
				if tc.forbidSubstr != "" && strings.Contains(err.Error(), tc.forbidSubstr) {
					t.Errorf("%s error masked syntax failure with %q: %v", tc.name, tc.forbidSubstr, err)
				}
			})
		}
	})

	t.Run("duplicate event root field rejected", func(t *testing.T) {
		t.Parallel()
		raw := []byte(`{
			"event_id": "` + testEventUUID + `",
			"timestamp": "` + testEventTimestamp + `",
			"logical_index_id": "` + testLogicalIndex + `",
			"tenant_id": "` + testTenantID + `",
			"service": "` + testService + `",
			"severity": "INFO",
			"event_code": "` + testEventCode + `",
			"message": "first",
			"message": "second",
			"payload": {},
			"host": "` + testHost + `",
			"trace_id": "` + testTraceID + `"
		}`)
		_, err := ParseEventJSON(raw)
		assertSchemaValidationErr(t, err)
	})

	t.Run("numeric precision preserved as jsontext.Value in payload", func(t *testing.T) {
		t.Parallel()
		raw := []byte(`{
			"event_id": "` + testEventUUID + `",
			"timestamp": "` + testEventTimestamp + `",
			"logical_index_id": "` + testLogicalIndex + `",
			"tenant_id": "` + testTenantID + `",
			"service": "` + testService + `",
			"severity": "INFO",
			"event_code": "` + testEventCode + `",
			"message": "` + testMessage + `",
			"payload": {"big_int": 9007199254740993, "pi": 3.141592653589793},
			"host": "` + testHost + `",
			"trace_id": "` + testTraceID + `"
		}`)
		evt, err := ParseEventJSON(raw)
		if err != nil {
			t.Fatalf("ParseEventJSON failed: %v", err)
		}
		bigInt, ok := evt.Payload["big_int"].(jsontext.Value)
		if !ok || bigInt.String() != "9007199254740993" {
			t.Errorf("big_int = %T(%v), want jsontext.Value(9007199254740993)", evt.Payload["big_int"], evt.Payload["big_int"])
		}
	})
}

func TestEventValidation_AllBranches(t *testing.T) {
	t.Parallel()
	baseTime := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	validEvt := func() *Event {
		return new(Event{
			EventID:        uuid.New(),
			Timestamp:      baseTime,
			LogicalIndexID: testLogicalIndex,
			TenantID:       testTenantID,
			Service:        testService,
			Severity:       SeverityInfo,
			EventCode:      testEventCode,
			Message:        testMessage,
			Payload:        map[string]any{"k": "v"},
			Host:           testHost,
			TraceID:        testTraceID,
		})
	}

	nonUTCLoc := time.FixedZone("TOK_PLUS2", 2*3600)
	tNonUTC := baseTime.In(nonUTCLoc)
	zeroT := time.Time{}

	bigPayload := make(map[string]any, MaxPayloadProperties+1)
	for i := range MaxPayloadProperties + 1 {
		bigPayload[fmt.Sprintf("k%d", i)] = "v"
	}

	tests := [...]struct {
		evt      *Event
		modifyFn func(e *Event)
		name     string
		wantErr  bool
	}{
		{name: "nil Event", evt: nil, wantErr: true},
		{name: "valid Event", evt: validEvt(), wantErr: false},
		{name: "nil EventID", evt: validEvt(), modifyFn: func(e *Event) { e.EventID = uuid.Nil() }, wantErr: true},
		{name: "zero Timestamp", evt: validEvt(), modifyFn: func(e *Event) { e.Timestamp = time.Time{} }, wantErr: true},
		{name: "non-UTC Timestamp", evt: validEvt(), modifyFn: func(e *Event) { e.Timestamp = tNonUTC }, wantErr: true},
		{name: "short LogicalIndexID", evt: validEvt(), modifyFn: func(e *Event) { e.LogicalIndexID = "a" }, wantErr: true},
		{name: "short TenantID", evt: validEvt(), modifyFn: func(e *Event) { e.TenantID = "a" }, wantErr: true},
		{name: "invalid Service caps", evt: validEvt(), modifyFn: func(e *Event) { e.Service = "Tok_Upper" }, wantErr: true},
		{name: "invalid Severity", evt: validEvt(), modifyFn: func(e *Event) { e.Severity = "BAD_SEV" }, wantErr: true},
		{name: "lowercase EventCode", evt: validEvt(), modifyFn: func(e *Event) { e.EventCode = "tok_lower" }, wantErr: true},
		{name: "empty Message", evt: validEvt(), modifyFn: func(e *Event) { e.Message = "" }, wantErr: true},
		{name: "oversized Message", evt: validEvt(), modifyFn: func(e *Event) { e.Message = strings.Repeat("a", MaxMessageLength+1) }, wantErr: true},
		{name: "nil Payload", evt: validEvt(), modifyFn: func(e *Event) { e.Payload = nil }, wantErr: true},
		{name: "oversized Payload", evt: validEvt(), modifyFn: func(e *Event) { e.Payload = bigPayload }, wantErr: true},
		{name: "non-scalar Payload", evt: validEvt(), modifyFn: func(e *Event) {
			e.Payload = map[string]any{"k": []string{"v1", "v2"}}
		}, wantErr: true},
		{name: "invalid Host", evt: validEvt(), modifyFn: func(e *Event) { e.Host = "bad host" }, wantErr: true},
		{name: "invalid TraceID", evt: validEvt(), modifyFn: func(e *Event) { e.TraceID = "bad trace" }, wantErr: true},
		{name: "invalid IngestedAt non-UTC", evt: validEvt(), modifyFn: func(e *Event) { e.IngestedAt = new(tNonUTC) }, wantErr: true},
		{name: "invalid IngestedAt zero", evt: validEvt(), modifyFn: func(e *Event) { e.IngestedAt = new(zeroT) }, wantErr: true},
		{name: "valid IngestedAt UTC", evt: validEvt(), modifyFn: func(e *Event) { e.IngestedAt = new(baseTime) }, wantErr: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := tc.evt
			if tc.modifyFn != nil && e != nil {
				tc.modifyFn(e)
			}
			vErr := e.Validate()
			if (vErr != nil) != tc.wantErr {
				t.Errorf("%s: err=%v, wantErr=%v", tc.name, vErr, tc.wantErr)
			}
			if tc.wantErr {
				assertSchemaValidationErr(t, vErr)
			}
		})
	}

	t.Run("MarshalJSON with IngestedAt", func(t *testing.T) {
		t.Parallel()
		e := validEvt()
		e.IngestedAt = new(baseTime)
		mBytes, mErr := e.MarshalJSON()
		if mErr != nil {
			t.Errorf("MarshalJSON failed: %v", mErr)
		}
		if !strings.Contains(string(mBytes), "ingested_at") {
			t.Errorf("expected ingested_at in marshaled JSON")
		}
	})
}
