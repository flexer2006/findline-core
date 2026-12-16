package domain

import (
	jsonv2 "encoding/json/v2"
	"strings"
	"testing"
)

func FuzzParseEventJSON(f *testing.F) {
	seeds := [...]struct {
		name string
		data []byte
	}{
		{name: "valid_standard", data: []byte(validTestEventJSON())},
		{name: "empty_json", data: []byte(`{}`)},
		{name: "null_event_id", data: []byte(`{"event_id": null}`)},
		{name: "long_message", data: []byte(`{"message": "` + strings.Repeat("A", MaxMessageLength+200) + `"}`)},
		{
			name: "full_fields_utf8",
			data: []byte(`{
		"event_id": "018e2c34-5678-7000-8000-000000000001",
		"timestamp": "2000-01-01T00:00:00.123456789Z",
		"logical_index_id": "tok_idx_01",
		"tenant_id": "tok_t01",
		"service": "tok_svc_01",
		"severity": "INFO",
		"event_code": "EVT_X01",
		"message": "synth_utf8_БВГ",
		"payload": {"k1": "192.0.2.1", "k2": 1, "k3": true},
		"host": "h01.synth.invalid",
		"trace_id": "tok_tr_01"
	}`),
		},
		{name: "json_array", data: []byte(`[1, 2, 3]`)},
		{name: "plain_string", data: []byte(`"tok_plain"`)},
		{name: "binary_junk", data: []byte{0xff, 0xfe, 0xfd, 0x00, 0x01}},
	}
	for _, tc := range seeds {
		f.Add(tc.data)
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		evt, err := ParseEventJSON(data)
		if err == nil {
			if evt == nil {
				t.Fatalf("ParseEventJSON returned nil event and nil error")
			}
			if valErr := evt.Validate(); valErr != nil {
				t.Fatalf("ParseEventJSON returned event that failed Validate(): %v", valErr)
			}
			marshaled, mErr := jsonv2.Marshal(evt)
			if mErr != nil {
				t.Fatalf("Failed to marshal validated event: %v", mErr)
			}
			if len(marshaled) == 0 {
				t.Fatalf("Marshaled event is empty")
			}
		}
	})
}
