package domain

import "testing"

func BenchmarkParseEventJSON(b *testing.B) {
	raw := []byte(validTestEventJSON())
	b.ReportAllocs()
	for b.Loop() {
		evt, err := ParseEventJSON(raw)
		if err != nil {
			b.Fatalf("ParseEventJSON failed: %v", err)
		}
		_ = evt
	}
}

func BenchmarkEventValidate(b *testing.B) {
	evt, err := ParseEventJSON([]byte(validTestEventJSON()))
	if err != nil {
		b.Fatalf("ParseEventJSON failed: %v", err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if vErr := evt.Validate(); vErr != nil {
			b.Fatalf("Validate failed: %v", vErr)
		}
	}
}
