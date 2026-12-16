package domain

import (
	"testing"
	"time"
)

func TestLookupTimelineInterval(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		interval TimelineInterval
		wantDur  time.Duration
		wantHR   bool
	}{
		{interval: TimelineInterval1m, wantDur: time.Minute, wantHR: true},
		{interval: TimelineInterval5m, wantDur: 5 * time.Minute, wantHR: true},
		{interval: TimelineInterval15m, wantDur: 15 * time.Minute, wantHR: true},
		{interval: TimelineInterval1h, wantDur: time.Hour, wantHR: false},
		{interval: TimelineInterval1d, wantDur: 24 * time.Hour, wantHR: false},
	}

	for _, tc := range tests {
		spec, ok := LookupTimelineInterval(string(tc.interval))
		if !ok || spec.Duration != tc.wantDur || spec.HighRes != tc.wantHR {
			t.Errorf("LookupTimelineInterval(%q) = (%+v, %v), want (%v, %v, true)", tc.interval, spec, ok, tc.wantDur, tc.wantHR)
		}
	}
	if _, ok := LookupTimelineInterval("10s"); ok {
		t.Errorf("LookupTimelineInterval(\"10s\") = true, want false")
	}
}
