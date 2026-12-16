package domain

import "time"

type TimelineInterval string

const (
	MaxMessageLength     = 8192
	MaxPayloadProperties = 50
	EventIndexPrefix     = "findline-events-"
	EventIndexPattern    = "findline-events-*"
	EventSchemaVersion   = "1.0.0"

	TimelineInterval1m  TimelineInterval = "1m"
	TimelineInterval5m  TimelineInterval = "5m"
	TimelineInterval15m TimelineInterval = "15m"
	TimelineInterval1h  TimelineInterval = "1h"
	TimelineInterval1d  TimelineInterval = "1d"

	timelineDuration1m  = time.Minute
	timelineDuration5m  = 5 * time.Minute
	timelineDuration15m = 15 * time.Minute
	timelineDuration1h  = time.Hour
	timelineDuration1d  = 24 * time.Hour
)

type TimelineIntervalSpec struct {
	Duration time.Duration
	HighRes  bool
}

var timelineIntervalSpecs = map[TimelineInterval]TimelineIntervalSpec{
	TimelineInterval1m:  {Duration: timelineDuration1m, HighRes: true},
	TimelineInterval5m:  {Duration: timelineDuration5m, HighRes: true},
	TimelineInterval15m: {Duration: timelineDuration15m, HighRes: true},
	TimelineInterval1h:  {Duration: timelineDuration1h, HighRes: false},
	TimelineInterval1d:  {Duration: timelineDuration1d, HighRes: false},
}

func LookupTimelineInterval(s string) (TimelineIntervalSpec, bool) {
	spec, ok := timelineIntervalSpecs[TimelineInterval(s)]
	return spec, ok
}
