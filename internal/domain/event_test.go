package domain

import "testing"

func TestSeverityEnum(t *testing.T) {
	t.Parallel()

	validSeverities := [...]Severity{
		SeverityDebug,
		SeverityInfo,
		SeverityWarn,
		SeverityError,
		SeverityCritical,
	}
	for _, sev := range validSeverities {
		t.Run("valid_"+string(sev), func(t *testing.T) {
			t.Parallel()
			if !sev.IsValid() {
				t.Errorf("Expected %s to be valid severity", sev)
			}
		})
	}

	invalidSeverities := [...]string{
		"TRACE",
		"FATAL",
		"info",
		"DEBUGGING",
		"",
	}
	for _, badSev := range invalidSeverities {
		t.Run("invalid_"+badSev, func(t *testing.T) {
			t.Parallel()
			if Severity(badSev).IsValid() {
				t.Errorf("Expected %q to be invalid severity", badSev)
			}
		})
	}
}
