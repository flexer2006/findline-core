package platform

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func TestLogger_ProductionJSON(t *testing.T) {
	t.Parallel()

	var sink bytes.Buffer
	logger, err := NewLoggerWithOptions(LogOptions{
		Writer:    &sink,
		Level:     "info",
		AddSource: true,
	})
	if err != nil {
		t.Fatalf("NewLoggerWithOptions failed: %v", err)
	}
	if logger.Level() != zapcore.InfoLevel {
		t.Fatalf("logger.Level() = %v, want %v", logger.Level(), zapcore.InfoLevel)
	}

	logger.Info("synth_msg_01",
		zap.String("service", "tok_svc_01"),
		zap.Int("code", 200),
	)

	out := sink.String()
	var parsed map[string]any
	if uErr := jsonv2.Unmarshal([]byte(strings.TrimSpace(out)), &parsed); uErr != nil {
		t.Fatalf("Failed to parse log output as JSON: %v", uErr)
	}

	if parsed["msg"] != "synth_msg_01" {
		t.Errorf("Expected msg 'synth_msg_01', got %v", parsed["msg"])
	}
	ts, ok := parsed["@timestamp"].(string)
	if !ok || ts == "" {
		t.Fatalf("Expected string @timestamp field in output, got %T", parsed["@timestamp"])
	}
	if !strings.HasSuffix(ts, "Z") {
		t.Errorf("Expected UTC @timestamp ending with Z, got %q", ts)
	}
	if _, pErr := time.Parse(time.RFC3339Nano, ts); pErr != nil {
		t.Errorf("Expected RFC3339Nano @timestamp, got %q: %v", ts, pErr)
	}
	if parsed["service"] != "tok_svc_01" {
		t.Errorf("Expected service 'tok_svc_01', got %v", parsed["service"])
	}
	if parsed["level"] != "info" {
		t.Errorf("Expected level 'info', got %v", parsed["level"])
	}
	if parsed["caller"] == nil || parsed["caller"] == "" {
		t.Errorf("Expected caller field in output, got %v", parsed["caller"])
	}

	t.Run("error level includes stacktrace", func(t *testing.T) {
		t.Parallel()
		var errSink bytes.Buffer
		errLog, eErr := NewLoggerWithOptions(LogOptions{
			Writer:    &errSink,
			Level:     "info",
			AddSource: true,
		})
		if eErr != nil {
			t.Fatalf("NewLoggerWithOptions failed: %v", eErr)
		}
		errLog.Error("synth_err_01", zap.String("op", "tok_op_01"))

		var errParsed map[string]any
		if uErr := jsonv2.Unmarshal([]byte(strings.TrimSpace(errSink.String())), &errParsed); uErr != nil {
			t.Fatalf("parse error log JSON: %v", uErr)
		}
		if errParsed["stacktrace"] == nil || errParsed["stacktrace"] == "" {
			t.Fatalf("expected stacktrace on ErrorLevel log, got %v", errParsed)
		}
	})
}

func TestLogger_Redaction(t *testing.T) {
	t.Parallel()

	var sink bytes.Buffer
	logger, err := NewLoggerWithOptions(LogOptions{
		Writer:    &sink,
		Level:     "info",
		AddSource: true,
	})
	if err != nil {
		t.Fatalf("NewLoggerWithOptions failed: %v", err)
	}

	childLogger := logger.With(zap.String("subject_token", "tok_secret_01"))
	childLogger.Info("synth_msg_02",
		zap.String("tenant_id", "tok_t01"),
		zap.String("event_id", "tok_evt_01"),
		zap.String("Authorization", "tok_auth_01"),
		zap.String("X-Api_Key", "tok_key_01"),
		zap.String("password", "tok_pass_01"),
		zap.String("pg_dsn", "postgres://tok_u01:tok_p01@h01.synth.invalid:5432/tok_db01"),
		zap.String("raw_payload", `{"k": "tok_v"}`),
		zap.Dict("credentials", zap.String("client_id", "tok_cid_01")),
	)

	out := sink.String()
	var parsed map[string]any
	if uErr := jsonv2.Unmarshal([]byte(strings.TrimSpace(out)), &parsed); uErr != nil {
		t.Fatalf("Failed to parse log JSON: %v, raw output: %s", uErr, out)
	}

	fieldChecks := [...]struct {
		name, field, wantValue string
	}{
		{name: "tenant_id preserved", field: "tenant_id", wantValue: "tok_t01"},
		{name: "event_id preserved", field: "event_id", wantValue: "tok_evt_01"},
		{name: "Authorization redacted", field: "Authorization", wantValue: RedactedValue},
		{name: "X-Api_Key redacted", field: "X-Api_Key", wantValue: RedactedValue},
		{name: "password redacted", field: "password", wantValue: RedactedValue},
		{name: "pg_dsn redacted", field: "pg_dsn", wantValue: RedactedValue},
		{name: "raw_payload redacted", field: "raw_payload", wantValue: RedactedValue},
		{name: "subject_token redacted", field: "subject_token", wantValue: RedactedValue},
		{name: "credentials dict redacted", field: "credentials", wantValue: RedactedValue},
	}

	for _, tc := range fieldChecks {
		if parsed[tc.field] != tc.wantValue {
			t.Errorf("%s: got %v, want %q", tc.field, parsed[tc.field], tc.wantValue)
		}
	}

	if isSensitiveKey("id") || isSensitiveKey("k") || isSensitiveKey("") {
		t.Errorf("short non-sensitive keys must not be flagged sensitive")
	}
	if !isSensitiveKey("DSN") || !isSensitiveKey("My_SECRET") {
		t.Errorf("case-insensitive sensitive keys must be flagged sensitive")
	}

	t.Run("sensitive namespace redacts inner fields", func(t *testing.T) {
		t.Parallel()
		var nsSink bytes.Buffer
		nsLog, nsErr := NewLoggerWithOptions(LogOptions{
			Writer:    &nsSink,
			Level:     "info",
			AddSource: true,
		})
		if nsErr != nil {
			t.Fatalf("NewLoggerWithOptions failed: %v", nsErr)
		}
		nsLog.With(zap.Namespace("payload")).Info("synth_msg_03", zap.String("k_inner", "tok_val_01"))

		var nsParsed map[string]any
		if uErr := jsonv2.Unmarshal([]byte(strings.TrimSpace(nsSink.String())), &nsParsed); uErr != nil {
			t.Fatalf("parse namespace log JSON: %v", uErr)
		}
		payloadGrp, ok := nsParsed["payload"].(map[string]any)
		if !ok || payloadGrp["k_inner"] != RedactedValue {
			t.Errorf("nested payload namespace not redacted: %v", nsParsed["payload"])
		}
	})
}

func TestLogger_ContextPropagationAndOptions(t *testing.T) {
	t.Parallel()

	t.Run("propagates request_id and subject_id via zap.Any ctx", func(t *testing.T) {
		t.Parallel()
		var sink bytes.Buffer
		logger, err := NewLoggerWithOptions(LogOptions{
			Writer:    &sink,
			Level:     "DEBUG",
			AddSource: false,
		})
		if err != nil {
			t.Fatalf("NewLoggerWithOptions failed: %v", err)
		}

		ctx := ContextWithRequestID(t.Context(), "tok_req_01")
		ctx = ContextWithSubjectID(ctx, "tok_s01")
		logger.Debug("synth_msg_04", zap.Any("ctx", ctx))

		var parsed map[string]any
		if uErr := jsonv2.Unmarshal([]byte(strings.TrimSpace(sink.String())), &parsed); uErr != nil {
			t.Fatalf("parse log JSON: %v", uErr)
		}
		if parsed["request_id"] != "tok_req_01" {
			t.Errorf("request_id = %v, want tok_req_01", parsed["request_id"])
		}
		if parsed["subject_id"] != "tok_s01" {
			t.Errorf("subject_id = %v, want tok_s01", parsed["subject_id"])
		}
		if parsed["level"] != "debug" {
			t.Errorf("level = %v, want debug", parsed["level"])
		}
		if _, hasCtx := parsed["ctx"]; hasCtx {
			t.Errorf("expected raw ctx field to be omitted, got %v", parsed["ctx"])
		}
		if _, hasCaller := parsed["caller"]; hasCaller {
			t.Errorf("expected no caller when AddSource=false, got %v", parsed["caller"])
		}
	})

	t.Run("propagates request_id and subject_id via WithContext and supports Console option", func(t *testing.T) {
		t.Parallel()
		var sink bytes.Buffer
		logger, err := NewLoggerWithOptions(LogOptions{
			Writer:    &sink,
			Level:     "info",
			AddSource: false,
			Console:   true,
		})
		if err != nil {
			t.Fatalf("NewLoggerWithOptions failed: %v", err)
		}

		ctx := ContextWithRequestID(t.Context(), "tok_req_02")
		ctx = ContextWithSubjectID(ctx, "tok_s02")
		WithContext(ctx, logger).Info("synth_msg_05")

		out := sink.String()
		if !strings.Contains(out, "synth_msg_05") || !strings.Contains(out, "tok_req_02") || !strings.Contains(out, "tok_s02") {
			t.Errorf("unexpected console log output: %q", out)
		}
	})

	t.Run("nil or blank context values are ignored and NopLogger/Sync behave safely", func(t *testing.T) {
		t.Parallel()
		var nilCtx context.Context
		if id, ok := RequestIDFromContext(nilCtx); ok || id != "" {
			t.Errorf("expected empty request_id for nil ctx")
		}
		if id, ok := SubjectIDFromContext(nilCtx); ok || id != "" {
			t.Errorf("expected empty subject_id for nil ctx")
		}
		ctx := ContextWithRequestID(t.Context(), "   ")
		ctx = ContextWithSubjectID(ctx, "")
		if _, ok := RequestIDFromContext(ctx); ok {
			t.Errorf("expected blank request_id to be ignored")
		}
		if _, ok := SubjectIDFromContext(ctx); ok {
			t.Errorf("expected blank subject_id to be ignored")
		}

		nop := NopLogger()
		nop.Info("discarded")
		Sync(nil)
		Sync(nop)
		if got := WithContext(ContextWithRequestID(t.Context(), "tok_req_03"), nop); got != nop {
			t.Errorf("WithContext on NopLogger should short-circuit and return original nop logger")
		}
		if got := WithContext(ctx, nil); got == nil || got.Level() != zapcore.InvalidLevel {
			t.Errorf("WithContext with nil logger should return nop logger, got %v", got)
		}
		if got := WithContext(nilCtx, nop); got != nop {
			t.Errorf("WithContext with nil context should return original logger")
		}
	})

	t.Run("redactingCore Sync delegates cleanly", func(t *testing.T) {
		t.Parallel()
		var sink bytes.Buffer
		logger, err := NewLoggerWithOptions(LogOptions{Writer: &sink, Level: "info"})
		if err != nil {
			t.Fatalf("NewLoggerWithOptions failed: %v", err)
		}
		if err := logger.Sync(); err != nil {
			t.Errorf("logger.Sync() returned unexpected error: %v", err)
		}
	})
}

func TestLogger_ConstructorsAndLevels(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name, level             string
		wantLevel               zapcore.Level
		wantErrSink, wantErrNew bool
	}{
		{name: "empty defaults to info", level: "", wantLevel: zapcore.InfoLevel},
		{name: "valid info level", level: "info", wantLevel: zapcore.InfoLevel},
		{name: "valid debug level", level: "debug", wantLevel: zapcore.DebugLevel},
		{name: "valid warn level", level: "warn", wantLevel: zapcore.WarnLevel},
		{name: "valid warning alias", level: "warning", wantLevel: zapcore.WarnLevel},
		{name: "valid error level", level: "error", wantLevel: zapcore.ErrorLevel},
		{name: "unsupported fatal level rejected", level: "fatal", wantErrSink: true, wantErrNew: true},
		{name: "invalid level format", level: "tok_bad_lvl", wantErrSink: true, wantErrNew: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			gotLvl, lvlErr := ParseLogLevel(tc.level)
			if (lvlErr != nil) != tc.wantErrNew {
				t.Errorf("ParseLogLevel(%q) err = %v, wantErr = %v", tc.level, lvlErr, tc.wantErrNew)
			}
			if !tc.wantErrNew && gotLvl != tc.wantLevel {
				t.Errorf("ParseLogLevel(%q) = %v, want %v", tc.level, gotLvl, tc.wantLevel)
			}

			var sink bytes.Buffer
			_, errSink := NewLoggerWithOptions(LogOptions{
				Writer:    &sink,
				Level:     tc.level,
				AddSource: true,
			})
			if (errSink != nil) != tc.wantErrSink {
				t.Errorf("NewLoggerWithOptions(%q) err = %v, wantErr = %v", tc.level, errSink, tc.wantErrSink)
			}

			lg, errNew := NewLogger(tc.level)
			if (errNew != nil) != tc.wantErrNew {
				t.Errorf("NewLogger(%q) err = %v, wantErr = %v", tc.level, errNew, tc.wantErrNew)
			}
			if !tc.wantErrNew && lg == nil {
				t.Errorf("NewLogger(%q) returned nil logger", tc.level)
			}
		})
	}
}

func BenchmarkIsSensitiveKey(b *testing.B) {
	keys := [...]string{"method", "path", "status", "bytes", "duration", "client_ip", "remote_addr", "request_id", "id", "pg_dsn"}
	b.ReportAllocs()
	for i := range b.N {
		_ = isSensitiveKey(keys[i%len(keys)])
	}
}
