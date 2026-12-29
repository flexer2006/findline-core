package platform

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"golang.org/x/sys/unix"
)

const RedactedValue = "[REDACTED]"

type logContextKey string

const (
	requestIDLogContextKey logContextKey = "findline.request_id"
	subjectIDLogContextKey logContextKey = "findline.subject_id"

	timestampFieldKey = "@timestamp"
	requestIDFieldKey = "request_id"
	subjectIDFieldKey = "subject_id"
	ctxFieldKey       = "ctx"
)

type LogOptions struct {
	Writer             io.Writer
	Level              string
	AddSource, Console bool
}

func ContextWithRequestID(ctx context.Context, requestID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(requestID) == "" {
		return ctx
	}
	return context.WithValue(ctx, requestIDLogContextKey, requestID)
}

func RequestIDFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	v, ok := ctx.Value(requestIDLogContextKey).(string)
	if !ok || strings.TrimSpace(v) == "" {
		return "", false
	}
	return v, true
}

func ContextWithSubjectID(ctx context.Context, subjectID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(subjectID) == "" {
		return ctx
	}
	return context.WithValue(ctx, subjectIDLogContextKey, subjectID)
}

func SubjectIDFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	v, ok := ctx.Value(subjectIDLogContextKey).(string)
	if !ok || strings.TrimSpace(v) == "" {
		return "", false
	}
	return v, true
}

func WithContext(ctx context.Context, log *zap.Logger) *zap.Logger {
	if log == nil {
		return NopLogger()
	}
	if ctx == nil || log.Level() == zapcore.InvalidLevel {
		return log
	}
	var fields [2]zap.Field
	n := 0
	if reqID, ok := RequestIDFromContext(ctx); ok {
		fields[n] = zap.String(requestIDFieldKey, reqID)
		n++
	}
	if subjID, ok := SubjectIDFromContext(ctx); ok {
		fields[n] = zap.String(subjectIDFieldKey, subjID)
		n++
	}
	if n == 0 {
		return log
	}
	return log.With(fields[:n]...)
}

func ParseLogLevel(level string) (zapcore.Level, error) {
	trimmed := strings.TrimSpace(level)
	if trimmed == "" {
		return zapcore.InfoLevel, nil
	}
	if strings.EqualFold(trimmed, "warning") {
		return zapcore.WarnLevel, nil
	}
	lvl, err := zapcore.ParseLevel(trimmed)
	if err != nil || lvl > zapcore.ErrorLevel {
		return 0, fmt.Errorf("parse log level %q: unsupported level", level)
	}
	return lvl, nil
}

func containsASCIIFold(s, substr string) bool {
	n := len(substr)
	if n == 0 {
		return true
	}
	if len(s) < n {
		return false
	}
	for i := 0; i <= len(s)-n; i++ {
		match := true
		for j := range n {
			a := s[i+j]
			b := substr[j]
			if a >= 'A' && a <= 'Z' {
				a += 'a' - 'A'
			}
			if a != b {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

const minSensitiveKeyLen = 3

var sensitiveKeySubstrings = [...]string{
	"token",
	"secret",
	"password",
	"authorization",
	"api_key",
	"apikey",
	"credential",
	"cookie",
	"payload",
	"body",
	"signature",
	"dsn",
}

func isSensitiveKey(key string) bool {
	if len(key) < minSensitiveKeyLen {
		return false
	}
	for _, sub := range sensitiveKeySubstrings {
		if containsASCIIFold(key, sub) {
			return true
		}
	}
	return false
}

type redactingCore struct {
	inner       zapcore.Core
	sensitiveNS bool
}

func (c *redactingCore) Level() zapcore.Level {
	return zapcore.LevelOf(c.inner)
}

func (c *redactingCore) Enabled(level zapcore.Level) bool {
	return c.inner.Enabled(level)
}

func (c *redactingCore) With(fields []zapcore.Field) zapcore.Core {
	sanitized, nextSensitive := c.sanitizeFields(fields)
	return new(redactingCore{
		inner:       c.inner.With(sanitized),
		sensitiveNS: nextSensitive,
	})
}

func (c *redactingCore) Check(entry zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if c.Enabled(entry.Level) {
		return ce.AddCore(entry, c)
	}
	return ce
}

func (c *redactingCore) Write(entry zapcore.Entry, fields []zapcore.Field) error {
	sanitized, _ := c.sanitizeFields(fields)
	return c.inner.Write(entry, sanitized)
}

func (c *redactingCore) Sync() error {
	return c.inner.Sync()
}

func fieldNeedsSanitize(f zapcore.Field) bool {
	if f.Type == zapcore.NamespaceType {
		return true
	}
	if f.Type == zapcore.ReflectType || f.Type == zapcore.StringerType {
		if _, ok := f.Interface.(context.Context); ok {
			return true
		}
		if f.Key == ctxFieldKey && f.Interface == nil {
			return true
		}
	}
	return isSensitiveKey(f.Key)
}

func appendContextFields(ctx context.Context, out []zapcore.Field) []zapcore.Field {
	if reqID, hasReq := RequestIDFromContext(ctx); hasReq {
		out = append(out, zap.String(requestIDFieldKey, reqID))
	}
	if subjID, hasSubj := SubjectIDFromContext(ctx); hasSubj {
		out = append(out, zap.String(subjectIDFieldKey, subjID))
	}
	return out
}

func (c *redactingCore) sanitizeFields(fields []zapcore.Field) ([]zapcore.Field, bool) {
	if len(fields) == 0 {
		return nil, c.sensitiveNS
	}
	if !c.sensitiveNS && !slices.ContainsFunc(fields, fieldNeedsSanitize) {
		return fields, false
	}

	sensitive := c.sensitiveNS
	out := make([]zapcore.Field, 0, len(fields))
	for _, f := range fields {
		if f.Type == zapcore.NamespaceType {
			if isSensitiveKey(f.Key) {
				sensitive = true
			}
			out = append(out, f)
			continue
		}
		if f.Type == zapcore.ReflectType || f.Type == zapcore.StringerType {
			if ctx, ok := f.Interface.(context.Context); ok {
				out = appendContextFields(ctx, out)
				continue
			}
			if f.Key == ctxFieldKey && f.Interface == nil {
				continue
			}
		}
		if sensitive || isSensitiveKey(f.Key) {
			out = append(out, zap.String(f.Key, RedactedValue))
			continue
		}
		out = append(out, f)
	}
	return out, sensitive
}

func productionEncoderConfig() zapcore.EncoderConfig {
	encCfg := zap.NewProductionEncoderConfig()
	encCfg.TimeKey = timestampFieldKey
	encCfg.FunctionKey = zapcore.OmitKey
	encCfg.EncodeTime = encodeUTCRFC3339Nano
	return encCfg
}

func encodeUTCRFC3339Nano(t time.Time, enc zapcore.PrimitiveArrayEncoder) {
	zapcore.RFC3339NanoTimeEncoder(t.UTC(), enc)
}

func NewLogger(level string) (*zap.Logger, error) {
	return NewLoggerWithOptions(LogOptions{
		Writer:    os.Stdout,
		Level:     level,
		AddSource: true,
	})
}

func NewLoggerWithOptions(opts LogOptions) (*zap.Logger, error) {
	lvl, err := ParseLogLevel(opts.Level)
	if err != nil {
		return nil, err
	}
	w := opts.Writer
	if w == nil {
		w = os.Stdout
	}

	encCfg := productionEncoderConfig()
	var encoder zapcore.Encoder
	if opts.Console {
		encoder = zapcore.NewConsoleEncoder(encCfg)
	} else {
		encoder = zapcore.NewJSONEncoder(encCfg)
	}

	core := new(redactingCore{
		inner: zapcore.NewCore(encoder, zapcore.Lock(zapcore.AddSync(w)), lvl),
	})

	return zap.New(
		core,
		zap.AddStacktrace(zapcore.ErrorLevel),
		zap.WithCaller(opts.AddSource),
	), nil
}

func NopLogger() *zap.Logger {
	return zap.NewNop()
}

func Sync(log *zap.Logger) {
	if log == nil {
		return
	}
	if err := log.Sync(); err != nil &&
		!errors.Is(err, unix.EINVAL) &&
		!errors.Is(err, unix.ENOTTY) &&
		!errors.Is(err, unix.EBADF) {
		_, _ = fmt.Fprintf(os.Stderr, "logger sync error: %v\n", err)
	}
}
