package platform

import (
	"bytes"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type stubCloser struct {
	err    error
	closed bool
}

func (s *stubCloser) Close() error {
	s.closed = true
	return s.err
}

type failingReader struct {
	err  error
	data []byte
	read bool
}

func (r *failingReader) Read(p []byte) (int, error) {
	if r.read {
		return 0, r.err
	}
	r.read = true
	n := copy(p, r.data)
	return n, r.err
}

func TestParseMediaType(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name, in, want string
	}{
		{name: "exact json", in: MediaTypeJSON, want: MediaTypeJSON},
		{name: "exact x-ndjson", in: MediaTypeXNDJSON, want: MediaTypeXNDJSON},
		{name: "uppercase with charset", in: "Application/JSON; charset=utf-8", want: MediaTypeJSON},
		{name: "malformed param fallback", in: "application/x-ndjson; bad=param=extra", want: MediaTypeXNDJSON},
		{name: "whitespace around media type", in: "  application/ndjson ; charset=utf-8 ", want: MediaTypeNDJSON},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := ParseMediaType(tc.in); got != tc.want {
				t.Errorf("ParseMediaType(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestWriteJSON(t *testing.T) {
	t.Parallel()

	t.Run("writes formatted JSON with Content-Type and trailing newline", func(t *testing.T) {
		t.Parallel()
		rec := httptest.NewRecorder()
		WriteJSON(rec, nil, http.StatusCreated, map[string]string{"status": "ok"})

		if rec.Code != http.StatusCreated {
			t.Fatalf("status = %d, want %d", rec.Code, http.StatusCreated)
		}
		if ct := rec.Header().Get(HeaderContentType); ct != MediaTypeJSON {
			t.Fatalf("Content-Type = %q, want %q", ct, MediaTypeJSON)
		}
		if body := rec.Body.String(); body != "{\"status\":\"ok\"}\n" {
			t.Fatalf("body = %q, want JSON with newline", body)
		}
	})

	t.Run("falls back to 500 JSON error and logs when marshaling fails", func(t *testing.T) {
		t.Parallel()
		var logBuf bytes.Buffer
		logger, err := NewLoggerWithOptions(LogOptions{Writer: &logBuf, Level: "info"})
		if err != nil {
			t.Fatalf("NewLoggerWithOptions failed: %v", err)
		}
		rec := httptest.NewRecorder()
		WriteJSON(rec, logger, http.StatusOK, make(chan int))

		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500", rec.Code)
		}
		if ct := rec.Header().Get(HeaderContentType); ct != MediaTypeJSON {
			t.Fatalf("Content-Type = %q, want %q", ct, MediaTypeJSON)
		}
		if rec.Body.String() != fallbackJSONErrorBody {
			t.Fatalf("body = %q, want %q", rec.Body.String(), fallbackJSONErrorBody)
		}
		if !strings.Contains(logBuf.String(), "failed to marshal JSON response") {
			t.Errorf("expected marshal error log, got %q", logBuf.String())
		}
	})
}

func TestPreserveJSONNumbers(t *testing.T) {
	t.Parallel()

	raw := `{"n":9007199254740993,"s":"tok_val","arr":[1,2.5]}`
	var got map[string]any
	if err := jsonv2.Unmarshal([]byte(raw), &got, PreserveJSONNumbers()); err != nil {
		t.Fatalf("Unmarshal failed: %v", err)
	}
	num, ok := got["n"].(jsontext.Value)
	if !ok || string(num) != "9007199254740993" {
		t.Fatalf("got n=%T(%v), want jsontext.Value(9007199254740993)", got["n"], got["n"])
	}
	if got["s"] != "tok_val" {
		t.Fatalf("got s=%v, want tok_val", got["s"])
	}
}

func TestCloseBodyAndCloseWithErr(t *testing.T) {
	t.Parallel()

	CloseBody(nil, nil, "")

	var logBuf bytes.Buffer
	logger, err := NewLoggerWithOptions(LogOptions{Writer: &logBuf, Level: "info"})
	if err != nil {
		t.Fatalf("NewLoggerWithOptions failed: %v", err)
	}
	c := &stubCloser{err: errors.New("boom")}
	CloseBody(c, logger, "")
	if !c.closed {
		t.Fatal("expected closer to be closed")
	}
	if !strings.Contains(logBuf.String(), "failed to close body") {
		t.Errorf("expected default close error log, got %q", logBuf.String())
	}

	existing := errors.New("existing")
	closeErr := errors.New("close_err")
	if got := CloseWithErr(nil, existing); !errors.Is(got, existing) {
		t.Errorf("CloseWithErr(nil, existing) = %v, want %v", got, existing)
	}
	if got := CloseWithErr(&stubCloser{err: closeErr}, existing); !errors.Is(got, existing) {
		t.Errorf("CloseWithErr(err, existing) = %v, want existing", got)
	}
	if got := CloseWithErr(&stubCloser{err: closeErr}, nil); !errors.Is(got, closeErr) {
		t.Errorf("CloseWithErr(err, nil) = %v, want %v", got, closeErr)
	}
	if got := CloseWithErr(&stubCloser{}, nil); got != nil {
		t.Errorf("CloseWithErr(nil, nil) = %v, want nil", got)
	}
}

func TestReadBodySnippet(t *testing.T) {
	t.Parallel()

	if got := ReadBodySnippet(nil, 10); got != "" {
		t.Fatalf("ReadBodySnippet(nil) = %q, want empty", got)
	}
	if got := ReadBodySnippet(strings.NewReader("hello world  "), 5); got != "hello" {
		t.Fatalf("ReadBodySnippet(limit=5) = %q, want %q", got, "hello")
	}
	if got := ReadBodySnippet(strings.NewReader("  hello  "), 10); got != "hello" {
		t.Fatalf("ReadBodySnippet(trim) = %q, want %q", got, "hello")
	}
	long := strings.Repeat("a", int(DefaultSnippetLimit)+100)
	if got := ReadBodySnippet(strings.NewReader(long), 0); len(got) != int(DefaultSnippetLimit) {
		t.Fatalf("ReadBodySnippet(limit=0) len = %d, want %d", len(got), DefaultSnippetLimit)
	}
	if got := ReadBodySnippet(&failingReader{err: io.ErrUnexpectedEOF}, 16); got != "" {
		t.Fatalf("ReadBodySnippet(empty error) = %q, want empty", got)
	}
	if got := ReadBodySnippet(&failingReader{data: []byte("partial "), err: io.ErrUnexpectedEOF}, 16); got != "partial" {
		t.Fatalf("ReadBodySnippet(partial error) = %q, want %q", got, "partial")
	}
}

func BenchmarkParseMediaType(b *testing.B) {
	inputs := [...]string{
		"application/json",
		"Application/JSON; charset=utf-8",
		"application/x-ndjson",
	}
	b.ReportAllocs()
	for i := range b.N {
		_ = ParseMediaType(inputs[i%len(inputs)])
	}
}
