package domain

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
)

const expectedCanonicalErrorCount = 20

type uncomparableError []string

func (u uncomparableError) Error() string {
	return strings.Join(u, ":")
}

func TestCanonicalErrorsContractAndCatalog(t *testing.T) {
	t.Parallel()

	specs := sentinels[:]
	if len(specs) != expectedCanonicalErrorCount {
		t.Fatalf("len(sentinels) = %d, want %d", len(specs), expectedCanonicalErrorCount)
	}

	seenCodes := make(map[ErrorCode]struct{}, len(specs))
	seenSentinels := make(map[error]struct{}, len(specs))
	for _, spec := range specs {
		if spec.Sentinel == nil {
			t.Fatalf("spec %q has nil sentinel", spec.Code)
		}
		if spec.Code == "" {
			t.Fatalf("spec for %v has empty code", spec.Sentinel)
		}
		if _, dup := seenCodes[spec.Code]; dup {
			t.Errorf("duplicate error code %q in catalog", spec.Code)
		}
		seenCodes[spec.Code] = struct{}{}
		if _, dup := seenSentinels[spec.Sentinel]; dup {
			t.Errorf("duplicate sentinel %v in catalog", spec.Sentinel)
		}
		seenSentinels[spec.Sentinel] = struct{}{}
		if spec.HTTPStatus < http.StatusBadRequest || spec.HTTPStatus >= 600 || http.StatusText(spec.HTTPStatus) == "" {
			t.Errorf("spec %s has invalid HTTP status %d", spec.Code, spec.HTTPStatus)
		}
	}

	pinnedStatuses := map[error]int{
		ErrMissingSubject:     http.StatusUnauthorized,
		ErrUnauthenticated:    http.StatusUnauthorized,
		ErrAuthLookupFailed:   http.StatusServiceUnavailable,
		ErrForbidden:          http.StatusForbidden,
		ErrAccessDenied:       http.StatusForbidden,
		ErrIndexMismatch:      http.StatusUnprocessableEntity,
		ErrSchemaValidation:   http.StatusBadRequest,
		ErrStorageUnavailable: http.StatusServiceUnavailable,
		ErrCursorExpired:      http.StatusGone,
		ErrESBackpressure:     http.StatusTooManyRequests,
		ErrQueryTimeout:       http.StatusRequestTimeout,
	}
	for sentinel, wantStatus := range pinnedStatuses {
		if got := HTTPStatus(sentinel); got != wantStatus {
			t.Errorf("HTTPStatus(%v) = %d, want %d", sentinel, got, wantStatus)
		}
	}

	for _, spec := range specs {
		t.Run(string(spec.Code), func(t *testing.T) {
			t.Parallel()

			if code := ErrorCodeOf(spec.Sentinel); code != spec.Code {
				t.Errorf("ErrorCodeOf(%v) = %s, want %s", spec.Sentinel, code, spec.Code)
			}
			if status := HTTPStatus(spec.Sentinel); status != spec.HTTPStatus {
				t.Errorf("HTTPStatus(%v) = %d, want %d", spec.Sentinel, status, spec.HTTPStatus)
			}

			domErr := NewError(spec.Sentinel, "tok_detail_01")
			if !errors.Is(domErr, spec.Sentinel) {
				t.Errorf("errors.Is(domErr, %v) must be true", spec.Sentinel)
			}
			if !domErr.Is(spec.Sentinel) {
				t.Errorf("domErr.Is(%v) must be true", spec.Sentinel)
			}
			if _, ok := errors.AsType[*Error](domErr); !ok {
				t.Errorf("errors.AsType[*Error](domErr) must be true")
			}
			if domErr.HTTPStatus != spec.HTTPStatus {
				t.Errorf("domErr.HTTPStatus = %d, want %d", domErr.HTTPStatus, spec.HTTPStatus)
			}
			if !strings.Contains(domErr.Error(), "tok_detail_01") {
				t.Errorf("domErr.Error() missing details: %s", domErr.Error())
			}

			noDetails := NewError(spec.Sentinel, "")
			if strings.Contains(noDetails.Error(), "(") {
				t.Errorf("NewError(%v, \"\") duplicated sentinel text: %q", spec.Sentinel, noDetails.Error())
			}
		})
	}
}

func TestNilAndUnknownError(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		err          error
		name         string
		expectedCode ErrorCode
		expectedHTTP int
	}{
		{name: "nil error", err: nil, expectedCode: "", expectedHTTP: http.StatusOK},
		{name: "unknown error", err: errors.New("tok_err_unknown"), expectedCode: CodeUnknown, expectedHTTP: http.StatusInternalServerError},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if code := ErrorCodeOf(tc.err); code != tc.expectedCode {
				t.Errorf("ErrorCodeOf(%v) = %s, want %s", tc.err, code, tc.expectedCode)
			}
			if status := HTTPStatus(tc.err); status != tc.expectedHTTP {
				t.Errorf("HTTPStatus(%v) = %d, want %d", tc.err, status, tc.expectedHTTP)
			}
		})
	}
}

func TestErrorWrappingAndSymmetry(t *testing.T) {
	t.Parallel()

	t.Run("wrapped schema validation symmetry and AsType", func(t *testing.T) {
		t.Parallel()

		domErr := NewError(ErrSchemaValidation, "tok_field_01")
		if strings.Count(domErr.Error(), string(CodeSchemaValidation)) != 1 {
			t.Errorf("domErr.Error() = %q, must contain %s exactly once", domErr.Error(), CodeSchemaValidation)
		}
		if !errors.Is(domErr, ErrSchemaValidation) || !errors.Is(ErrSchemaValidation, domErr) {
			t.Errorf("ErrSchemaValidation matching must be symmetric")
		}
		if errors.Is(domErr, ErrForbidden) {
			t.Errorf("errors.Is(domErr, ErrForbidden) must be false")
		}
		if !errors.Is(domErr.Unwrap(), ErrSchemaValidation) {
			t.Errorf("domErr.Unwrap() = %v, want ErrSchemaValidation", domErr.Unwrap())
		}
		if domErr.Is(nil) {
			t.Errorf("domErr.Is(nil) must be false")
		}

		wrapped := fmt.Errorf("%w: tok_wrap_01", ErrSchemaValidation)
		asDom, ok := errors.AsType[*Error](wrapped)
		if !ok {
			t.Fatalf("errors.AsType[*Error](wrapped) must succeed")
		}
		if asDom.Code != CodeSchemaValidation {
			t.Errorf("asDom.Code = %s, want %s", asDom.Code, CodeSchemaValidation)
		}
		if !errors.Is(wrapped, domErr) || !errors.Is(domErr, wrapped) {
			t.Errorf("wrapped ErrSchemaValidation must match domErr symmetrically")
		}
	})

	t.Run("ErrSchemaValidation recursion safety", func(t *testing.T) {
		t.Parallel()

		if !ErrSchemaValidation.Is(ErrSchemaValidation) {
			t.Errorf("ErrSchemaValidation.Is(ErrSchemaValidation) must be true")
		}
		if ErrSchemaValidation.Is(ErrForbidden) || ErrSchemaValidation.Is(fmt.Errorf("wrap: %w", ErrForbidden)) {
			t.Errorf("ErrSchemaValidation must not match ErrForbidden")
		}
		wrappedSchema := fmt.Errorf("outer: %w", ErrSchemaValidation)
		if !ErrSchemaValidation.Is(wrappedSchema) {
			t.Errorf("ErrSchemaValidation.Is(wrappedSchema) must be true")
		}
		entry, ok := lookupSentinel(wrappedSchema)
		if !ok || entry.Code != CodeSchemaValidation {
			t.Errorf("lookupSentinel(wrappedSchema) = (%+v, %v), want %s", entry, ok, CodeSchemaValidation)
		}
		wrappedAuth := fmt.Errorf("outer: %w", ErrAuthLookupFailed)
		if !NewError(ErrAuthLookupFailed, "tok_lookup").Is(wrappedAuth) {
			t.Errorf("Error.Is(wrappedAuth) must match via lookupSentinel")
		}
	})

	t.Run("nil receiver and non-matching Error", func(t *testing.T) {
		t.Parallel()

		var nilDom *Error
		if nilDom.Error() != "" || nilDom.Unwrap() != nil || nilDom.Is(ErrInternal) {
			t.Errorf("nil *Error receiver methods must behave safely")
		}
		a := new(Error{Code: CodeForbidden, Message: "tok_m1"})
		b := new(Error{Code: CodeInvalidQuery, Message: "tok_m2"})
		if a.Is(b) {
			t.Errorf("a.Is(b) must be false for different codes")
		}
		emptyCode := new(Error{Code: "", Message: "tok_m3"})
		if emptyCode.Is(new(Error{Code: "", Message: "tok_m4"})) {
			t.Errorf("empty code Error must not match another empty code Error")
		}
	})

	t.Run("uncomparable target does not panic", func(t *testing.T) {
		t.Parallel()

		domErr := NewError(ErrInternal, "tok_detail")
		uncmp := uncomparableError{"tok_a", "tok_b"}
		if domErr.Is(uncmp) || errors.Is(domErr, uncmp) {
			t.Errorf("uncomparable target must return false")
		}
	})

	t.Run("error formatting variants", func(t *testing.T) {
		t.Parallel()

		noCause := new(Error{Code: CodeInternal, Message: "tok_msg_01"})
		if noCause.Error() != string(CodeInternal)+": tok_msg_01" {
			t.Errorf("noCause.Error() = %q", noCause.Error())
		}
		emptyDetails := NewError(ErrInternal, "")
		if emptyDetails.Error() != string(CodeInternal)+": "+ErrInternal.Error() {
			t.Errorf("emptyDetails.Error() = %q", emptyDetails.Error())
		}
		distinctCause := NewError(ErrAuthLookupFailed, "tok_op")
		distinctCause.Err = fmt.Errorf("%w: tok_cause_01", ErrAuthLookupFailed)
		if !strings.Contains(distinctCause.Error(), "tok_cause_01") {
			t.Errorf("distinctCause.Error() = %q, want underlying error context", distinctCause.Error())
		}
		nilSentinel := NewError(nil, "tok_nil_detail")
		if !errors.Is(nilSentinel, ErrInternal) || !strings.Contains(nilSentinel.Message, "tok_nil_detail") {
			t.Errorf("NewError(nil, ...) = %+v", nilSentinel)
		}
		zeroStatus := new(Error{Code: CodeUnknown, HTTPStatus: 0, Message: "tok_zero"})
		if status := HTTPStatus(zeroStatus); status != http.StatusInternalServerError {
			t.Errorf("HTTPStatus(zeroStatus) = %d, want %d", status, http.StatusInternalServerError)
		}
	})
}

func TestTypedNilErrorSafety(t *testing.T) {
	t.Parallel()

	var typedNil *Error
	var typedNilErr error = typedNil
	wrappedTypedNil := fmt.Errorf("wrap: %w", typedNil)
	domErr := NewError(ErrInternal, "tok_detail")
	wrappedDomErr := fmt.Errorf("wrap: %w", domErr)

	t.Run("Is and errors.Is return false without panic", func(t *testing.T) {
		t.Parallel()
		checks := [...]bool{
			domErr.Is(typedNil),
			domErr.Is(typedNilErr),
			typedNil.Is(typedNil),
			errors.Is(domErr, typedNil),
			errors.Is(wrappedDomErr, typedNil),
			errors.Is(typedNil, domErr),
			errors.Is(typedNilErr, ErrInternal),
			errors.Is(wrappedTypedNil, domErr),
			errors.Is(domErr, wrappedTypedNil),
		}
		for i, got := range checks {
			if got {
				t.Errorf("typed-nil check %d = true, want false", i)
			}
		}
	})

	t.Run("ErrorCodeOf and HTTPStatus return fallback without panic", func(t *testing.T) {
		t.Parallel()
		for _, err := range [...]error{typedNil, typedNilErr, wrappedTypedNil} {
			if code := ErrorCodeOf(err); code != CodeUnknown {
				t.Errorf("ErrorCodeOf(%v) = %q, want %q", err, code, CodeUnknown)
			}
			if status := HTTPStatus(err); status != http.StatusInternalServerError {
				t.Errorf("HTTPStatus(%v) = %d, want %d", err, status, http.StatusInternalServerError)
			}
		}
	})

	t.Run("Error wrapping typed-nil Err does not panic", func(t *testing.T) {
		t.Parallel()
		withTypedNilCause := new(Error{
			Code:       CodeInternal,
			Message:    "tok_wrapped_nil",
			HTTPStatus: http.StatusInternalServerError,
			Err:        typedNilErr,
		})
		want := string(CodeInternal) + ": tok_wrapped_nil ()"
		if got := withTypedNilCause.Error(); got != want {
			t.Errorf("withTypedNilCause.Error() = %q, want %q", got, want)
		}
	})
}
