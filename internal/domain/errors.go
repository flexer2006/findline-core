package domain

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
)

type ErrorCode string

const (
	CodeMissingSubject        ErrorCode = "MISSING_SUBJECT_IDENTITY"
	CodeAuthLookupFailed      ErrorCode = "ACL_LOOKUP_FAILED"
	CodeForbidden             ErrorCode = "FORBIDDEN"
	CodeAccessDenied          ErrorCode = "ACCESS_DENIED"
	CodeSchemaValidation      ErrorCode = "SCHEMA_VALIDATION_ERROR"
	CodeDuplicateEvent        ErrorCode = "DUPLICATE_EVENT_ID"
	CodeInvalidQuery          ErrorCode = "INVALID_QUERY_PARAMETER"
	CodeInvalidFilterSpec     ErrorCode = "INVALID_FILTER_SPEC"
	CodeInvalidTimeline       ErrorCode = "INVALID_TIMELINE_INTERVAL"
	CodeMethodNotAllowed      ErrorCode = "METHOD_NOT_ALLOWED"
	CodeMalformedRequestBody  ErrorCode = "MALFORMED_REQUEST_BODY"
	CodeCursorInvalid         ErrorCode = "CURSOR_SIGNATURE_INVALID"
	CodeCursorExpired         ErrorCode = "CURSOR_EXPIRED"
	CodeCrossUserCursorReplay ErrorCode = "CROSS_USER_CURSOR_REPLAY"
	CodeAuthRevokedMidSession ErrorCode = "AUTHORIZATION_REVOKED_MID_SESSION"
	CodePayloadTooLarge       ErrorCode = "PAYLOAD_TOO_LARGE"
	CodeUnsupportedMediaType  ErrorCode = "UNSUPPORTED_MEDIA_TYPE"
	CodeESBackpressure        ErrorCode = "INDEXING_BACKPRESSURE"
	CodeQueryTimeout          ErrorCode = "QUERY_TIMEOUT"
	CodeInternal              ErrorCode = "INTERNAL_SERVER_ERROR"
	CodeStorageUnavailable    ErrorCode = "STORAGE_UNAVAILABLE"
	CodeIndexMismatch         ErrorCode = "INVALID_LOGICAL_INDEX_OWNERSHIP"
	CodeUnknown               ErrorCode = "UNKNOWN_ERROR"
)

var (
	ErrMissingSubject        = errors.New("missing or empty subject identity header")
	ErrUnauthenticated       = ErrMissingSubject
	ErrAuthLookupFailed      = errors.New("authoritative acl lookup failed")
	ErrForbidden             = errors.New("access to requested logical index is forbidden")
	ErrAccessDenied          = errors.New("access denied")
	ErrDuplicateEvent        = errors.New("duplicate event_id detected")
	ErrInvalidQuery          = errors.New("invalid search query parameter")
	ErrInvalidFilterSpec     = errors.New("invalid filter specification")
	ErrInvalidTimeline       = errors.New("invalid timeline interval")
	ErrCursorInvalid         = errors.New("cursor signature is invalid or tampered")
	ErrCursorExpired         = errors.New("cursor has expired")
	ErrCrossUserCursorReplay = errors.New("cross-user cursor replay detected")
	ErrAuthRevokedMidSession = errors.New("authorization revoked mid-session")
	ErrPayloadTooLarge       = errors.New("payload exceeds maximum permitted size")
	ErrUnsupportedMediaType  = errors.New("unsupported media type")
	ErrESBackpressure        = errors.New("elasticsearch cluster backpressure")
	ErrQueryTimeout          = errors.New("query execution timeout")
	ErrInternal              = errors.New("internal server error")
	ErrStorageUnavailable    = errors.New("storage backend unavailable")
	ErrIndexMismatch         = errors.New("invalid logical index ownership or status")

	ErrSchemaValidation = new(Error{
		Code:       CodeSchemaValidation,
		Message:    "event payload schema validation error",
		HTTPStatus: http.StatusBadRequest,
	})
)

type ErrorSpec struct {
	Sentinel   error
	Code       ErrorCode
	HTTPStatus int
}

var sentinels = [...]ErrorSpec{
	{Sentinel: ErrMissingSubject, Code: CodeMissingSubject, HTTPStatus: http.StatusUnauthorized},
	{Sentinel: ErrAuthLookupFailed, Code: CodeAuthLookupFailed, HTTPStatus: http.StatusServiceUnavailable},
	{Sentinel: ErrForbidden, Code: CodeForbidden, HTTPStatus: http.StatusForbidden},
	{Sentinel: ErrAccessDenied, Code: CodeAccessDenied, HTTPStatus: http.StatusForbidden},
	{Sentinel: ErrSchemaValidation, Code: CodeSchemaValidation, HTTPStatus: http.StatusBadRequest},
	{Sentinel: ErrDuplicateEvent, Code: CodeDuplicateEvent, HTTPStatus: http.StatusConflict},
	{Sentinel: ErrInvalidQuery, Code: CodeInvalidQuery, HTTPStatus: http.StatusBadRequest},
	{Sentinel: ErrInvalidFilterSpec, Code: CodeInvalidFilterSpec, HTTPStatus: http.StatusUnprocessableEntity},
	{Sentinel: ErrInvalidTimeline, Code: CodeInvalidTimeline, HTTPStatus: http.StatusBadRequest},
	{Sentinel: ErrCursorInvalid, Code: CodeCursorInvalid, HTTPStatus: http.StatusForbidden},
	{Sentinel: ErrCursorExpired, Code: CodeCursorExpired, HTTPStatus: http.StatusGone},
	{Sentinel: ErrCrossUserCursorReplay, Code: CodeCrossUserCursorReplay, HTTPStatus: http.StatusForbidden},
	{Sentinel: ErrAuthRevokedMidSession, Code: CodeAuthRevokedMidSession, HTTPStatus: http.StatusForbidden},
	{Sentinel: ErrPayloadTooLarge, Code: CodePayloadTooLarge, HTTPStatus: http.StatusRequestEntityTooLarge},
	{Sentinel: ErrUnsupportedMediaType, Code: CodeUnsupportedMediaType, HTTPStatus: http.StatusUnsupportedMediaType},
	{Sentinel: ErrESBackpressure, Code: CodeESBackpressure, HTTPStatus: http.StatusTooManyRequests},
	{Sentinel: ErrQueryTimeout, Code: CodeQueryTimeout, HTTPStatus: http.StatusRequestTimeout},
	{Sentinel: ErrInternal, Code: CodeInternal, HTTPStatus: http.StatusInternalServerError},
	{Sentinel: ErrStorageUnavailable, Code: CodeStorageUnavailable, HTTPStatus: http.StatusServiceUnavailable},
	{Sentinel: ErrIndexMismatch, Code: CodeIndexMismatch, HTTPStatus: http.StatusUnprocessableEntity},
}

func sentinelMessage(sentinel error) string {
	if sentinel == nil {
		return ""
	}
	if domErr, ok := errors.AsType[*Error](sentinel); ok && domErr != nil {
		return domErr.Message
	}
	return sentinel.Error()
}

func lookupSentinel(target error) (ErrorSpec, bool) {
	if target == nil {
		return ErrorSpec{}, false
	}
	if targetErr, ok := errors.AsType[*Error](target); ok && targetErr != nil && targetErr.Code != "" {
		for _, entry := range sentinels[:] {
			if targetErr.Code == entry.Code {
				return entry, true
			}
		}
		return ErrorSpec{}, false
	}
	for _, entry := range sentinels[:] {
		if entry.Code == CodeSchemaValidation {
			continue
		}
		if errors.Is(target, entry.Sentinel) {
			return entry, true
		}
	}
	return ErrorSpec{}, false
}

func sentinelBaseMessage(err error) string {
	if errors.Unwrap(err) == nil {
		if entry, ok := lookupSentinel(err); ok {
			return sentinelMessage(entry.Sentinel)
		}
	}
	return err.Error()
}

type Error struct {
	Err        error     `json:"-"`
	Code       ErrorCode `json:"code"`
	Message    string    `json:"message"`
	HTTPStatus int       `json:"status"`
}

func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	if e.Err == nil {
		return fmt.Sprintf("%s: %s", e.Code, e.Message)
	}
	baseMsg := sentinelBaseMessage(e.Err)
	if e.Message == baseMsg || strings.HasPrefix(e.Message, baseMsg+": ") {
		return fmt.Sprintf("%s: %s", e.Code, e.Message)
	}
	return fmt.Sprintf("%s: %s (%v)", e.Code, e.Message, e.Err)
}

func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func (e *Error) Is(target error) bool {
	if e == nil || target == nil {
		return false
	}
	if target == e {
		return true
	}
	if targetErr, ok := errors.AsType[*Error](target); ok {
		return targetErr != nil && e.Code != "" && e.Code == targetErr.Code
	}
	if desc, ok := lookupSentinel(target); ok {
		return e.Code == desc.Code
	}
	return false
}

func NewError(sentinel error, details string) *Error {
	if sentinel == nil {
		sentinel = ErrInternal
	}
	code := CodeUnknown
	status := http.StatusInternalServerError
	baseMsg := sentinel.Error()
	if desc, ok := lookupSentinel(sentinel); ok {
		code = desc.Code
		status = desc.HTTPStatus
		baseMsg = sentinelMessage(desc.Sentinel)
	}
	msg := baseMsg
	if details != "" {
		msg = fmt.Sprintf("%s: %s", baseMsg, details)
	}
	return new(Error{
		Code:       code,
		Message:    msg,
		HTTPStatus: status,
		Err:        sentinel,
	})
}

func ErrorCodeOf(err error) ErrorCode {
	if err == nil {
		return ""
	}
	if domErr, ok := errors.AsType[*Error](err); ok && domErr != nil && domErr.Code != "" {
		return domErr.Code
	}
	if desc, ok := lookupSentinel(err); ok {
		return desc.Code
	}
	return CodeUnknown
}

func HTTPStatus(err error) int {
	if err == nil {
		return http.StatusOK
	}
	if domErr, ok := errors.AsType[*Error](err); ok && domErr != nil && domErr.HTTPStatus != 0 {
		return domErr.HTTPStatus
	}
	if desc, ok := lookupSentinel(err); ok {
		return desc.HTTPStatus
	}
	return http.StatusInternalServerError
}
