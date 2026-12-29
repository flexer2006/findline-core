package query

import (
	"bytes"
	"cmp"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"runtime/secret"
	"slices"
	"strings"
	"time"

	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/platform"
)

const (
	cursorTokenSeparator   = "."
	fingerprintStackCap    = 512
	cursorSigMaxEncodedLen = 48
)

var cursorUnmarshalOpts = jsonv2.JoinOptions(
	platform.PreserveJSONNumbers(),
	jsonv2.RejectUnknownMembers(true),
)

type CursorPayload struct {
	Filters     *SearchFilters `json:"filters,omitempty"`
	Timeline    *TimelineSpec  `json:"timeline,omitempty"`
	Query       string         `json:"query,omitempty"`
	QueryMode   string         `json:"query_mode,omitempty"`
	PITID       string         `json:"pit_id"`
	SubjectID   string         `json:"subject_id"`
	ScopeHash   string         `json:"scope_hash"`
	QueryHash   string         `json:"query_hash,omitempty"`
	SearchAfter []any          `json:"search_after"`
	Facets      []string       `json:"facets,omitempty"`
	Sort        []SortField    `json:"sort,omitempty"`
	CreatedAt   int64          `json:"created_at"`
	ExpiresAt   int64          `json:"expires_at"`
	Suggestions bool           `json:"suggestions,omitempty"`
}

func appendLenPrefixedString(buf []byte, s string) []byte {
	buf = binary.AppendUvarint(buf, uint64(len(s)))
	return append(buf, s...)
}

func appendLenPrefixedStrings(buf []byte, values []string) []byte {
	if len(values) == 0 {
		return binary.AppendUvarint(buf, 0)
	}
	trimmed := make([]string, len(values))
	for i, v := range values {
		trimmed[i] = strings.TrimSpace(v)
	}
	slices.Sort(trimmed)
	buf = binary.AppendUvarint(buf, uint64(len(trimmed)))
	for _, v := range trimmed {
		buf = appendLenPrefixedString(buf, v)
	}
	return buf
}

func appendBoolByte(buf []byte, v bool) []byte {
	if v {
		return append(buf, 1)
	}
	return append(buf, 0)
}

func appendFingerprintSort(buf []byte, sortReq []SortField) []byte {
	var sortBuf [maxSortFields]SortField
	normSort, _, err := normalizeSortFieldsInto(sortBuf[:0], sortReq)
	if err != nil {
		buf = binary.AppendUvarint(buf, uint64(len(sortReq)))
		for _, s := range sortReq {
			buf = appendLenPrefixedString(buf, strings.TrimSpace(s.Field))
			buf = appendLenPrefixedString(buf, strings.ToLower(strings.TrimSpace(s.Order)))
		}
		return buf
	}
	buf = binary.AppendUvarint(buf, uint64(len(normSort)))
	for _, s := range normSort {
		buf = appendLenPrefixedString(buf, s.Field)
		buf = appendLenPrefixedString(buf, s.Order)
	}
	return buf
}

func appendFingerprintFilters(buf []byte, filters SearchFilters) []byte {
	buf = appendLenPrefixedString(buf, strings.TrimSpace(filters.LogicalIndexID))
	buf = appendLenPrefixedString(buf, strings.TrimSpace(filters.TenantID))
	buf = appendLenPrefixedStrings(buf, filters.Service)
	buf = appendLenPrefixedStrings(buf, filters.EventCode)
	buf = appendLenPrefixedStrings(buf, filters.Severity)
	buf = appendLenPrefixedStrings(buf, filters.Host)
	buf = appendLenPrefixedString(buf, strings.TrimSpace(filters.TraceID))

	var from, to string
	if filters.TimeRange != nil {
		from = strings.TrimSpace(filters.TimeRange.From)
		to = strings.TrimSpace(filters.TimeRange.To)
	}
	hasRange := from != "" || to != ""
	buf = appendBoolByte(buf, hasRange)
	if hasRange {
		buf = appendLenPrefixedString(buf, from)
		buf = appendLenPrefixedString(buf, to)
	}
	return buf
}

func Fingerprint(req *SearchRequest) string {
	if req == nil {
		req = new(SearchRequest)
	}
	var stackBuf [fingerprintStackCap]byte
	buf := stackBuf[:0]

	trimmedQuery := strings.TrimSpace(NormalizeSearchQuery(req.Query))
	buf = appendLenPrefixedString(buf, trimmedQuery)
	buf = appendLenPrefixedString(buf, normalizeQueryMode(req.QueryMode))
	buf = appendFingerprintSort(buf, req.Sort)
	buf = appendFingerprintFilters(buf, req.Filters)
	buf = appendLenPrefixedStrings(buf, req.Facets)

	hasTimeline := req.Timeline != nil
	buf = appendBoolByte(buf, hasTimeline)
	if hasTimeline {
		buf = appendLenPrefixedString(buf, strings.TrimSpace(req.Timeline.Interval))
		buf = appendLenPrefixedString(buf, cmp.Or(strings.TrimSpace(req.Timeline.TimeZone), defaultTimelineTZ))
	}
	buf = appendBoolByte(buf, req.Suggestions)

	sum := sha256.Sum256(buf)
	return hex.EncodeToString(sum[:])
}

type CursorCodec struct {
	hmacSecret []byte
	lifetime   time.Duration
}

func NewCursorCodec(hmacSecret string, lifetime time.Duration) (*CursorCodec, error) {
	if err := config.ValidateCursorHMACSecret(hmacSecret); err != nil {
		return nil, err
	}
	if lifetime <= 0 {
		lifetime = config.DefaultCursorLifetime
	}
	return new(CursorCodec{
		hmacSecret: []byte(hmacSecret),
		lifetime:   lifetime,
	}), nil
}

func (c *CursorCodec) computeHMAC(dst *[sha256.Size]byte, data []byte) []byte {
	var sum []byte
	secret.Do(func() {
		subtle.WithDataIndependentTiming(func() {
			mac := hmac.New(sha256.New, c.hmacSecret)
			mac.Write(data)
			sum = mac.Sum(dst[:0])
			mac.Reset()
		})
	})
	return sum
}

func (c *CursorCodec) verifyHMAC(givenSig, data []byte) bool {
	if len(givenSig) != sha256.Size {
		return false
	}
	var expectedBuf [sha256.Size]byte
	var equal bool
	secret.Do(func() {
		subtle.WithDataIndependentTiming(func() {
			mac := hmac.New(sha256.New, c.hmacSecret)
			mac.Write(data)
			expectedSig := mac.Sum(expectedBuf[:0])
			equal = hmac.Equal(givenSig, expectedSig)
			mac.Reset()
			clear(expectedBuf[:])
		})
	})
	return equal
}

func (c *CursorCodec) GenerateCursor(payload *CursorPayload) (string, error) {
	if payload == nil {
		return "", errors.New("cursor payload cannot be nil")
	}

	now := time.Now().Unix()
	if payload.CreatedAt <= 0 {
		payload.CreatedAt = now
	}
	if payload.ExpiresAt <= 0 {
		payload.ExpiresAt = now + int64(c.lifetime.Seconds())
	}

	payloadJSON, err := jsonv2.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("failed to marshal cursor payload: %w", err)
	}

	var sigBuf [sha256.Size]byte
	sig := c.computeHMAC(&sigBuf, payloadJSON)

	encodedPayload := base64.RawURLEncoding.EncodeToString(payloadJSON)
	encodedSig := base64.RawURLEncoding.EncodeToString(sig)

	return encodedPayload + cursorTokenSeparator + encodedSig, nil
}

func splitCursorToken(tokenStr string) (encodedPayload, encodedSig string, ok bool) {
	encodedPayload, encodedSig, found := strings.Cut(tokenStr, cursorTokenSeparator)
	if !found || strings.Contains(encodedSig, cursorTokenSeparator) {
		return "", "", false
	}
	return encodedPayload, encodedSig, true
}

func decodeBase64URL(s string) ([]byte, error) {
	enc := base64.RawURLEncoding
	if strings.ContainsRune(s, '=') {
		enc = base64.URLEncoding
	}
	dst := make([]byte, enc.DecodedLen(len(s)))
	n, err := enc.Decode(dst, []byte(s))
	if err != nil {
		return nil, err
	}
	return dst[:n], nil
}

func decodeCursorPayloadStrict(payloadJSON []byte) (*CursorPayload, error) {
	payload := new(CursorPayload)
	if err := jsonv2.Unmarshal(payloadJSON, payload, cursorUnmarshalOpts); err != nil {
		return nil, domain.ErrCursorInvalid
	}
	return payload, nil
}

func decodeCursorSig(dst *[sha256.Size + 4]byte, encodedSig string) ([]byte, error) {
	if encodedSig == "" || len(encodedSig) > cursorSigMaxEncodedLen {
		return nil, domain.ErrCursorInvalid
	}
	var srcBuf [cursorSigMaxEncodedLen]byte
	nSrc := copy(srcBuf[:], encodedSig)
	enc := base64.RawURLEncoding
	if bytes.IndexByte(srcBuf[:nSrc], '=') >= 0 {
		enc = base64.URLEncoding
	}
	if enc.DecodedLen(nSrc) > len(dst) {
		return nil, domain.ErrCursorInvalid
	}
	n, err := enc.Decode(dst[:], srcBuf[:nSrc])
	if err != nil {
		return nil, domain.ErrCursorInvalid
	}
	return dst[:n], nil
}

func (c *CursorCodec) verifySignedCursorPayload(encodedPayload, encodedSig string) (*CursorPayload, error) {
	var sigBuf [sha256.Size + 4]byte
	givenSig, err := decodeCursorSig(&sigBuf, encodedSig)
	if err != nil {
		return nil, domain.ErrCursorInvalid
	}

	payloadJSON, err := decodeBase64URL(encodedPayload)
	if err != nil {
		return nil, domain.ErrCursorInvalid
	}

	if !c.verifyHMAC(givenSig, payloadJSON) {
		return nil, domain.ErrCursorInvalid
	}

	return decodeCursorPayloadStrict(payloadJSON)
}

func (c *CursorCodec) verifyCursorAt(
	tokenStr string,
	authenticatedSubject string,
	currentScopeHash string,
	nowUnix int64,
	expectedQueryHash ...string,
) (*CursorPayload, error) {
	tokenStr = strings.TrimSpace(tokenStr)
	if tokenStr == "" {
		return nil, domain.ErrCursorInvalid
	}

	encodedPayload, encodedSig, ok := splitCursorToken(tokenStr)
	if !ok {
		return nil, domain.ErrCursorInvalid
	}

	payload, err := c.verifySignedCursorPayload(encodedPayload, encodedSig)
	if err != nil {
		return nil, err
	}

	if nowUnix > payload.ExpiresAt {
		return nil, domain.ErrCursorExpired
	}

	if strings.TrimSpace(authenticatedSubject) == "" || payload.SubjectID != authenticatedSubject {
		return nil, domain.ErrCrossUserCursorReplay
	}

	if currentScopeHash != "" && payload.ScopeHash != currentScopeHash {
		return nil, domain.ErrAuthRevokedMidSession
	}

	if len(expectedQueryHash) > 0 && (payload.QueryHash == "" || payload.QueryHash != expectedQueryHash[0]) {
		return nil, domain.ErrCursorInvalid
	}

	return payload, nil
}

func (c *CursorCodec) VerifyCursor(
	tokenStr string,
	authenticatedSubject string,
	currentScopeHash string,
	expectedQueryHash ...string,
) (*CursorPayload, error) {
	return c.verifyCursorAt(tokenStr, authenticatedSubject, currentScopeHash, time.Now().Unix(), expectedQueryHash...)
}

func (c *CursorCodec) VerifyCursorForClose(tokenStr, expectedSubject string) (string, error) {
	payload, err := c.VerifyCursor(tokenStr, expectedSubject, "")
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(payload.PITID) == "" {
		return "", domain.ErrCursorInvalid
	}
	return payload.PITID, nil
}
