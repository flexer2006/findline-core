package query

import (
	"cmp"
	jsonv2 "encoding/json/v2"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"

	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
)

const (
	esFieldTimestamp      = "@timestamp"
	apiFieldTimestamp     = "timestamp"
	esFieldEventID        = "event_id"
	esFieldLogicalIndexID = "logical_index_id"
	esFieldService        = "service"
	esFieldEventCode      = "event_code"
	esFieldSeverity       = "severity"
	esFieldTenantID       = "tenant_id"
	esFieldHost           = "host"
	esFieldTraceID        = "trace_id"
	esFieldMessage        = "message"
	esFieldMessageBoost   = "message^1.0"
	esFieldMessageRaw     = "message.raw^2.0"
	esFieldMessageRU      = "message.ru"
	esFieldMessageEN      = "message.en"

	timelineAggKey      = "timeline"
	timelineMinDocCount = 0
	defaultTimelineTZ   = "UTC"

	facetAggSuffix = "_facet"

	boostExactEventCode = 5.0
	boostExactService   = 2.0
	minShouldMatchCount = 1

	queryModeStandard          = "standard"
	queryModeFuzzy             = "fuzzy"
	queryModePrefix            = "prefix"
	multiMatchOperatorAnd      = "and"
	multiMatchTypePhrasePrefix = "phrase_prefix"
	fuzzyFuzzinessAuto         = "AUTO:4,7"
	fuzzyPrefixLength          = 2
	fuzzyMaxExpansions         = 50

	sortOrderAsc  = "asc"
	sortOrderDesc = "desc"
	sortStackCap  = 8
	dslBaseMapCap = 8

	maxExplicitStreamTargets = 64
	maxSortFields            = 3
	maxFilterTerms           = 20
	maxFacetFields           = 10

	highlightPreTag            = "<em>"
	highlightPostTag           = "</em>"
	highlightFragmentSize      = 150
	highlightNumberOfFragments = 3

	suggestPlaceholder = "{{suggestion}}"
)

type facetSpec struct {
	field, aggName string
}

var (
	allowedFacets = map[string]facetSpec{
		esFieldService:   {field: esFieldService, aggName: esFieldService + facetAggSuffix},
		esFieldEventCode: {field: esFieldEventCode, aggName: esFieldEventCode + facetAggSuffix},
		esFieldSeverity:  {field: esFieldSeverity, aggName: esFieldSeverity + facetAggSuffix},
		esFieldTenantID:  {field: esFieldTenantID, aggName: esFieldTenantID + facetAggSuffix},
		esFieldHost:      {field: esFieldHost, aggName: esFieldHost + facetAggSuffix},
	}

	multiMatchMessageFields any = [...]string{
		esFieldMessageBoost,
		esFieldMessageRaw,
		esFieldMessageRU,
		esFieldMessageEN,
	}

	highlightPreTags  any = [...]string{highlightPreTag}
	highlightPostTags any = [...]string{highlightPostTag}
)

func NormalizeSearchQuery(q string) string {
	return norm.NFC.String(q)
}

func normalizeQueryMode(mode string) string {
	m := strings.ToLower(strings.TrimSpace(mode))
	if m == "" {
		return queryModeStandard
	}
	return m
}

func targetEventStreams(effectiveIndices []string) (streams []string, fallbackWildcard bool) {
	if len(effectiveIndices) > maxExplicitStreamTargets {
		return []string{domain.EventIndexPattern}, true
	}
	streams = make([]string, len(effectiveIndices))
	for i, id := range effectiveIndices {
		streams[i] = domain.EventIndexPrefix + id
	}
	return streams, false
}

func formatPITKeepAlive(d time.Duration) string {
	if d <= 0 {
		d = config.DefaultPITKeepAlive
	}
	if d >= time.Minute && d%time.Minute == 0 {
		return fmt.Sprintf("%dm", int(d/time.Minute))
	}
	return fmt.Sprintf("%ds", max(1, int(d.Seconds())))
}

func sortedStringsView(values []string) []string {
	if len(values) <= 1 || slices.IsSorted(values) {
		return values
	}
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	return sorted
}

type Builder struct {
	timeoutStr      string
	pitKeepAliveStr string
	limits          config.SearchLimits
	pitKeepAlive    time.Duration
}

func NewBuilder(limits config.SearchLimits, pitKeepAlive ...time.Duration) *Builder {
	limits = limits.WithDefaults()
	keepAlive := config.DefaultPITKeepAlive
	if len(pitKeepAlive) > 0 && pitKeepAlive[0] > 0 {
		keepAlive = pitKeepAlive[0]
	}
	return new(Builder{
		timeoutStr:      fmt.Sprintf("%dms", limits.QueryTimeout.Milliseconds()),
		pitKeepAliveStr: formatPITKeepAlive(keepAlive),
		limits:          limits,
		pitKeepAlive:    keepAlive,
	})
}

func validateTimeRangeBounds(tr *TimeRange) (from, to time.Time, hasFrom, hasTo bool, err error) {
	if tr == nil {
		return time.Time{}, time.Time{}, false, false, nil
	}
	if tr.From != "" {
		t, parseErr := parseISO8601(tr.From)
		if parseErr != nil {
			return time.Time{}, time.Time{}, false, false, fmt.Errorf("%w: invalid time_range format: %w", domain.ErrInvalidQuery, parseErr)
		}
		from = t
		hasFrom = true
	}
	if tr.To != "" {
		t, parseErr := parseISO8601(tr.To)
		if parseErr != nil {
			return time.Time{}, time.Time{}, false, false, fmt.Errorf("%w: invalid time_range format: %w", domain.ErrInvalidQuery, parseErr)
		}
		to = t
		hasTo = true
	}
	if hasFrom && hasTo && to.Before(from) {
		return time.Time{}, time.Time{}, false, false, fmt.Errorf("%w: time range 'to' cannot be before 'from'", domain.ErrInvalidQuery)
	}
	return from, to, hasFrom, hasTo, nil
}

func validateFilterBounds(filters SearchFilters) (from, to time.Time, hasFrom, hasTo bool, err error) {
	for _, tf := range [...]struct {
		name   string
		values []string
	}{
		{values: filters.Service, name: esFieldService},
		{values: filters.EventCode, name: esFieldEventCode},
		{values: filters.Severity, name: esFieldSeverity},
		{values: filters.Host, name: esFieldHost},
	} {
		if len(tf.values) > maxFilterTerms {
			return time.Time{}, time.Time{}, false, false, fmt.Errorf(
				"%w: filter %s item count %d exceeds maximum %d",
				domain.ErrInvalidFilterSpec, tf.name, len(tf.values), maxFilterTerms,
			)
		}
	}
	return validateTimeRangeBounds(filters.TimeRange)
}

func validateSortAndFacets(req *SearchRequest, limits config.SearchLimits) error {
	var sortBuf [maxSortFields]SortField
	if _, _, err := normalizeSortFieldsInto(sortBuf[:0], req.Sort); err != nil {
		return err
	}
	maxFacets := min(limits.MaxFacetBuckets, maxFacetFields)
	if len(req.Facets) > maxFacets {
		return fmt.Errorf("%w: requested facets count %d exceeds maximum %d",
			domain.ErrInvalidFilterSpec, len(req.Facets), maxFacets)
	}
	for _, facet := range req.Facets {
		if _, ok := allowedFacets[facet]; !ok {
			return fmt.Errorf("%w: unsupported facet %q", domain.ErrInvalidFilterSpec, facet)
		}
	}
	return nil
}

func (b *Builder) validateTimelineBounds(tl *TimelineSpec, from, to time.Time, hasFrom, hasTo bool) error {
	spec, ok := domain.LookupTimelineInterval(tl.Interval)
	if !ok {
		return fmt.Errorf("%w: unsupported timeline interval %q", domain.ErrInvalidTimeline, tl.Interval)
	}

	if tz := strings.TrimSpace(tl.TimeZone); tz != "" {
		if _, tzErr := time.LoadLocation(tz); tzErr != nil {
			return fmt.Errorf("%w: invalid timeline time_zone %q", domain.ErrInvalidQuery, tl.TimeZone)
		}
	}

	if !hasFrom || !hasTo {
		return fmt.Errorf("%w: timeline interval %q requires bounded time_range with both 'from' and 'to'",
			domain.ErrInvalidFilterSpec, tl.Interval)
	}

	if spec.Duration > 0 {
		buckets := to.Sub(from) / spec.Duration
		if buckets > time.Duration(b.limits.MaxTimelineBuckets) {
			return fmt.Errorf("%w: timeline intervals (%d) exceed maximum permitted (%d)",
				domain.ErrInvalidFilterSpec, buckets, b.limits.MaxTimelineBuckets)
		}
	}
	return nil
}

func (b *Builder) ValidateBounds(req *SearchRequest) error {
	_, err := b.validateBounds(req)
	return err
}

func (b *Builder) validateBounds(req *SearchRequest) (string, error) {
	if req == nil {
		return "", fmt.Errorf("%w: search request is nil", domain.ErrInvalidQuery)
	}

	if !utf8.ValidString(req.Query) {
		return "", fmt.Errorf("%w: query contains invalid UTF-8", domain.ErrInvalidQuery)
	}

	normQuery := NormalizeSearchQuery(req.Query)
	if runeCount := utf8.RuneCountInString(normQuery); runeCount > b.limits.MaxQueryLength {
		return "", fmt.Errorf("%w: query length %d exceeds maximum %d",
			domain.ErrInvalidQuery, runeCount, b.limits.MaxQueryLength)
	}

	if req.Pagination != nil {
		if req.Pagination.Size < 0 {
			return "", fmt.Errorf("%w: requested page size %d cannot be negative",
				domain.ErrInvalidQuery, req.Pagination.Size)
		}
		if req.Pagination.Size > b.limits.MaxPageSize {
			return "", fmt.Errorf("%w: requested page size %d exceeds maximum %d",
				domain.ErrInvalidQuery, req.Pagination.Size, b.limits.MaxPageSize)
		}
	}

	if err := validateSortAndFacets(req, b.limits); err != nil {
		return "", err
	}

	fromTime, toTime, hasFrom, hasTo, err := validateFilterBounds(req.Filters)
	if err != nil {
		return "", err
	}

	if req.Timeline != nil {
		if tlErr := b.validateTimelineBounds(req.Timeline, fromTime, toTime, hasFrom, hasTo); tlErr != nil {
			return "", tlErr
		}
	}

	return normQuery, nil
}

func countFilterClauses(filters SearchFilters, trimmedTrace, trimmedTenant string) int {
	n := 1
	if filters.TimeRange != nil && (filters.TimeRange.From != "" || filters.TimeRange.To != "") {
		n++
	}
	for _, values := range [...][]string{filters.Service, filters.EventCode, filters.Severity, filters.Host} {
		if len(values) > 0 {
			n++
		}
	}
	for _, value := range [...]string{trimmedTrace, trimmedTenant} {
		if value != "" {
			n++
		}
	}
	return n
}

func buildFilterClauses(filters SearchFilters, effectiveIndices []string) []map[string]any {
	trimmedTrace := strings.TrimSpace(filters.TraceID)
	trimmedTenant := strings.TrimSpace(filters.TenantID)
	filterClauses := make([]map[string]any, 0, countFilterClauses(filters, trimmedTrace, trimmedTenant))

	filterClauses = append(filterClauses, map[string]any{
		"terms": map[string]any{
			esFieldLogicalIndexID: sortedStringsView(effectiveIndices),
		},
	})

	if filters.TimeRange != nil && (filters.TimeRange.From != "" || filters.TimeRange.To != "") {
		rangeBounds := make(map[string]any, 2)
		if filters.TimeRange.From != "" {
			rangeBounds["gte"] = filters.TimeRange.From
		}
		if filters.TimeRange.To != "" {
			rangeBounds["lte"] = filters.TimeRange.To
		}
		filterClauses = append(filterClauses, map[string]any{
			"range": map[string]any{
				esFieldTimestamp: rangeBounds,
			},
		})
	}

	for _, tf := range [...]struct {
		field  string
		values []string
	}{
		{values: filters.Service, field: esFieldService},
		{values: filters.EventCode, field: esFieldEventCode},
		{values: filters.Severity, field: esFieldSeverity},
		{values: filters.Host, field: esFieldHost},
	} {
		filterClauses = appendTermsFilter(filterClauses, tf.field, tf.values)
	}

	for _, term := range [...]struct {
		field, value string
	}{
		{field: esFieldTraceID, value: trimmedTrace},
		{field: esFieldTenantID, value: trimmedTenant},
	} {
		if term.value != "" {
			filterClauses = append(filterClauses, map[string]any{
				"term": map[string]any{term.field: term.value},
			})
		}
	}
	return filterClauses
}

func appendTermsFilter(clauses []map[string]any, field string, values []string) []map[string]any {
	if len(values) == 0 {
		return clauses
	}
	return append(clauses, map[string]any{
		"terms": map[string]any{field: sortedStringsView(values)},
	})
}

func buildMustQuery(trimmedQuery, queryMode string) []map[string]any {
	if trimmedQuery == "" {
		return nil
	}

	multiMatch := map[string]any{
		"query":    trimmedQuery,
		"fields":   multiMatchMessageFields,
		"operator": multiMatchOperatorAnd,
	}

	switch normalizeQueryMode(queryMode) {
	case queryModeFuzzy:
		multiMatch["fuzziness"] = fuzzyFuzzinessAuto
		multiMatch["prefix_length"] = fuzzyPrefixLength
		multiMatch["max_expansions"] = fuzzyMaxExpansions
	case queryModePrefix:
		multiMatch["type"] = multiMatchTypePhrasePrefix
	}

	shouldClauses := []map[string]any{
		{
			"term": map[string]any{
				esFieldEventCode: map[string]any{
					"value": trimmedQuery,
					"boost": boostExactEventCode,
				},
			},
		},
		{
			"term": map[string]any{
				esFieldService: map[string]any{
					"value": trimmedQuery,
					"boost": boostExactService,
				},
			},
		},
		{
			"multi_match": multiMatch,
		},
	}

	return []map[string]any{
		{
			"bool": map[string]any{
				"should":               shouldClauses,
				"minimum_should_match": minShouldMatchCount,
			},
		},
	}
}

func (b *Builder) buildAggregations(req *SearchRequest) map[string]any {
	if len(req.Facets) == 0 && req.Timeline == nil {
		return nil
	}
	aggCap := len(req.Facets)
	if req.Timeline != nil {
		aggCap++
	}
	aggs := make(map[string]any, aggCap)

	facetSize := min(b.limits.MaxFacetBuckets, config.DefaultSearchMaxFacetBuckets)
	for _, facet := range req.Facets {
		spec, ok := allowedFacets[facet]
		if !ok {
			continue
		}
		aggs[spec.aggName] = map[string]any{
			"terms": map[string]any{
				"field": spec.field,
				"size":  facetSize,
			},
		}
	}

	if req.Timeline != nil {
		histogram := map[string]any{
			"field":          esFieldTimestamp,
			"fixed_interval": req.Timeline.Interval,
			"time_zone":      cmp.Or(strings.TrimSpace(req.Timeline.TimeZone), defaultTimelineTZ),
			"min_doc_count":  timelineMinDocCount,
		}

		if req.Filters.TimeRange != nil && req.Filters.TimeRange.From != "" && req.Filters.TimeRange.To != "" {
			histogram["extended_bounds"] = map[string]any{
				"min": req.Filters.TimeRange.From,
				"max": req.Filters.TimeRange.To,
			}
		}

		aggs[timelineAggKey] = map[string]any{
			"date_histogram": histogram,
		}
	}
	return aggs
}

func normalizeSortFieldsInto(dst, sortReq []SortField) (normalized []SortField, hasTimestamp bool, err error) {
	if len(sortReq) > maxSortFields {
		return nil, false, fmt.Errorf("%w: sort fields count %d exceeds maximum %d",
			domain.ErrInvalidQuery, len(sortReq), maxSortFields)
	}
	if len(sortReq) == 0 {
		return dst[:0], false, nil
	}
	normalized = slices.Grow(dst[:0], len(sortReq))
	for _, s := range sortReq {
		var field string
		switch strings.TrimSpace(s.Field) {
		case esFieldTimestamp, apiFieldTimestamp:
			field = esFieldTimestamp
			hasTimestamp = true
		case esFieldSeverity:
			field = esFieldSeverity
		default:
			return nil, false, fmt.Errorf("%w: unsupported sort field %q", domain.ErrInvalidQuery, s.Field)
		}

		order := strings.ToLower(strings.TrimSpace(s.Order))
		if order == "" {
			order = sortOrderDesc
		}
		if order != sortOrderAsc && order != sortOrderDesc {
			return nil, false, fmt.Errorf("%w: unsupported sort order %q", domain.ErrInvalidQuery, s.Order)
		}
		normalized = append(normalized, SortField{Field: field, Order: order})
	}
	return normalized, hasTimestamp, nil
}

func buildSortDSL(sortReq []SortField) []map[string]any {
	if len(sortReq) == 0 {
		return []map[string]any{
			{esFieldTimestamp: map[string]any{"order": sortOrderDesc}},
			{esFieldEventID: map[string]any{"order": sortOrderAsc}},
		}
	}

	var stackBuf [sortStackCap]SortField
	normalizedSort, hasTimestampSort, err := normalizeSortFieldsInto(stackBuf[:0], sortReq)
	if err != nil {
		return []map[string]any{
			{esFieldTimestamp: map[string]any{"order": sortOrderDesc}},
			{esFieldEventID: map[string]any{"order": sortOrderAsc}},
		}
	}

	if !hasTimestampSort {
		normalizedSort = append(normalizedSort, SortField{Field: esFieldTimestamp, Order: sortOrderDesc})
	}
	normalizedSort = append(normalizedSort, SortField{Field: esFieldEventID, Order: sortOrderAsc})

	sortList := make([]map[string]any, 0, len(normalizedSort))
	for _, s := range normalizedSort {
		sortList = append(sortList, map[string]any{
			s.Field: map[string]any{"order": s.Order},
		})
	}
	return sortList
}

func buildFilteredSuggestDSL(trimmedQuery string, filterClauses []map[string]any) map[string]any {
	return map[string]any{
		"text": trimmedQuery,
		"message_suggest": map[string]any{
			"phrase": map[string]any{
				"field": esFieldMessage,
				"collate": map[string]any{
					"query": map[string]any{
						"source": map[string]any{
							"bool": map[string]any{
								"filter": filterClauses,
								"must": []map[string]any{
									{
										"match": map[string]any{
											esFieldMessage: suggestPlaceholder,
										},
									},
								},
							},
						},
					},
					"prune": true,
				},
			},
		},
	}
}

func (b *Builder) BuildQueryDSL(
	req *SearchRequest,
	effectiveIndices []string,
	pitID string,
	searchAfter []any,
) (map[string]any, error) {
	normQuery, err := b.validateBounds(req)
	if err != nil {
		return nil, err
	}
	return b.buildQueryDSLNormalized(req, normQuery, effectiveIndices, pitID, searchAfter)
}

func (b *Builder) buildQueryDSLNormalized(
	req *SearchRequest,
	normQuery string,
	effectiveIndices []string,
	pitID string,
	searchAfter []any,
) (map[string]any, error) {
	if len(effectiveIndices) == 0 {
		return nil, domain.ErrAccessDenied
	}

	size := b.limits.DefaultPageSize
	if req.Pagination != nil && req.Pagination.Size > 0 {
		size = min(req.Pagination.Size, b.limits.MaxPageSize)
	}

	filterClauses := buildFilterClauses(req.Filters, effectiveIndices)
	boolQuery := map[string]any{
		"filter": filterClauses,
	}

	trimmedQuery := strings.TrimSpace(normQuery)
	if mustQuery := buildMustQuery(trimmedQuery, req.QueryMode); mustQuery != nil {
		boolQuery["must"] = mustQuery
	}

	dsl := make(map[string]any, dslBaseMapCap)
	dsl["timeout"] = b.timeoutStr
	dsl["track_total_hits"] = true
	dsl["size"] = size
	dsl["query"] = map[string]any{
		"bool": boolQuery,
	}

	if aggs := b.buildAggregations(req); len(aggs) > 0 {
		dsl["aggs"] = aggs
	}

	if req.Highlight {
		dsl["highlight"] = map[string]any{
			"fields": map[string]any{
				esFieldMessage: map[string]any{
					"pre_tags":            highlightPreTags,
					"post_tags":           highlightPostTags,
					"fragment_size":       highlightFragmentSize,
					"number_of_fragments": highlightNumberOfFragments,
				},
			},
		}
	}

	if req.Suggestions && trimmedQuery != "" && len(effectiveIndices) <= maxExplicitStreamTargets {
		dsl["suggest"] = buildFilteredSuggestDSL(trimmedQuery, filterClauses)
	}

	dsl["sort"] = buildSortDSL(req.Sort)

	if pitID != "" {
		dsl["pit"] = map[string]any{
			"id":         pitID,
			"keep_alive": b.pitKeepAliveStr,
		}
	}

	if len(searchAfter) > 0 {
		dsl["search_after"] = searchAfter
	}

	return dsl, nil
}

func (b *Builder) BuildQueryJSON(
	req *SearchRequest,
	effectiveIndices []string,
	pitID string,
	searchAfter []any,
) ([]byte, error) {
	dsl, err := b.BuildQueryDSL(req, effectiveIndices, pitID, searchAfter)
	if err != nil {
		return nil, err
	}
	return jsonv2.Marshal(dsl)
}

func (b *Builder) buildQueryJSONNormalized(
	req *SearchRequest,
	normQuery string,
	effectiveIndices []string,
	pitID string,
	searchAfter []any,
) ([]byte, error) {
	dsl, err := b.buildQueryDSLNormalized(req, normQuery, effectiveIndices, pitID, searchAfter)
	if err != nil {
		return nil, err
	}
	return jsonv2.Marshal(dsl)
}

func parseISO8601(s string) (time.Time, error) {
	if len(s) >= 20 && s[len(s)-1] == 'Z' {
		if t, err := domain.ParseUTCTime(s); err == nil {
			return t, nil
		}
	}
	return time.Parse(time.RFC3339Nano, s)
}
