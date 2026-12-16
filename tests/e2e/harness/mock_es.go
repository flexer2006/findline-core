package harness

import (
	"bytes"
	"cmp"
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"uuid"

	"github.com/elastic/go-elasticsearch/v9/esapi"

	"github.com/flexer2006/findline-core/internal/app"
	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/ingest"
	"github.com/flexer2006/findline-core/internal/query"
)

const (
	mockBulkTookMS    = 15
	mockSearchTookMS  = 5
	hourPrefixLength  = 13
	hourBucketSuffix  = ":00:00Z"
	pitIDPrefix       = "tok-pit-"
	facetAggSuffix    = "_facet"
	timelineAggKey    = "timeline"
	highlightPreTag   = "<em>"
	highlightPostTag  = "</em>"
	defaultTotalRel   = "eq"
	esBulkActionKey   = "create"
	esTimestampField  = "@timestamp"
	esRefreshTrue     = "true"
	maxSuggestOptions = 10
)

var (
	_ ingest.BulkClient = (*MockES)(nil)
	_ query.ESClient    = (*MockES)(nil)
	_ app.Pinger        = (*MockES)(nil)

	allowedESDocFields = map[string]struct{}{
		esTimestampField:   {},
		"ingested_at":      {},
		"event_id":         {},
		"logical_index_id": {},
		"tenant_id":        {},
		"service":          {},
		"event_code":       {},
		"severity":         {},
		"message":          {},
		"payload":          {},
		"host":             {},
		"trace_id":         {},
		"schema_version":   {},
	}
)

type MockES struct {
	pingErr           error
	searchErr         error
	pitContexts       map[string][]map[string]any
	searchInterceptor func(ctx context.Context, dsl map[string]any) error
	bulkItemErrMsg    string
	bulkItemErrType   string
	bulkRoutings      []string
	lastTargetIndices []string
	searchableDocs    []map[string]any
	translogDocs      []map[string]any
	lastDSLJSON       []byte
	searchCalls       atomic.Int64
	bulkCalls         atomic.Int64
	failedShards      int
	bulkItemErrStatus int
	mu                sync.RWMutex
}

func NewMockES() *MockES {
	return new(MockES{
		translogDocs:   make([]map[string]any, 0),
		searchableDocs: make([]map[string]any, 0),
		pitContexts:    make(map[string][]map[string]any),
	})
}

func (m *MockES) Ping(ctx context.Context) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return m.pingErr
}

func validateStrictBulkDoc(doc map[string]any) (errType, reason string, ok bool) {
	for field := range doc {
		if _, allowed := allowedESDocFields[field]; !allowed {
			return "strict_dynamic_mapping_exception",
				fmt.Sprintf("mapping set to strict, dynamic introduction of [%s] within [_doc] is not allowed", field),
				false
		}
	}
	ts, hasTS := doc[esTimestampField].(string)
	if !hasTS || strings.TrimSpace(ts) == "" {
		return "mapper_parsing_exception", "missing required field [@timestamp]", false
	}
	if rawPayload, hasPayload := doc["payload"]; hasPayload && rawPayload != nil {
		payloadMap, isObj := rawPayload.(map[string]any)
		if !isObj {
			return "mapper_parsing_exception", "field [payload] must be a JSON object", false
		}
		for k, v := range payloadMap {
			if !domain.IsScalarValue(v) {
				return "mapper_parsing_exception",
					fmt.Sprintf("payload field [%s] contains non-scalar value (%T)", k, v),
					false
			}
		}
	}
	return "", "", true
}

func formatBulkItemError(docID string, status int, errType, reason string) string {
	return fmt.Sprintf(
		`{"create":{"_id":%q,"status":%d,"error":{"type":%q,"reason":%q}}}`,
		docID, status, errType, reason,
	)
}

func (m *MockES) Bulk(ctx context.Context, body io.Reader, _, refresh string) (*esapi.Response, error) {
	m.bulkCalls.Add(1)

	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	bodyBytes, err := io.ReadAll(body)
	if err != nil {
		return nil, err
	}

	lines := strings.Split(strings.TrimSpace(string(bodyBytes)), "\n")
	items := make([]string, 0, len(lines)/2)
	hasErrors := false

	m.mu.Lock()
	defer m.mu.Unlock()

	for i := 0; i+1 < len(lines); i += 2 {
		var action map[string]map[string]any
		if actionErr := jsonv2.Unmarshal([]byte(lines[i]), &action); actionErr != nil {
			return nil, fmt.Errorf("mock ES bulk action unmarshal failed: %w", actionErr)
		}
		createMeta := action[esBulkActionKey]
		docID := fmt.Sprintf("%v", createMeta["_id"])

		if m.bulkItemErrStatus != 0 {
			hasErrors = true
			items = append(items, formatBulkItemError(docID, m.bulkItemErrStatus, m.bulkItemErrType, m.bulkItemErrMsg))
			continue
		}

		routing, hasRouting := createMeta["routing"].(string)
		if !hasRouting || strings.TrimSpace(routing) == "" {
			hasErrors = true
			items = append(items, formatBulkItemError(docID, http.StatusBadRequest, "routing_missing_exception", "routing is required"))
			continue
		}

		var doc map[string]any
		if docErr := jsonv2.Unmarshal([]byte(lines[i+1]), &doc); docErr != nil {
			return nil, fmt.Errorf("mock ES bulk doc unmarshal failed: %w", docErr)
		}
		if errType, reason, valid := validateStrictBulkDoc(doc); !valid {
			hasErrors = true
			items = append(items, formatBulkItemError(docID, http.StatusBadRequest, errType, reason))
			continue
		}

		m.bulkRoutings = append(m.bulkRoutings, routing)
		m.translogDocs = append(m.translogDocs, doc)
		if refresh == esRefreshTrue {
			m.searchableDocs = append(m.searchableDocs, doc)
		}

		items = append(items, fmt.Sprintf(`{"create":{"_id":%q,"status":%d,"result":"created"}}`, docID, http.StatusCreated))
	}

	respJSON := fmt.Sprintf(`{"took":%d,"errors":%t,"items":[%s]}`, mockBulkTookMS, hasErrors, strings.Join(items, ","))
	return new(esapi.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader(respJSON)),
	}), nil
}

func (m *MockES) Refresh() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.searchableDocs = slices.Clone(m.translogDocs)
}

func filterDocsByTargetIndices(docs []map[string]any, targetIndices []string) []map[string]any {
	if len(targetIndices) == 0 || slices.Contains(targetIndices, domain.EventIndexPattern) {
		return slices.Clone(docs)
	}
	out := make([]map[string]any, 0, len(docs))
	for _, doc := range docs {
		stream := domain.EventIndexPrefix + fmt.Sprintf("%v", doc["logical_index_id"])
		if slices.Contains(targetIndices, stream) {
			out = append(out, doc)
		}
	}
	return out
}

func (m *MockES) OpenPointInTime(ctx context.Context, index []string, _ time.Duration) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if m.searchErr != nil {
		return "", m.searchErr
	}
	m.lastTargetIndices = slices.Clone(index)
	pitID := pitIDPrefix + uuid.New().String()
	m.pitContexts[pitID] = filterDocsByTargetIndices(m.searchableDocs, index)
	return pitID, nil
}

func (m *MockES) ClosePointInTime(ctx context.Context, pitID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if _, ok := m.pitContexts[pitID]; !ok {
		return fmt.Errorf("search_context_missing_exception (404): %w", query.ErrPITNotFound)
	}
	delete(m.pitContexts, pitID)
	return nil
}

type filterConstraints struct {
	fieldSets map[string][]string
	timeGTE   string
	timeLTE   string
}

func intersectStrings(existing, clause []string) []string {
	return slices.DeleteFunc(slices.Clone(existing), func(v string) bool {
		return !slices.Contains(clause, v)
	})
}

func (fc *filterConstraints) addFieldClause(field string, vals []string) {
	if existing, exists := fc.fieldSets[field]; exists {
		fc.fieldSets[field] = intersectStrings(existing, vals)
		return
	}
	fc.fieldSets[field] = slices.Clone(vals)
}

func extractTermValue(raw any) string {
	if m, ok := raw.(map[string]any); ok {
		return fmt.Sprintf("%v", m["value"])
	}
	return fmt.Sprintf("%v", raw)
}

func extractFilterConstraints(dsl map[string]any) filterConstraints {
	fc := filterConstraints{fieldSets: make(map[string][]string)}
	q, ok := dsl["query"].(map[string]any)
	if !ok {
		return fc
	}
	b, ok := q["bool"].(map[string]any)
	if !ok {
		return fc
	}
	filters, ok := b["filter"].([]any)
	if !ok {
		return fc
	}

	for _, f := range filters {
		fMap, isMap := f.(map[string]any)
		if !isMap {
			continue
		}
		if terms, hasTerms := fMap["terms"].(map[string]any); hasTerms {
			for field, rawList := range terms {
				list, isList := rawList.([]any)
				if !isList {
					continue
				}
				vals := make([]string, 0, len(list))
				for _, item := range list {
					vals = append(vals, fmt.Sprintf("%v", item))
				}
				fc.addFieldClause(field, vals)
			}
		}
		if term, hasTerm := fMap["term"].(map[string]any); hasTerm {
			for field, rawVal := range term {
				fc.addFieldClause(field, []string{extractTermValue(rawVal)})
			}
		}
		if rng, hasRange := fMap["range"].(map[string]any); hasRange {
			if tsRng, hasTS := rng[esTimestampField].(map[string]any); hasTS {
				if gte, hasGTE := tsRng["gte"]; hasGTE {
					s := fmt.Sprintf("%v", gte)
					if fc.timeGTE == "" || s > fc.timeGTE {
						fc.timeGTE = s
					}
				}
				if lte, hasLTE := tsRng["lte"]; hasLTE {
					s := fmt.Sprintf("%v", lte)
					if fc.timeLTE == "" || s < fc.timeLTE {
						fc.timeLTE = s
					}
				}
			}
		}
	}
	return fc
}

func docTimestamp(doc map[string]any) string {
	if ts, ok := doc[esTimestampField].(string); ok {
		return ts
	}
	return fmt.Sprintf("%v", doc[esTimestampField])
}

func (fc *filterConstraints) matches(doc map[string]any) bool {
	indices, hasIndices := fc.fieldSets["logical_index_id"]
	if !hasIndices || len(indices) == 0 {
		return false
	}
	for field, allowed := range fc.fieldSets {
		if !slices.Contains(allowed, fmt.Sprintf("%v", doc[field])) {
			return false
		}
	}
	if fc.timeGTE != "" || fc.timeLTE != "" {
		ts := docTimestamp(doc)
		if fc.timeGTE != "" && ts < fc.timeGTE {
			return false
		}
		if fc.timeLTE != "" && ts > fc.timeLTE {
			return false
		}
	}
	return true
}

func extractQueryString(dsl map[string]any) string {
	q, ok := dsl["query"].(map[string]any)
	if !ok {
		return ""
	}
	b, ok := q["bool"].(map[string]any)
	if !ok {
		return ""
	}
	mustList, ok := b["must"].([]any)
	if !ok || len(mustList) == 0 {
		return ""
	}
	firstMust, ok := mustList[0].(map[string]any)
	if !ok {
		return ""
	}
	innerBool, ok := firstMust["bool"].(map[string]any)
	if !ok {
		return ""
	}
	shouldList, ok := innerBool["should"].([]any)
	if !ok {
		return ""
	}
	for _, item := range shouldList {
		itemMap, isMap := item.(map[string]any)
		if !isMap {
			continue
		}
		if mm, hasMM := itemMap["multi_match"].(map[string]any); hasMM {
			return fmt.Sprintf("%v", mm["query"])
		}
	}
	return ""
}

func highlightCaseInsensitive(msg, needle string) string {
	msgRunes := []rune(msg)
	needleRunes := []rune(strings.ToLower(needle))
	if len(needleRunes) == 0 || len(needleRunes) > len(msgRunes) {
		return msg
	}
	for i := 0; i <= len(msgRunes)-len(needleRunes); i++ {
		matched := true
		for j, nr := range needleRunes {
			if unicode.ToLower(msgRunes[i+j]) != nr {
				matched = false
				break
			}
		}
		if matched {
			return string(msgRunes[:i]) +
				highlightPreTag +
				string(msgRunes[i:i+len(needleRunes)]) +
				highlightPostTag +
				string(msgRunes[i+len(needleRunes):])
		}
	}
	return msg
}

func buildRequestedAggregations(dsl map[string]any, matchedDocs []map[string]any) map[string]any {
	reqAggs, ok := dsl["aggs"].(map[string]any)
	if !ok || len(reqAggs) == 0 {
		return nil
	}

	aggsMap := make(map[string]any, len(reqAggs))
	for aggName := range reqAggs {
		if aggName == timelineAggKey {
			aggsMap[timelineAggKey] = map[string]any{"buckets": buildTimelineBuckets(matchedDocs)}
			continue
		}
		if fieldName, cut := strings.CutSuffix(aggName, facetAggSuffix); cut {
			aggsMap[aggName] = map[string]any{"buckets": buildFieldBuckets(matchedDocs, fieldName)}
		}
	}
	return aggsMap
}

func buildTimelineBuckets(docs []map[string]any) []map[string]any {
	counts := make(map[string]int64)
	for _, doc := range docs {
		tsStr := docTimestamp(doc)
		if len(tsStr) >= hourPrefixLength {
			counts[tsStr[:hourPrefixLength]+hourBucketSuffix]++
		}
	}
	keys := slices.Sorted(maps.Keys(counts))

	buckets := make([]map[string]any, 0, len(keys))
	for _, k := range keys {
		buckets = append(buckets, map[string]any{
			"key_as_string": k,
			"doc_count":     counts[k],
		})
	}
	return buckets
}

func buildFieldBuckets(docs []map[string]any, field string) []map[string]any {
	type bucketKV struct {
		key   string
		count int64
	}
	counts := make(map[string]int64)
	for _, doc := range docs {
		counts[fmt.Sprintf("%v", doc[field])]++
	}
	sorted := make([]bucketKV, 0, len(counts))
	for k, c := range counts {
		sorted = append(sorted, bucketKV{key: k, count: c})
	}
	slices.SortFunc(sorted, func(a, b bucketKV) int {
		if c := cmp.Compare(b.count, a.count); c != 0 {
			return c
		}
		return cmp.Compare(a.key, b.key)
	})

	buckets := make([]map[string]any, 0, len(sorted))
	for _, b := range sorted {
		buckets = append(buckets, map[string]any{
			"key":       b.key,
			"doc_count": b.count,
		})
	}
	return buckets
}

type sortSpec struct {
	field, order string
}

func parseSortSpecs(dsl map[string]any) []sortSpec {
	rawSort, ok := dsl["sort"].([]any)
	if !ok || len(rawSort) == 0 {
		return []sortSpec{
			{field: esTimestampField, order: "desc"},
			{field: "event_id", order: "asc"},
		}
	}
	specs := make([]sortSpec, 0, len(rawSort))
	for _, entry := range rawSort {
		entryMap, isMap := entry.(map[string]any)
		if !isMap {
			continue
		}
		for field, rawDir := range entryMap {
			order := "desc"
			if dirMap, isDir := rawDir.(map[string]any); isDir {
				if o, hasOrder := dirMap["order"].(string); hasOrder && o != "" {
					order = strings.ToLower(o)
				}
			}
			specs = append(specs, sortSpec{field: field, order: order})
		}
	}
	if len(specs) == 0 {
		return []sortSpec{
			{field: esTimestampField, order: "desc"},
			{field: "event_id", order: "asc"},
		}
	}
	return specs
}

func docFieldValue(doc map[string]any, field string) string {
	if field == esTimestampField {
		return docTimestamp(doc)
	}
	return fmt.Sprintf("%v", doc[field])
}

func compareSortValues(a, b, order string) int {
	c := strings.Compare(a, b)
	if order == "desc" {
		return -c
	}
	return c
}

func compareDocs(a, b map[string]any, specs []sortSpec) int {
	for _, sp := range specs {
		if c := compareSortValues(docFieldValue(a, sp.field), docFieldValue(b, sp.field), sp.order); c != 0 {
			return c
		}
	}
	return 0
}

func compareDocToCursor(doc map[string]any, cursor []any, specs []sortSpec) int {
	n := min(len(specs), len(cursor))
	for i := range n {
		if c := compareSortValues(docFieldValue(doc, specs[i].field), fmt.Sprintf("%v", cursor[i]), specs[i].order); c != 0 {
			return c
		}
	}
	return 0
}

func buildDocSortValues(doc map[string]any, specs []sortSpec) []any {
	vals := make([]any, len(specs))
	for i, sp := range specs {
		vals[i] = docFieldValue(doc, sp.field)
	}
	return vals
}

func collectSuggestCandidates(docs []map[string]any, origText string) []string {
	seen := make(map[string]struct{})
	var candidates []string
	lowerOrig := strings.ToLower(origText)

	for _, doc := range docs {
		msg, ok := doc["message"].(string)
		if !ok {
			continue
		}
		for tok := range strings.FieldsSeq(msg) {
			if strings.EqualFold(tok, lowerOrig) {
				continue
			}
			if _, exists := seen[tok]; exists {
				continue
			}
			seen[tok] = struct{}{}
			candidates = append(candidates, tok)
			if len(candidates) >= maxSuggestOptions {
				return candidates
			}
		}
	}
	return candidates
}

func buildPhraseSuggestOptions(phraseDef map[string]any, docs []map[string]any, origText string) []map[string]any {
	candidates := collectSuggestCandidates(docs, origText)

	var (
		hasCollate, prune bool
		collateFilters    filterConstraints
	)
	if collateDef, ok := phraseDef["collate"].(map[string]any); ok {
		hasCollate = true
		if pruneVal, hasPrune := collateDef["prune"].(bool); hasPrune {
			prune = pruneVal
		}
		if qDef, hasQ := collateDef["query"].(map[string]any); hasQ {
			if srcDef, hasSrc := qDef["source"].(map[string]any); hasSrc {
				collateFilters = extractFilterConstraints(map[string]any{"query": srcDef})
			}
		}
	}

	options := make([]map[string]any, 0, len(candidates)+1)
	for _, cand := range candidates {
		opt := map[string]any{
			"text":  cand,
			"score": 0.85,
		}
		if hasCollate && prune {
			matched := false
			lowerCand := strings.ToLower(cand)
			for _, doc := range docs {
				if !collateFilters.matches(doc) {
					continue
				}
				if strings.Contains(strings.ToLower(fmt.Sprintf("%v", doc["message"])), lowerCand) {
					matched = true
					break
				}
			}
			opt["collate_match"] = matched
		}
		options = append(options, opt)
	}
	if hasCollate && prune {
		options = append(options, map[string]any{
			"text":          origText + "_decoy",
			"score":         0.99,
			"collate_match": false,
		})
	}
	return options
}

func buildSuggestionsResponse(dsl map[string]any, targetDocs []map[string]any) map[string]any {
	sugMap, ok := dsl["suggest"].(map[string]any)
	if !ok || len(sugMap) == 0 {
		return nil
	}
	globalText, hasGlobal := sugMap["text"].(string)
	if !hasGlobal {
		globalText = ""
	}
	out := make(map[string]any)

	for sugName, rawDef := range sugMap {
		if sugName == "text" {
			continue
		}
		defMap, isMap := rawDef.(map[string]any)
		if !isMap {
			continue
		}
		sugText := globalText
		if localText, hasLocal := defMap["text"].(string); hasLocal && localText != "" {
			sugText = localText
		}

		var options []map[string]any
		if phraseDef, isPhrase := defMap["phrase"].(map[string]any); isPhrase {
			options = buildPhraseSuggestOptions(phraseDef, targetDocs, sugText)
		} else if _, isTerm := defMap["term"].(map[string]any); isTerm {
			for _, cand := range collectSuggestCandidates(targetDocs, sugText) {
				options = append(options, map[string]any{
					"text":  cand,
					"score": 0.85,
				})
			}
		}

		out[sugName] = []map[string]any{
			{
				"text":    sugText,
				"offset":  0,
				"length":  len(sugText),
				"options": options,
			},
		}
	}
	return out
}

func (m *MockES) Search(ctx context.Context, body io.Reader, index []string, _ time.Duration) (*esapi.Response, error) {
	m.searchCalls.Add(1)

	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	bodyBytes, err := io.ReadAll(body)
	if err != nil {
		return nil, fmt.Errorf("mock ES read search body failed: %w", err)
	}
	var dsl map[string]any
	if err = jsonv2.Unmarshal(bodyBytes, &dsl); err != nil {
		return nil, fmt.Errorf("mock ES unmarshal search DSL failed: %w", err)
	}

	m.mu.Lock()
	searchErr := m.searchErr
	interceptor := m.searchInterceptor
	failedShards := m.failedShards
	m.lastDSLJSON = slices.Clone(bodyBytes)
	_, hasPIT := dsl["pit"].(map[string]any)
	if !hasPIT {
		m.lastTargetIndices = slices.Clone(index)
	}
	m.mu.Unlock()

	if searchErr != nil {
		return nil, searchErr
	}
	if interceptor != nil {
		if intErr := interceptor(ctx, dsl); intErr != nil {
			return nil, intErr
		}
	}

	m.mu.RLock()
	var docsToSearch []map[string]any
	var pitID string
	if pitMap, ok := dsl["pit"].(map[string]any); ok {
		pitID = fmt.Sprintf("%v", pitMap["id"])
		snapshot, found := m.pitContexts[pitID]
		if !found {
			m.mu.RUnlock()
			errJSON := fmt.Sprintf(`{"error":{"type":"search_context_missing_exception","reason":"No search context found for id [%s]"},"status":404}`, pitID)
			return new(esapi.Response{
				StatusCode: http.StatusNotFound,
				Body:       io.NopCloser(strings.NewReader(errJSON)),
			}), nil
		}
		docsToSearch = slices.Clone(snapshot)
	} else {
		docsToSearch = filterDocsByTargetIndices(m.searchableDocs, index)
	}
	m.mu.RUnlock()

	fc := extractFilterConstraints(dsl)
	filteredDocs := slices.DeleteFunc(slices.Clone(docsToSearch), func(doc map[string]any) bool {
		return !fc.matches(doc)
	})

	queryStr := extractQueryString(dsl)
	matchedDocs := filteredDocs
	if queryStr != "" && queryStr != QueryWildcard {
		lowerQ := strings.ToLower(queryStr)
		matchedDocs = slices.DeleteFunc(filteredDocs, func(doc map[string]any) bool {
			msg := strings.ToLower(fmt.Sprintf("%v", doc["message"]))
			svc := strings.ToLower(fmt.Sprintf("%v", doc["service"]))
			code := strings.ToLower(fmt.Sprintf("%v", doc["event_code"]))
			return !strings.Contains(msg, lowerQ) && !strings.Contains(svc, lowerQ) && !strings.Contains(code, lowerQ)
		})
	}

	sortSpecs := parseSortSpecs(dsl)
	slices.SortFunc(matchedDocs, func(a, b map[string]any) int {
		return compareDocs(a, b, sortSpecs)
	})

	totalValue := int64(len(matchedDocs))
	aggsMap := buildRequestedAggregations(dsl, matchedDocs)
	suggestMap := buildSuggestionsResponse(dsl, docsToSearch)

	pagedDocs := matchedDocs
	if searchAfterList, ok := dsl["search_after"].([]any); ok && len(searchAfterList) > 0 {
		pagedDocs = slices.DeleteFunc(matchedDocs, func(doc map[string]any) bool {
			return compareDocToCursor(doc, searchAfterList, sortSpecs) <= 0
		})
	}

	size := config.DefaultSearchPageSize
	if sizeVal, ok := dsl["size"].(float64); ok && sizeVal > 0 {
		size = int(sizeVal)
	}
	if len(pagedDocs) > size {
		pagedDocs = pagedDocs[:size]
	}

	_, wantHighlight := dsl["highlight"]
	hitsList := make([]map[string]any, 0, len(pagedDocs))
	for _, doc := range pagedDocs {
		hitDoc := map[string]any{
			"_id":     fmt.Sprintf("%v", doc["event_id"]),
			"_score":  1.0,
			"_source": doc,
			"sort":    buildDocSortValues(doc, sortSpecs),
		}
		if wantHighlight && queryStr != "" && queryStr != QueryWildcard {
			msg := fmt.Sprintf("%v", doc["message"])
			hitDoc["highlight"] = map[string][]string{
				"message": {highlightCaseInsensitive(msg, queryStr)},
			}
		}
		hitsList = append(hitsList, hitDoc)
	}

	responseObj := map[string]any{
		"took":      mockSearchTookMS,
		"timed_out": false,
		"_shards": map[string]any{
			"total":      1 + failedShards,
			"successful": 1,
			"skipped":    0,
			"failed":     failedShards,
		},
		"hits": map[string]any{
			"total": map[string]any{
				"value":    totalValue,
				"relation": defaultTotalRel,
			},
			"hits": hitsList,
		},
	}
	if len(aggsMap) > 0 {
		responseObj["aggregations"] = aggsMap
	}
	if len(suggestMap) > 0 {
		responseObj["suggest"] = suggestMap
	}
	if pitID != "" {
		responseObj["pit_id"] = pitID
	}

	respBytes, err := jsonv2.Marshal(responseObj)
	if err != nil {
		return nil, fmt.Errorf("mock ES marshal search response failed: %w", err)
	}
	return new(esapi.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(bytes.NewReader(respBytes)),
	}), nil
}

func (m *MockES) SetPingErr(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pingErr = err
}

func (m *MockES) SetSearchErr(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.searchErr = err
}

func (m *MockES) SetShardFailure(failed int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failedShards = failed
}

func (m *MockES) SetBulkItemError(status int, errType, reason string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.bulkItemErrStatus = status
	m.bulkItemErrType = errType
	m.bulkItemErrMsg = reason
}

func (m *MockES) SetSearchInterceptor(fn func(ctx context.Context, dsl map[string]any) error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.searchInterceptor = fn
}

func (m *MockES) LastDSL() map[string]any {
	m.mu.RLock()
	raw := slices.Clone(m.lastDSLJSON)
	m.mu.RUnlock()
	if len(raw) == 0 {
		return nil
	}
	var dsl map[string]any
	if err := jsonv2.Unmarshal(raw, &dsl); err != nil {
		return nil
	}
	return dsl
}

func (m *MockES) LastTargetIndices() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return slices.Clone(m.lastTargetIndices)
}

func (m *MockES) ActivePITCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.pitContexts)
}

func (m *MockES) BulkRoutings() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return slices.Clone(m.bulkRoutings)
}

func (m *MockES) SearchCalls() int64 {
	return m.searchCalls.Load()
}

func (m *MockES) BulkCalls() int64 {
	return m.bulkCalls.Load()
}
