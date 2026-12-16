package query

type SearchRequest struct {
	Filters     SearchFilters `json:"filters,omitzero"`
	Timeline    *TimelineSpec `json:"timeline,omitempty"`
	Pagination  *PageRequest  `json:"pagination,omitempty"`
	Query       string        `json:"query"`
	QueryMode   string        `json:"query_mode,omitempty"`
	Facets      []string      `json:"facets,omitempty"`
	Sort        []SortField   `json:"sort,omitempty"`
	Highlight   bool          `json:"highlight,omitzero"`
	Suggestions bool          `json:"suggestions,omitzero"`
}

type SearchFilters struct {
	TimeRange      *TimeRange `json:"time_range,omitempty"`
	TraceID        string     `json:"trace_id,omitempty"`
	TenantID       string     `json:"tenant_id,omitempty"`
	LogicalIndexID string     `json:"logical_index_id,omitempty"`
	Service        []string   `json:"service,omitempty"`
	EventCode      []string   `json:"event_code,omitempty"`
	Severity       []string   `json:"severity,omitempty"`
	Host           []string   `json:"host,omitempty"`
}

func (f SearchFilters) IsEmpty() bool {
	return f.TimeRange == nil &&
		f.TraceID == "" &&
		f.TenantID == "" &&
		f.LogicalIndexID == "" &&
		len(f.Service) == 0 &&
		len(f.EventCode) == 0 &&
		len(f.Severity) == 0 &&
		len(f.Host) == 0
}

type TimeRange struct {
	From string `json:"from,omitempty"`
	To   string `json:"to,omitempty"`
}

type TimelineSpec struct {
	Interval string `json:"interval"`
	TimeZone string `json:"time_zone,omitempty"`
}

type SortField struct {
	Field string `json:"field"`
	Order string `json:"order"`
}

type PageRequest struct {
	PITID       string `json:"pit_id,omitempty"`
	CursorToken string `json:"cursor_token,omitempty"`
	SearchAfter []any  `json:"search_after,omitempty"`
	Size        int    `json:"size,omitzero"`
}

type ShardStatus struct {
	Total      int `json:"total"`
	Successful int `json:"successful"`
	Skipped    int `json:"skipped"`
	Failed     int `json:"failed"`
}

type SearchResponse struct {
	Facets      map[string][]FacetBucket `json:"facets,omitempty"`
	Pagination  *PageResponse            `json:"pagination,omitempty"`
	ShardStatus *ShardStatus             `json:"shard_status,omitempty"`
	Total       TotalHits                `json:"total"`
	Hits        []SearchHit              `json:"hits"`
	Timeline    []TimelineBucket         `json:"timeline,omitempty"`
	Suggestions []Suggestion             `json:"suggestions,omitempty"`
	TookMS      int64                    `json:"took_ms"`
	TimedOut    bool                     `json:"timed_out"`
	IsPartial   bool                     `json:"is_partial"`
}

type TotalHits struct {
	Relation string `json:"relation"`
	Value    int64  `json:"value"`
}

type SearchHit struct {
	Payload        map[string]any      `json:"payload,omitempty"`
	Highlights     map[string][]string `json:"highlights,omitempty"`
	Message        string              `json:"message"`
	Service        string              `json:"service"`
	Severity       string              `json:"severity"`
	EventID        string              `json:"event_id"`
	LogicalIndexID string              `json:"logical_index_id"`
	Host           string              `json:"host,omitempty"`
	TraceID        string              `json:"trace_id,omitempty"`
	Timestamp      string              `json:"timestamp"`
	TenantID       string              `json:"tenant_id"`
	EventCode      string              `json:"event_code"`
	Sort           []any               `json:"sort,omitempty"`
	Score          float64             `json:"score,omitzero"`
}

type FacetBucket struct {
	Key   string `json:"key"`
	Count int64  `json:"count"`
}

type TimelineBucket struct {
	Timestamp string `json:"timestamp"`
	Count     int64  `json:"count"`
}

type Suggestion struct {
	OriginalTerm  string  `json:"original_term"`
	SuggestedTerm string  `json:"suggested_term"`
	Score         float64 `json:"score"`
}

type PageResponse struct {
	CursorToken     string `json:"cursor_token,omitempty"`
	PITID           string `json:"pit_id,omitempty"`
	NextSearchAfter []any  `json:"next_search_after,omitempty"`
	HasMore         bool   `json:"has_more"`
}

type ClosePITRequest struct {
	CursorToken string `json:"cursor_token,omitempty"`
	PITID       string `json:"pit_id,omitempty"`
}

type ClosePITResponse struct {
	PITID   string `json:"pit_id,omitempty"`
	FreedAt string `json:"freed_at,omitempty"`
	Message string `json:"message,omitempty"`
	Closed  bool   `json:"closed"`
}
