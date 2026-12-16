package query

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

type rawESBucket struct {
	Key         any    `json:"key"`
	KeyAsString string `json:"key_as_string"`
	DocCount    int64  `json:"doc_count"`
}

type rawESAgg struct {
	Buckets []rawESBucket `json:"buckets"`
}

type rawESSugOpt struct {
	CollateMatch *bool   `json:"collate_match,omitempty"`
	Text         string  `json:"text"`
	Score        float64 `json:"score"`
}

type rawESSug struct {
	Text    string        `json:"text"`
	Options []rawESSugOpt `json:"options"`
}

func parseSearchAggregations(aggs map[string]rawESAgg) (map[string][]FacetBucket, []TimelineBucket) {
	if len(aggs) == 0 {
		return nil, nil
	}
	facets := make(map[string][]FacetBucket, len(aggs))
	var timeline []TimelineBucket

	for aggName, aggData := range aggs {
		if aggName == timelineAggKey {
			timeline = slices.Grow(timeline, len(aggData.Buckets))
			for _, b := range aggData.Buckets {
				ts := b.KeyAsString
				if ts == "" && b.Key != nil {
					ts = fmt.Sprintf("%v", b.Key)
				}
				timeline = append(timeline, TimelineBucket{
					Timestamp: ts,
					Count:     b.DocCount,
				})
			}
		} else if facetKey, ok := strings.CutSuffix(aggName, facetAggSuffix); ok {
			bucketList := make([]FacetBucket, 0, len(aggData.Buckets))
			for _, b := range aggData.Buckets {
				bucketList = append(bucketList, FacetBucket{
					Key:   fmt.Sprintf("%v", b.Key),
					Count: b.DocCount,
				})
			}
			facets[facetKey] = bucketList
		}
	}

	if len(timeline) > 1 {
		slices.SortFunc(timeline, func(a, b TimelineBucket) int {
			return strings.Compare(a.Timestamp, b.Timestamp)
		})
	}
	return facets, timeline
}

func parseSearchSuggestions(suggs map[string][]rawESSug) []Suggestion {
	var suggestions []Suggestion
	for sugList := range maps.Values(suggs) {
		for _, item := range sugList {
			for _, opt := range item.Options {
				if opt.CollateMatch == nil || !*opt.CollateMatch {
					continue
				}
				suggestions = append(suggestions, Suggestion{
					OriginalTerm:  item.Text,
					SuggestedTerm: opt.Text,
					Score:         opt.Score,
				})
			}
		}
	}

	if len(suggestions) > 1 {
		slices.SortFunc(suggestions, func(a, b Suggestion) int {
			return cmp.Compare(b.Score, a.Score)
		})
	}
	return suggestions
}

func (s *Service) buildPaginationResponse(
	req *SearchRequest,
	hitsLen int,
	lastSort []any,
	pitID, subjectID, scopeHash string,
) (*PageResponse, error) {
	pageSize := s.limits.DefaultPageSize
	if req.Pagination != nil && req.Pagination.Size > 0 {
		pageSize = min(req.Pagination.Size, s.limits.MaxPageSize)
	}

	hasMore := hitsLen >= pageSize
	var nextCursor string
	if hasMore && len(lastSort) > 0 && pitID != "" {
		qHash := Fingerprint(req)
		var filtersCopy *SearchFilters
		if !req.Filters.IsEmpty() {
			filtersCopy = new(req.Filters)
		}
		now := time.Now()
		var err error
		nextCursor, err = s.cursorEngine.GenerateCursor(new(CursorPayload{
			SearchAfter: lastSort,
			Sort:        req.Sort,
			Facets:      req.Facets,
			Query:       req.Query,
			QueryMode:   req.QueryMode,
			PITID:       pitID,
			SubjectID:   subjectID,
			ScopeHash:   scopeHash,
			QueryHash:   qHash,
			Filters:     filtersCopy,
			Timeline:    req.Timeline,
			CreatedAt:   now.Unix(),
			ExpiresAt:   now.Add(s.secConfig.CursorLifetime).Unix(),
			Suggestions: req.Suggestions,
		}))
		if err != nil {
			return nil, fmt.Errorf("failed to generate pagination cursor: %w", err)
		}
	}

	if req.Pagination != nil || pitID != "" || len(lastSort) > 0 || nextCursor != "" {
		return new(PageResponse{
			CursorToken:     nextCursor,
			PITID:           pitID,
			NextSearchAfter: lastSort,
			HasMore:         hasMore,
		}), nil
	}
	return nil, nil
}
