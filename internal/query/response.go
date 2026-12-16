package query

import (
	"cmp"
	jsonv2 "encoding/json/v2"
	"fmt"
	"io"

	"github.com/flexer2006/findline-core/internal/platform"
)

const defaultTotalRelation = "eq"

type rawESTotal struct {
	Relation string `json:"relation"`
	Value    int64  `json:"value"`
}

type rawESShards struct {
	Total      int `json:"total"`
	Successful int `json:"successful"`
	Skipped    int `json:"skipped"`
	Failed     int `json:"failed"`
}

type rawESEventSource struct {
	Payload        map[string]any `json:"payload"`
	Severity       string         `json:"severity"`
	LogicalIndexID string         `json:"logical_index_id"`
	TenantID       string         `json:"tenant_id"`
	Service        string         `json:"service"`
	Timestamp      string         `json:"@timestamp"`
	EventCode      string         `json:"event_code"`
	Message        string         `json:"message"`
	Host           string         `json:"host"`
	TraceID        string         `json:"trace_id"`
	EventID        string         `json:"event_id"`
}

type rawESHitDoc struct {
	Source    rawESEventSource    `json:"_source"`
	Score     *float64            `json:"_score"`
	Highlight map[string][]string `json:"highlight,omitempty"`
	ID        string              `json:"_id"`
	Sort      []any               `json:"sort,omitempty"`
}

type rawESHitsContainer struct {
	Hits  []rawESHitDoc `json:"hits"`
	Total rawESTotal    `json:"total"`
}

type rawESResponse struct {
	Shards       *rawESShards          `json:"_shards,omitempty"`
	Aggregations map[string]rawESAgg   `json:"aggregations,omitempty"`
	Suggest      map[string][]rawESSug `json:"suggest,omitempty"`
	Hits         rawESHitsContainer    `json:"hits"`
	Took         int64                 `json:"took"`
	TimedOut     bool                  `json:"timed_out"`
}

func parseSearchHits(hits []rawESHitDoc) (outHits []SearchHit, lastSort []any) {
	outHits = make([]SearchHit, 0, len(hits))
	for i := range hits {
		h := &hits[i]
		score := 0.0
		if h.Score != nil {
			score = *h.Score
		}

		outHits = append(outHits, SearchHit{
			EventID:        cmp.Or(h.Source.EventID, h.ID),
			Timestamp:      h.Source.Timestamp,
			LogicalIndexID: h.Source.LogicalIndexID,
			TenantID:       h.Source.TenantID,
			Service:        h.Source.Service,
			Severity:       h.Source.Severity,
			EventCode:      h.Source.EventCode,
			Message:        h.Source.Message,
			Payload:        h.Source.Payload,
			Host:           h.Source.Host,
			TraceID:        h.Source.TraceID,
			Score:          score,
			Highlights:     h.Highlight,
			Sort:           h.Sort,
		})

		if len(h.Sort) > 0 {
			lastSort = h.Sort
		}
	}
	return outHits, lastSort
}

func (s *Service) parseSearchResponse(
	r io.Reader,
	tookMS int64,
	pitID string,
	subjectID string,
	scopeHash string,
	req *SearchRequest,
) (*SearchResponse, error) {
	var esResp rawESResponse
	if err := jsonv2.UnmarshalRead(r, &esResp, platform.PreserveJSONNumbers()); err != nil {
		return nil, fmt.Errorf("failed to decode elasticsearch response: %w", err)
	}

	hits, lastSort := parseSearchHits(esResp.Hits.Hits)
	facets, timeline := parseSearchAggregations(esResp.Aggregations)
	suggestions := parseSearchSuggestions(esResp.Suggest)

	pagination, err := s.buildPaginationResponse(req, len(hits), lastSort, pitID, subjectID, scopeHash)
	if err != nil {
		return nil, err
	}

	var shardStatus *ShardStatus
	if esResp.Shards != nil {
		shardStatus = new(ShardStatus{
			Total:      esResp.Shards.Total,
			Successful: esResp.Shards.Successful,
			Skipped:    esResp.Shards.Skipped,
			Failed:     esResp.Shards.Failed,
		})
	}
	isPartial := esResp.TimedOut || (esResp.Shards != nil && esResp.Shards.Failed > 0)

	return new(SearchResponse{
		Total: TotalHits{
			Value:    esResp.Hits.Total.Value,
			Relation: cmp.Or(esResp.Hits.Total.Relation, defaultTotalRelation),
		},
		Hits:        hits,
		Timeline:    timeline,
		Suggestions: suggestions,
		Facets:      facets,
		Pagination:  pagination,
		ShardStatus: shardStatus,
		TookMS:      cmp.Or(tookMS, esResp.Took),
		TimedOut:    esResp.TimedOut,
		IsPartial:   isPartial,
	}), nil
}
