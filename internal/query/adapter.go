package query

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	esv9 "github.com/elastic/go-elasticsearch/v9"
	"github.com/elastic/go-elasticsearch/v9/esapi"

	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/platform"
)

const esSearchContextMissingSub = "search_context_missing_exception"

var (
	ErrPITNotFound = errors.New("pit not found or already released")
	errNilESClient = errors.New("elasticsearch client is nil")
)

type ESClient interface {
	Search(ctx context.Context, body io.Reader, index []string, timeout time.Duration) (*esapi.Response, error)
	OpenPointInTime(ctx context.Context, index []string, keepAlive time.Duration) (string, error)
	ClosePointInTime(ctx context.Context, pitID string) error
}

type esClient struct{ client *esv9.Client }

var _ ESClient = (*esClient)(nil)

func NewESClient(client *esv9.Client) ESClient {
	return new(esClient{client: client})
}

func (a *esClient) Search(ctx context.Context, body io.Reader, index []string, timeout time.Duration) (*esapi.Response, error) {
	if a.client == nil {
		return nil, errNilESClient
	}

	opts := make([]func(*esapi.SearchRequest), 0, 7)
	opts = append(opts,
		a.client.Search.WithContext(ctx),
		a.client.Search.WithBody(body),
		a.client.Search.WithTrackTotalHits(true),
		a.client.Search.WithTimeout(timeout),
	)
	if len(index) > 0 {
		opts = append(opts,
			a.client.Search.WithIndex(index...),
			a.client.Search.WithIgnoreUnavailable(true),
			a.client.Search.WithAllowNoIndices(true),
		)
	}
	return a.client.Search(opts...)
}

func (a *esClient) OpenPointInTime(ctx context.Context, index []string, keepAlive time.Duration) (pitID string, err error) {
	if a.client == nil {
		return "", errNilESClient
	}

	if keepAlive <= 0 {
		keepAlive = config.DefaultPITKeepAlive
	}

	res, doErr := a.client.OpenPointInTime(
		index,
		keepAlive,
		a.client.OpenPointInTime.WithContext(ctx),
		a.client.OpenPointInTime.WithIgnoreUnavailable(true),
	)
	if doErr != nil {
		return "", doErr
	}
	if res == nil {
		return "", domain.NewError(domain.ErrStorageUnavailable, "elasticsearch open PIT response is nil")
	}
	defer func() { err = platform.CloseWithErr(res.Body, err) }()

	if res.IsError() {
		snippet := platform.ReadBodySnippet(res.Body, platform.DefaultSnippetLimit)
		if res.StatusCode == http.StatusRequestTimeout || res.StatusCode == http.StatusGatewayTimeout {
			return "", fmt.Errorf("%w: open PIT (%d): %s", domain.ErrQueryTimeout, res.StatusCode, snippet)
		}
		return "", fmt.Errorf("%w: open PIT (%d): %s", domain.ErrStorageUnavailable, res.StatusCode, snippet)
	}

	var pitResp struct {
		ID string `json:"id"`
	}
	if decErr := jsonv2.UnmarshalRead(res.Body, &pitResp); decErr != nil {
		return "", fmt.Errorf("failed to decode PIT response: %w", decErr)
	}
	return pitResp.ID, nil
}

func (a *esClient) ClosePointInTime(ctx context.Context, pitID string) (err error) {
	if a.client == nil {
		return errNilESClient
	}

	bodyBytes, marshalErr := jsonv2.Marshal(map[string]string{"id": pitID})
	if marshalErr != nil {
		return fmt.Errorf("failed to marshal close PIT body: %w", marshalErr)
	}

	res, doErr := a.client.ClosePointInTime(
		bytes.NewReader(bodyBytes),
		a.client.ClosePointInTime.WithContext(ctx),
	)
	if doErr != nil {
		return doErr
	}
	if res == nil {
		return domain.NewError(domain.ErrStorageUnavailable, "elasticsearch close PIT response is nil")
	}
	defer func() { err = platform.CloseWithErr(res.Body, err) }()

	if res.IsError() {
		resSnippet := platform.ReadBodySnippet(res.Body, platform.DefaultSnippetLimit)
		if res.StatusCode == http.StatusNotFound || strings.Contains(strings.ToLower(resSnippet), esSearchContextMissingSub) {
			return fmt.Errorf("%w (%d): %s", ErrPITNotFound, res.StatusCode, resSnippet)
		}
		if res.StatusCode == http.StatusRequestTimeout || res.StatusCode == http.StatusGatewayTimeout {
			return fmt.Errorf("%w (%d): %s", domain.ErrQueryTimeout, res.StatusCode, resSnippet)
		}
		return fmt.Errorf("%w (%d): %s", domain.ErrStorageUnavailable, res.StatusCode, resSnippet)
	}

	bodyBytes, readErr := io.ReadAll(io.LimitReader(res.Body, platform.DefaultSnippetLimit))
	if readErr != nil {
		return fmt.Errorf("failed to read close PIT response: %w", readErr)
	}
	if len(bytes.TrimSpace(bodyBytes)) == 0 {
		return nil
	}

	var closeResp struct {
		NumFreed  int  `json:"num_freed"`
		Succeeded bool `json:"succeeded"`
	}
	if decErr := jsonv2.Unmarshal(bodyBytes, &closeResp); decErr != nil {
		return fmt.Errorf("failed to decode close PIT response: %w", decErr)
	}
	if !closeResp.Succeeded || closeResp.NumFreed == 0 {
		return fmt.Errorf("%w: num_freed = %d", ErrPITNotFound, closeResp.NumFreed)
	}
	return nil
}
