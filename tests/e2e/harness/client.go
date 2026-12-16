package harness

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/flexer2006/findline-core/internal/auth"
	"github.com/flexer2006/findline-core/internal/platform"
)

const defaultHTTPClientTimeout = 10 * time.Second

type Response struct {
	Header     http.Header
	RawBody    []byte
	StatusCode int
}

func (r *Response) DecodeJSON(target any) error {
	if len(r.RawBody) == 0 {
		return errors.New("response body is empty")
	}
	return jsonv2.Unmarshal(r.RawBody, target)
}

func (r *Response) MustDecodeJSON(tb testing.TB, target any) {
	tb.Helper()
	if err := r.DecodeJSON(target); err != nil {
		tb.Fatalf("decode response JSON failed (status=%d, body=%q): %v", r.StatusCode, r.String(), err)
	}
}

func (r *Response) String() string {
	return string(r.RawBody)
}

type Client struct {
	httpClient *http.Client
	baseURL    string
}

func NewClient(baseURL string, httpClient ...*http.Client) *Client {
	baseURL = strings.TrimRight(baseURL, "/")
	c := new(http.Client{Timeout: defaultHTTPClientTimeout})
	if len(httpClient) > 0 && httpClient[0] != nil {
		c = httpClient[0]
	}
	return new(Client{
		baseURL:    baseURL,
		httpClient: c,
	})
}

func (c *Client) Do(req *http.Request) (_ *Response, err error) {
	resp, doErr := c.httpClient.Do(req)
	if doErr != nil {
		return nil, fmt.Errorf("http request failed: %w", doErr)
	}
	defer func() {
		if cErr := resp.Body.Close(); cErr != nil && err == nil {
			err = fmt.Errorf("failed to close response body: %w", cErr)
		}
	}()

	bodyBytes, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		return nil, fmt.Errorf("failed to read response body: %w", readErr)
	}

	return new(Response{
		StatusCode: resp.StatusCode,
		Header:     resp.Header.Clone(),
		RawBody:    bodyBytes,
	}), nil
}

func marshalBodyReader(body any, nilAsNoBody bool) (io.Reader, error) {
	switch b := body.(type) {
	case nil:
		if nilAsNoBody {
			return http.NoBody, nil
		}
	case string:
		return strings.NewReader(b), nil
	case []byte:
		return bytes.NewReader(b), nil
	case io.Reader:
		return b, nil
	}
	marshaled, err := jsonv2.Marshal(body)
	if err != nil {
		return nil, err
	}
	return bytes.NewReader(marshaled), nil
}

func (c *Client) Get(ctx context.Context, path string) (*Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, http.NoBody)
	if err != nil {
		return nil, err
	}
	return c.Do(req)
}

func (c *Client) Post(ctx context.Context, path string, body any, headers map[string]string) (*Response, error) {
	bodyReader, err := marshalBodyReader(body, true)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request body: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bodyReader)
	if err != nil {
		return nil, err
	}
	req.Header.Set(platform.HeaderContentType, platform.MediaTypeJSON)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	return c.Do(req)
}

func (c *Client) PostEvent(ctx context.Context, subjectID string, body any) (*Response, error) {
	var headers map[string]string
	if subjectID != "" {
		headers = map[string]string{auth.DefaultSubjectHeader: subjectID}
	}
	return c.Post(ctx, RouteEventsAPIV1, body, headers)
}

func inferBatchContentType(body any, contentType string) string {
	if contentType != "" {
		return contentType
	}
	switch b := body.(type) {
	case string:
		if strings.Contains(b, "\n") {
			return platform.MediaTypeXNDJSON
		}
	case []byte:
		if bytes.Contains(b, []byte("\n")) {
			return platform.MediaTypeXNDJSON
		}
	}
	return platform.MediaTypeJSON
}

func (c *Client) PostBatch(ctx context.Context, subjectID string, body any, contentType, idempotencyKey string) (*Response, error) {
	headers := map[string]string{
		platform.HeaderContentType: inferBatchContentType(body, contentType),
	}
	if subjectID != "" {
		headers[auth.DefaultSubjectHeader] = subjectID
	}
	if idempotencyKey != "" {
		headers[HeaderIdempotencyKey] = idempotencyKey
	}
	return c.Post(ctx, RouteBatchAPIV1, body, headers)
}

func (c *Client) PostSearch(ctx context.Context, subjectID string, searchReq any) (*Response, error) {
	var headers map[string]string
	if subjectID != "" {
		headers = map[string]string{auth.DefaultSubjectHeader: subjectID}
	}
	return c.Post(ctx, RouteSearchAPIV1, searchReq, headers)
}

func (c *Client) DeleteWithQuery(ctx context.Context, path string, queryValues url.Values, subjectID string) (*Response, error) {
	target := c.baseURL + path
	if len(queryValues) > 0 {
		target += "?" + queryValues.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, target, http.NoBody)
	if err != nil {
		return nil, err
	}
	if subjectID != "" {
		req.Header.Set(auth.DefaultSubjectHeader, subjectID)
	}
	return c.Do(req)
}

func (c *Client) DeletePIT(ctx context.Context, subjectID string, body any) (*Response, error) {
	bodyReader, err := marshalBodyReader(body, true)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal delete PIT body: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, c.baseURL+RoutePITAPIV1, bodyReader)
	if err != nil {
		return nil, err
	}
	req.Header.Set(platform.HeaderContentType, platform.MediaTypeJSON)
	if subjectID != "" {
		req.Header.Set(auth.DefaultSubjectHeader, subjectID)
	}
	return c.Do(req)
}
