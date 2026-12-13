package release

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

type DatasetClient interface {
	Summary(ctx context.Context, version string) (protocol.DatasetSummary, error)
}

type HTTPDatasetClient struct {
	BaseURL string
	Client  *http.Client
}

func (c HTTPDatasetClient) Summary(ctx context.Context, version string) (protocol.DatasetSummary, error) {
	endpoint := strings.TrimRight(c.BaseURL, "/") + "/datasets/" + url.PathEscape(version) + "/summary"
	var summary protocol.DatasetSummary
	err := getJSON(ctx, c.Client, endpoint, &summary)
	return summary, err
}

type HTTPError struct {
	StatusCode int
	Body       string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("HTTP %d: %s", e.StatusCode, e.Body)
}

func getJSON(ctx context.Context, client *http.Client, endpoint string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	// Keep the original HTTP status and body, including redirects.
	sender := *client
	sender.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := sender.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return err
		}
		return &HTTPError{StatusCode: resp.StatusCode, Body: string(body)}
	}
	return json.NewDecoder(resp.Body).Decode(out)
}
