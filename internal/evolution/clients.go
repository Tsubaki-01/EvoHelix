package evolution

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

type SchedulerClient interface {
	GetConfig(ctx context.Context, version string) (protocol.ConfigEnvelope, error)
	PutConfig(ctx context.Context, version string, cfg protocol.ConfigEnvelope) error
	PutDataset(ctx context.Context, version string, dataset protocol.Dataset) error
}

type ReleaseClient interface {
	HasRelease(ctx context.Context, dataset, parent, candidate string) (bool, error)
	SubmitRelease(ctx context.Context, dataset, parent, candidate, primaryMetric string) (string, error)
}

type HTTPSchedulerClient struct {
	BaseURL string
	Client  *http.Client
}

func (c HTTPSchedulerClient) GetConfig(ctx context.Context, version string) (protocol.ConfigEnvelope, error) {
	var cfg protocol.ConfigEnvelope
	err := doJSON(ctx, c.Client, http.MethodGet, c.BaseURL, "/configs/"+url.PathEscape(version), nil, &cfg)
	return cfg, err
}

func (c HTTPSchedulerClient) PutConfig(ctx context.Context, version string, cfg protocol.ConfigEnvelope) error {
	return doJSON(ctx, c.Client, http.MethodPut, c.BaseURL, "/configs/"+url.PathEscape(version), cfg, nil)
}

func (c HTTPSchedulerClient) PutDataset(ctx context.Context, version string, dataset protocol.Dataset) error {
	return doJSON(ctx, c.Client, http.MethodPut, c.BaseURL, "/datasets/"+url.PathEscape(version), dataset, nil)
}

type HTTPReleaseClient struct {
	BaseURL string
	Client  *http.Client
}

func (c HTTPReleaseClient) HasRelease(ctx context.Context, dataset, parent, candidate string) (bool, error) {
	query := url.Values{
		"dataset_version": {dataset},
		"parent_version":  {parent},
		"config_version":  {candidate},
	}
	var result struct {
		Exists bool `json:"exists"`
	}
	err := doJSON(ctx, c.Client, http.MethodGet, c.BaseURL, "/releases?"+query.Encode(), nil, &result)
	return result.Exists, err
}

func (c HTTPReleaseClient) SubmitRelease(ctx context.Context, dataset, parent, candidate, primaryMetric string) (string, error) {
	body := map[string]string{
		"dataset_version": dataset,
		"parent_version":  parent,
		"config_version":  candidate,
		"primary_metric":  primaryMetric,
	}
	var result struct {
		ID string `json:"release_id"`
	}
	err := doJSON(ctx, c.Client, http.MethodPost, c.BaseURL, "/releases", body, &result)
	return result.ID, err
}

type HTTPError struct {
	StatusCode int
	Body       string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("HTTP %d: %s", e.StatusCode, e.Body)
}

func doJSON(ctx context.Context, client *http.Client, method, baseURL, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(baseURL, "/")+path, body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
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
		raw, err := io.ReadAll(resp.Body)
		if err != nil {
			return err
		}
		return &HTTPError{StatusCode: resp.StatusCode, Body: string(raw)}
	}
	if out == nil {
		_, err = io.Copy(io.Discard, resp.Body)
		return err
	}
	return json.NewDecoder(resp.Body).Decode(out)
}
