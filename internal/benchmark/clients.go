package benchmark

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
)

var ErrSealedJobForbidden = errors.New("sealed job")

type JobView struct {
	JobID          string                `json:"job_id"`
	DatasetVersion string                `json:"dataset_version"`
	ConfigVersion  string                `json:"config_version"`
	Results        []protocol.EvalResult `json:"results"`
}

type SchedulerClient interface {
	PutDataset(context.Context, string, protocol.Dataset) error
	GetJob(context.Context, string) (JobView, error)
}

type OptimizerClient interface {
	Trigger(context.Context, protocol.OptimizeTriggerRequest) (protocol.OptimizeTriggerResponse, error)
}

type ObjectStore interface {
	Get(context.Context, string) ([]byte, error)
	Put(context.Context, string, []byte) error
	Create(context.Context, string, []byte) error
	List(context.Context, string) ([]string, error)
}

type HTTPSchedulerClient struct {
	BaseURL string
	Client  *http.Client
}

func (c HTTPSchedulerClient) PutDataset(ctx context.Context, version string, dataset protocol.Dataset) error {
	return doJSON(ctx, c.Client, http.MethodPut, strings.TrimRight(c.BaseURL, "/")+"/v2/datasets/"+url.PathEscape(version), dataset, nil)
}

func (c HTTPSchedulerClient) GetJob(ctx context.Context, jobID string) (JobView, error) {
	var job JobView
	err := doJSON(ctx, c.Client, http.MethodGet, strings.TrimRight(c.BaseURL, "/")+"/v2/jobs/"+url.PathEscape(jobID), nil, &job)
	var failure *httpError
	if errors.As(err, &failure) {
		switch failure.status {
		case http.StatusForbidden:
			return JobView{}, ErrSealedJobForbidden
		case http.StatusNotFound:
			return JobView{}, storage.ErrNotFound
		}
	}
	return job, err
}

type HTTPOptimizerClient struct {
	BaseURL string
	Client  *http.Client
}

func (c HTTPOptimizerClient) Trigger(ctx context.Context, req protocol.OptimizeTriggerRequest) (protocol.OptimizeTriggerResponse, error) {
	var resp protocol.OptimizeTriggerResponse
	err := doJSON(ctx, c.Client, http.MethodPost, strings.TrimRight(c.BaseURL, "/")+"/v1/optimize", req, &resp)
	return resp, err
}

type httpError struct {
	status  int
	message string
}

func (e *httpError) Error() string { return fmt.Sprintf("HTTP %d: %s", e.status, e.message) }

func doJSON(ctx context.Context, client *http.Client, method, endpoint string, in, out any) error {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		raw, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
		if err != nil {
			return &httpError{resp.StatusCode, err.Error()}
		}
		return &httpError{resp.StatusCode, strings.TrimSpace(string(raw))}
	}
	if out == nil {
		_, err = io.Copy(io.Discard, resp.Body)
		return err
	}
	return json.NewDecoder(resp.Body).Decode(out)
}
