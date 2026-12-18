package benchmark

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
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

type ReleaseClient interface {
	CurrentStable(context.Context) (string, error)
}

type HTTPReleaseClient struct {
	BaseURL string
	Client  *http.Client
}

func (c HTTPReleaseClient) CurrentStable(ctx context.Context) (string, error) {
	var route protocol.RouteConfig
	err := platform.DoJSON(ctx, c.Client, http.MethodGet, strings.TrimRight(c.BaseURL, "/")+"/route", nil, &route)
	return route.Stable, err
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
	return platform.DoJSON(ctx, c.Client, http.MethodPut, strings.TrimRight(c.BaseURL, "/")+"/v2/datasets/"+url.PathEscape(version), dataset, nil)
}

func (c HTTPSchedulerClient) GetJob(ctx context.Context, jobID string) (JobView, error) {
	var job JobView
	err := platform.DoJSON(ctx, c.Client, http.MethodGet, strings.TrimRight(c.BaseURL, "/")+"/v2/jobs/"+url.PathEscape(jobID), nil, &job)
	var failure *platform.HTTPError
	if errors.As(err, &failure) {
		switch failure.StatusCode {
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
	err := platform.DoJSON(ctx, c.Client, http.MethodPost, strings.TrimRight(c.BaseURL, "/")+"/v1/optimize", req, &resp)
	return resp, err
}
