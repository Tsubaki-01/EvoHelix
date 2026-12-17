package release

import (
	"context"
	"net/http"
	"net/url"
	"strings"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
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

type CalibrationClient interface {
	Get(ctx context.Context, version string) (protocol.JudgeCalibrationReport, error)
}
type HTTPCalibrationClient struct {
	BaseURL string
	Client  *http.Client
}

func (c HTTPCalibrationClient) Get(ctx context.Context, version string) (protocol.JudgeCalibrationReport, error) {
	endpoint := strings.TrimRight(c.BaseURL, "/") + "/v2/judge/calibrations/" + url.PathEscape(version)
	var report protocol.JudgeCalibrationReport
	err := getJSON(ctx, c.Client, endpoint, &report)
	return report, err
}

type HTTPError = platform.HTTPError

func getJSON(ctx context.Context, client *http.Client, endpoint string, out any) error {
	return platform.DoJSON(ctx, platform.NoRedirect(client), http.MethodGet, endpoint, nil, out)
}
