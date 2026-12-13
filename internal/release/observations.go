package release

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// Cohort metrics use full-traffic counters and a histogram aggregated across gateways.
type Cohort struct{ Completed, Errors, Calls, ToolErrors, P99 float64 }
type Observation struct{ Control, Candidate Cohort }
type Options struct {
	ObserveSeconds   int     `json:"observe_seconds"`
	MinSamples       int     `json:"min_samples"`
	ErrorTolerance   float64 `json:"error_tolerance"`
	LatencyTolerance float64 `json:"latency_tolerance"`
	Consecutive      int     `json:"consecutive"`
	ManualAt         int     `json:"manual_at"`
	TrialsPerCase    int     `json:"trials_per_case,omitempty"`
	MaxOverfitGap    float64 `json:"max_overfit_gap,omitempty"`
}

func Defaults() Options {
	return Options{ObserveSeconds: 60, MinSamples: 200, ErrorTolerance: .01, LatencyTolerance: .10, Consecutive: 2,
		TrialsPerCase: 1, MaxOverfitGap: .15}
}
func rate(n, d float64) float64 {
	if d == 0 {
		return 0
	}
	return n / d
}

type Prom struct {
	URL    string
	Client *http.Client
}

func (p Prom) query(ctx context.Context, q string, at time.Time) (map[string]float64, error) {
	u := p.URL + "/api/v1/query?" + url.Values{"query": {q}, "time": {strconv.FormatInt(at.Unix(), 10)}}.Encode()
	var v struct {
		Status, Error string
		Data          struct {
			Result []struct {
				Metric map[string]string
				Value  []json.RawMessage
			}
		}
	}
	if err := getJSON(ctx, p.Client, u, &v); err != nil {
		return nil, err
	}
	if v.Status != "success" {
		return nil, fmt.Errorf("Prometheus: %s", v.Error)
	}
	m := map[string]float64{}
	for _, r := range v.Data.Result {
		if len(r.Value) != 2 {
			continue
		}
		var raw string
		json.Unmarshal(r.Value[1], &raw)
		x, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			return nil, err
		}
		if !math.IsNaN(x) && !math.IsInf(x, 0) {
			m[r.Metric["cohort"]+"/"+r.Metric["signal"]] = x
		}
	}
	return m, nil
}
func (p Prom) Read(ctx context.Context, id string, stage int, window time.Duration, at time.Time) (Observation, error) {
	return p.read(ctx, id, stage, window, time.Time{}, at)
}

// Since measures only the post-convergence observation. A series created
// after the window opened contributes its complete stage counter.
func (p Prom) Since(ctx context.Context, id string, stage int, start, at time.Time) (Observation, error) {
	return p.read(ctx, id, stage, at.Sub(start), start, at)
}

func (p Prom) read(ctx context.Context, id string, stage int, window time.Duration, start, at time.Time) (Observation, error) {
	filter := fmt.Sprintf(`{release=%q,stage="%d"}`, id, stage)
	var query string
	sum := func(name, group string) string {
		term := "evohelix_gateway_" + name + filter
		if window > 0 {
			raw := term
			term = fmt.Sprintf("increase(%s[%ds])", raw, max(1, int(window.Seconds())))
			if !start.IsZero() {
				atStart := fmt.Sprintf("%s @ %d", raw, start.Unix())
				term = fmt.Sprintf("((%s unless %s) or %s)", raw, atStart, term)
			}
		}
		return "sum by (" + group + ") (" + term + ")"
	}
	for _, name := range []string{"requests_total", "failed_requests_total", "tool_calls_total", "tool_errors_total", "p99"} {
		expr := sum(name, "cohort")
		if name == "p99" {
			expr = "histogram_quantile(0.99," + sum("latency_ms_bucket", "le,cohort") + ")"
		}
		if query != "" {
			query += " or "
		}
		query += fmt.Sprintf(`label_replace(%s,"signal","%s","","")`, expr, name)
	}
	m, err := p.query(ctx, query, at)
	if err != nil {
		return Observation{}, err
	}
	cohort := func(group string) Cohort {
		get := func(k string) float64 { return m[group+"/"+k] }
		return Cohort{get("requests_total"), get("failed_requests_total"), get("tool_calls_total"), get("tool_errors_total"), get("p99")}
	}
	return Observation{cohort("control"), cohort("candidate")}, nil
}
