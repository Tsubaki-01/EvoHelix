package release

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

type Cohort struct {
	Completed, Errors, Calls, ToolErrors, P99                          float64
	SemanticSamples, SemanticScoreSum, SemanticFailures, SemanticVetos float64
}

func (c Cohort) SemanticAvg() float64 { return rate(c.SemanticScoreSum, c.SemanticSamples) }

type Observation struct{ Control, Candidate Cohort }
type Options struct {
	EarlyAbort             *protocol.EarlyAbortPolicy `json:"early_abort,omitempty"`
	SignificanceAlpha      float64                    `json:"significance_alpha,omitempty"`
	MinStatCases           int                        `json:"min_stat_cases,omitempty"`
	LowPowerPolicy         string                     `json:"low_power_policy,omitempty"`
	NonInferiorityMargin   float64                    `json:"non_inferiority_margin,omitempty"`
	ObserveSeconds         int                        `json:"observe_seconds"`
	MinSamples             int                        `json:"min_samples"`
	ErrorTolerance         float64                    `json:"error_tolerance"`
	LatencyTolerance       float64                    `json:"latency_tolerance"`
	Consecutive            int                        `json:"consecutive"`
	ManualAt               int                        `json:"manual_at"`
	TrialsPerCase          int                        `json:"trials_per_case,omitempty"`
	MaxOverfitGap          float64                    `json:"max_overfit_gap,omitempty"`
	SemanticMinSamples     int                        `json:"semantic_min_samples,omitempty"`
	SemanticScoreTolerance float64                    `json:"semantic_score_tolerance,omitempty"`
	SemanticScoreFloor     float64                    `json:"semantic_score_floor,omitempty"`
}

func Defaults() Options {
	return Options{ObserveSeconds: 60, MinSamples: 200, ErrorTolerance: .01, LatencyTolerance: .10, Consecutive: 2,
		TrialsPerCase: 1, MaxOverfitGap: .15,
		SignificanceAlpha: protocol.DefaultStatAlpha, MinStatCases: protocol.DefaultMinStatCases, LowPowerPolicy: "fallback_deterministic", NonInferiorityMargin: protocol.DefaultNonInferiorityMargin,
		SemanticMinSamples: 20, SemanticScoreTolerance: .10, SemanticScoreFloor: .70}
}

func (o Options) withDefaults() Options {
	d := Defaults()
	if o.MinStatCases <= 0 {
		o.MinStatCases = d.MinStatCases
	}
	if o.LowPowerPolicy == "" {
		o.LowPowerPolicy = d.LowPowerPolicy
	}
	if o.NonInferiorityMargin <= 0 {
		o.NonInferiorityMargin = d.NonInferiorityMargin
	}
	if o.LatencyTolerance <= 0 {
		o.LatencyTolerance = d.LatencyTolerance
	}
	if o.SemanticMinSamples <= 0 {
		o.SemanticMinSamples = d.SemanticMinSamples
	}
	if o.SemanticScoreFloor <= 0 {
		o.SemanticScoreFloor = d.SemanticScoreFloor
	}
	if o.SemanticScoreTolerance <= 0 {
		o.SemanticScoreTolerance = d.SemanticScoreTolerance
	}
	if o.MaxOverfitGap <= 0 {
		o.MaxOverfitGap = d.MaxOverfitGap
	}
	if o.TrialsPerCase <= 0 {
		o.TrialsPerCase = d.TrialsPerCase
	}
	return o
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
	u := strings.TrimRight(p.URL, "/") + "/api/v1/query?" + url.Values{"query": {q}, "time": {strconv.FormatInt(at.Unix(), 10)}}.Encode()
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
		if err := json.Unmarshal(r.Value[1], &raw); err != nil {
			return nil, fmt.Errorf("Prometheus sample: %w", err)
		}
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
		term := "evohelix_" + name + filter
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
	for _, signal := range []struct{ name, expr string }{
		{"requests_total", sum("gateway_requests_total", "cohort")},
		{"failed_requests_total", sum("gateway_failed_requests_total", "cohort")},
		{"tool_calls_total", sum("gateway_tool_calls_total", "cohort")},
		{"tool_errors_total", sum("gateway_tool_errors_total", "cohort")},
		{"p99", "histogram_quantile(0.99," + sum("gateway_latency_ms_bucket", "le,cohort") + ")"},
		{"semantic_samples", sum("online_eval_samples_total", "cohort")},
		{"semantic_score_sum", sum("online_eval_score_sum", "cohort")},
		{"semantic_vetos", sum("online_eval_vetos_total", "cohort")},
		{"semantic_failures", sum("online_eval_failures_total", "cohort")},
	} {
		if query != "" {
			query += " or "
		}
		query += fmt.Sprintf(`label_replace(%s,"signal","%s","","")`, signal.expr, signal.name)
	}
	m, err := p.query(ctx, query, at)
	if err != nil {
		return Observation{}, err
	}
	cohort := func(group string) Cohort {
		get := func(k string) float64 { return m[group+"/"+k] }
		return Cohort{
			Completed: get("requests_total"), Errors: get("failed_requests_total"), Calls: get("tool_calls_total"),
			ToolErrors: get("tool_errors_total"), P99: get("p99"),
			SemanticSamples: get("semantic_samples"), SemanticScoreSum: get("semantic_score_sum"), SemanticFailures: get("semantic_failures"), SemanticVetos: get("semantic_vetos"),
		}
	}
	return Observation{cohort("control"), cohort("candidate")}, nil
}
