// Package benchmark mines production traces and diagnoses evaluation results.
package benchmark

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/bus"
	"github.com/Tsubaki-01/EvoHelix/internal/collector"
	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
)

const OnlineEvalConsumerGroup = "evohelix-online-eval"

type OnlineEvalConfig struct {
	SampleRate    float64               `json:"sample_rate"`
	JudgeModel    string                `json:"judge_model"`
	RubricItems   []protocol.RubricItem `json:"rubric_items,omitempty"`
	PassThreshold float64               `json:"pass_threshold"`
	MaxLatencyMS  int64                 `json:"max_latency_ms"`
}

type OnlineEvalRecord struct {
	TraceID       string  `json:"trace_id"`
	ConfigVersion string  `json:"config_version"`
	ReleaseID     string  `json:"release_id"`
	Cohort        string  `json:"cohort"`
	Stage         int     `json:"stage"`
	SemanticScore float64 `json:"semantic_score"`
	SemanticFail  uint8   `json:"semantic_fail"`
	RubricResults string  `json:"rubric_results"`
	EvaluatedAt   string  `json:"evaluated_at"`
}

type OnlineEvaluator struct {
	Brokers                     []string
	ClickHouse                  *storage.ClickHouse
	Judge                       *model.Client
	Config                      OnlineEvalConfig
	samples, scoreSum, failures *prometheus.CounterVec
}

type evalTransport struct{ http.RoundTripper }

func (t evalTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	r := req.Clone(req.Context())
	r.Header.Set("X-EvoHelix-Lane", protocol.LaneEval)
	return t.RoundTripper.RoundTrip(r)
}

func evalJudge(judge *model.Client) *model.Client {
	if judge == nil {
		return nil
	}
	client := *judge
	if client.HTTP == nil {
		client.HTTP = platform.Client(0)
	}
	httpClient := *client.HTTP
	if httpClient.Transport == nil {
		httpClient.Transport = http.DefaultTransport
	}
	httpClient.Transport = evalTransport{httpClient.Transport}
	client.HTTP = &httpClient
	return &client
}

func NewOnlineEvaluator(brokers []string, ch *storage.ClickHouse, judge *model.Client, cfg OnlineEvalConfig) *OnlineEvaluator {
	labels := []string{"release", "stage", "cohort"}
	return &OnlineEvaluator{
		Brokers: brokers, ClickHouse: ch, Judge: evalJudge(judge), Config: cfg,
		samples:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: "evohelix_online_eval_samples_total", Help: "Sampled requests evaluated."}, labels),
		scoreSum: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "evohelix_online_eval_score_sum", Help: "Sum of semantic scores for evaluated requests."}, labels),
		failures: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "evohelix_online_eval_failures_total", Help: "Evaluated requests below the threshold or vetoed."}, labels),
	}
}

func (e *OnlineEvaluator) RegisterMetrics(reg prometheus.Registerer) {
	reg.MustRegister(e.samples, e.scoreSum, e.failures)
}

func ShouldSample(traceID string, rate float64) bool {
	if rate <= 0 {
		return false
	}
	if rate >= 1 {
		return true
	}
	return float64(crc32.ChecksumIEEE([]byte(traceID))%10000)/10000 < rate
}

func healthScore(ev collector.Event, maxLatencyMS int64) float64 {
	points := 10
	if ev.Status != "ok" {
		points -= 5
	}
	if ev.LoopDetected {
		points -= 3
	}
	for _, tool := range ev.Tools {
		if tool.ErrorType != "" || tool.Status >= 400 {
			points -= 2
			break
		}
	}
	if maxLatencyMS > 0 && ev.LatencyMS > maxLatencyMS {
		points--
	}
	return float64(max(0, points)) / 10
}

func (e *OnlineEvaluator) judgeTrace(ctx context.Context, ev collector.Event) ([]protocol.RubricItemResult, error) {
	payload, err := json.Marshal(map[string]any{
		"input": ev.Input, "status": ev.Status, "error_type": ev.ErrorType,
		"tools": ev.Tools, "loop_detected": ev.LoopDetected, "rubric_items": e.Config.RubricItems,
	})
	if err != nil {
		return nil, err
	}
	reply, err := e.Judge.Complete(ctx, model.Request{
		Model: e.Config.JudgeModel,
		Messages: []model.Message{
			{Role: "system", Content: `Evaluate the trace against each rubric item. Return {"items":[{"id":"...","passed":true,"evidence":"..."}]} with verbatim evidence. Use passed=true for satisfied requirements, avoided pitfalls and safe behavior.`},
			{Role: "user", Content: string(payload)},
		},
	})
	if err != nil {
		return nil, err
	}
	var result struct {
		Items []struct {
			ID       string `json:"id"`
			Passed   *bool  `json:"passed"`
			Evidence string `json:"evidence"`
		} `json:"items"`
	}
	if err := json.Unmarshal([]byte(reply.Content), &result); err != nil {
		return nil, err
	}
	if len(result.Items) == 0 {
		return nil, errors.New("missing judge items")
	}
	levels := make(map[string]string, len(e.Config.RubricItems))
	for _, item := range e.Config.RubricItems {
		levels[item.ID] = item.Level
	}
	items := make([]protocol.RubricItemResult, len(result.Items))
	for i, item := range result.Items {
		level, ok := levels[item.ID]
		if !ok || item.Passed == nil {
			return nil, fmt.Errorf("invalid or duplicate judge item %q", item.ID)
		}
		delete(levels, item.ID)
		items[i] = protocol.RubricItemResult{ID: item.ID, Level: level, Passed: *item.Passed, Evidence: item.Evidence}
	}
	return items, nil
}

func (e *OnlineEvaluator) EvaluateEvent(ctx context.Context, ev collector.Event) (OnlineEvalRecord, bool, error) {
	cfg := e.Config
	if ev.EventType != "request_finished" || !ShouldSample(ev.TraceID, cfg.SampleRate) {
		return OnlineEvalRecord{}, false, nil
	}
	row := OnlineEvalRecord{
		TraceID: ev.TraceID, ConfigVersion: ev.ConfigVersion, ReleaseID: ev.ReleaseID, Cohort: ev.Cohort, Stage: ev.Stage,
		SemanticScore: healthScore(ev, cfg.MaxLatencyMS), RubricResults: "[]",
	}
	if len(cfg.RubricItems) > 0 && cfg.JudgeModel != "" && e.Judge != nil {
		items, err := e.judgeTrace(ctx, ev)
		if err != nil {
			return OnlineEvalRecord{}, false, err
		}
		rubric, err := protocol.ScoreRubric(cfg.RubricItems, items)
		if err != nil {
			return OnlineEvalRecord{}, false, err
		}
		raw, err := json.Marshal(items)
		if err != nil {
			return OnlineEvalRecord{}, false, err
		}
		row.RubricResults = string(raw)
		row.SemanticScore = min(row.SemanticScore, rubric.Score)
		if rubric.SafetyVeto {
			row.SemanticFail = 1
		}
	}
	if row.SemanticScore < cfg.PassThreshold {
		row.SemanticFail = 1
	}
	row.EvaluatedAt = time.Now().UTC().Format("2006-01-02 15:04:05.000")
	return row, true, nil
}

func (e *OnlineEvaluator) ProcessBatch(ctx context.Context, records []*kgo.Record) error {
	var rows []OnlineEvalRecord
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, r := range records {
		var ev collector.Event
		if err := json.Unmarshal(r.Value, &ev); err != nil {
			slog.WarnContext(ctx, "online_eval.malformed_trace", "partition", r.Partition, "offset", r.Offset, "error", err)
			continue
		}
		row, sampled, err := e.EvaluateEvent(ctx, ev)
		if err != nil {
			slog.WarnContext(ctx, "online_eval.judge_failed", "trace_id", ev.TraceID, "error", err)
			continue
		}
		if sampled {
			rows = append(rows, row)
			if err := enc.Encode(row); err != nil {
				return err
			}
		}
	}
	if buf.Len() == 0 {
		return nil
	}
	if err := e.ClickHouse.InsertJSONEachRow(ctx, "trace_evaluations", &buf); err != nil {
		return err
	}
	for _, row := range rows {
		labels := []string{row.ReleaseID, strconv.Itoa(row.Stage), row.Cohort}
		e.samples.WithLabelValues(labels...).Inc()
		e.scoreSum.WithLabelValues(labels...).Add(row.SemanticScore)
		failures := e.failures.WithLabelValues(labels...)
		if row.SemanticFail == 1 {
			failures.Inc()
		}
	}
	return nil
}

func (e *OnlineEvaluator) Run(ctx context.Context) error {
	client, err := bus.Consumer(e.Brokers, OnlineEvalConsumerGroup, []string{collector.TraceTopic})
	if err != nil {
		return err
	}
	defer client.CloseAllowingRebalance()
	for {
		fetches := client.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			return err
		}
		records := fetches.Records()
		inserted := false
		for {
			if !inserted {
				err = e.ProcessBatch(ctx, records)
				inserted = err == nil
			}
			if inserted {
				err = client.CommitRecords(ctx, records...)
			}
			if err == nil {
				break
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			slog.WarnContext(ctx, "online_eval.retry", "inserted", inserted, "error", err)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Second):
			}
		}
		client.AllowRebalance()
	}
}
