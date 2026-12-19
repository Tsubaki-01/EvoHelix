package benchmark

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/collector"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/google/uuid"
)

var (
	assignedRe = regexp.MustCompile(`(?i)((?:api[_-]?key|(?:access[_-]?|refresh[_-]?)?token|secret|password)["']?\s*[:=]\s*)("(?:[^"\\]|\\.)*"|'[^']*'|[^\s"',;}]+)`)
	bearerRe   = regexp.MustCompile(`(?i)\bbearer\s+[^\s"',;)}]+`)
	tokenRe    = regexp.MustCompile(`(?i)\b(?:sk-[a-z0-9_-]+|eyJ[a-z0-9_-]+\.[a-z0-9_-]+\.[a-z0-9_-]+)`)
	emailRe    = regexp.MustCompile(`(?i)[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}`)
	idRe       = regexp.MustCompile(`\b[0-9]{17}[0-9Xx]\b`)
	phoneRe    = regexp.MustCompile(`(?:\+86[ -]?|\b(?:86[ -]?)?)1[3-9][0-9][ -]?[0-9]{4}[ -]?[0-9]{4}\b`)
)

func MaskPII(s string) string {
	s = bearerRe.ReplaceAllString(s, "Bearer [redacted]")
	s = assignedRe.ReplaceAllStringFunc(s, func(match string) string {
		parts := assignedRe.FindStringSubmatch(match)
		v := parts[2]
		if v[0] == '"' || v[0] == '\'' {
			return parts[1] + v[:1] + "[redacted]" + v[:1]
		}
		return parts[1] + "[redacted]"
	})
	s = tokenRe.ReplaceAllString(s, "[redacted]")
	s = emailRe.ReplaceAllString(s, "[email]")
	s = idRe.ReplaceAllString(s, "[id_number]")
	return phoneRe.ReplaceAllString(s, "[phone]")
}

func normalizedIdentity(input string) string {
	return strings.ToLower(strings.Join(strings.Fields(input), " "))
}

func IsTrainingSplit(input string) bool {
	return trainingIdentity(normalizedIdentity(MaskPII(input)))
}

func trainingIdentity(identity string) bool {
	return crc32.ChecksumIEEE([]byte(identity))%5 == 0
}

func maskOracle(o protocol.Oracle) protocol.Oracle {
	o.Expected = MaskPII(o.Expected)
	o.Rubric = MaskPII(o.Rubric)
	o.RubricItems = slices.Clone(o.RubricItems)
	for i := range o.RubricItems {
		o.RubricItems[i].Description = MaskPII(o.RubricItems[i].Description)
	}
	return o
}

type Badcase struct {
	FailedRubricID string `json:"failed_rubric_id,omitempty"`
	FailureContext string `json:"failure_context,omitempty"`
	TraceID        string `json:"trace_id"`
	ErrorType      string `json:"error_type"`
	ToolName       string `json:"tool_name"`
	SignalType     string `json:"signal_type"`
	Input          string `json:"input"`
	InputRef       string `json:"input_ref"`
	RecordingSetID string `json:"recording_set_id"`
	CorrectionText string `json:"correction_text"`
}

type traceRow struct {
	Badcase
	SignalValue   float64 `json:"signal_value"`
	EventType     string  `json:"event_type"`
	Tools         string  `json:"tools"`
	Status        string  `json:"status"`
	Slow          uint8   `json:"slow"`
	LoopDetected  uint8   `json:"loop_detected"`
	RubricResults string  `json:"rubric_results"`
	SemanticFail  uint8   `json:"semantic_fail"`
	Recent        uint8   `json:"recent"`
}

func ScanBadcases(ctx context.Context, ck *storage.ClickHouse, windowSeconds int, slowThresholdMS int64) ([]Badcase, error) {
	if windowSeconds <= 0 {
		return nil, invalidInput("window_seconds must be positive")
	}
	if slowThresholdMS <= 0 {
		slowThresholdMS = 1000
	}
	// Join by trace so late feedback and judge results retain the original request.
	query := fmt.Sprintf(`
WITH now() - INTERVAL %[1]d SECOND AS cutoff,
suspects AS (
  SELECT trace_id, 0 AS semantic, '' AS rubric_results FROM traces
  WHERE occurred_at >= cutoff AND (
    (error_type != '' AND event_type != 'feedback') OR status = 'error' OR latency_ms >= %[2]d
    OR loop_detected = 1
    OR ((event_type = 'feedback' OR signal_type != '') AND signal_value <= 0 AND lower(signal_type) NOT IN ('thumbs_up', 'positive', 'like'))
    OR arrayExists(x -> JSONExtractString(x,'error_type') != '' OR JSONExtractInt(x,'status') >= 400, JSONExtractArrayRaw(tools))
  )
  UNION ALL
  SELECT trace_id, 1 AS semantic, argMax(rubric_results, evaluated_at) AS rubric_results FROM trace_evaluations
  WHERE evaluated_at >= cutoff AND semantic_fail = 1 GROUP BY trace_id
)
SELECT event_id, trace_id, event_type, error_type, tool_name, signal_type, signal_value, correction_text,
       input, input_ref, recording_set_id, tools, status, loop_detected, semantic_fail, rubric_results,
       toUInt8(latency_ms >= %[2]d) AS slow, toUInt8(occurred_at >= cutoff) AS recent
FROM traces
INNER JOIN (SELECT trace_id, max(semantic) AS semantic_fail, max(rubric_results) AS rubric_results FROM suspects GROUP BY trace_id) AS matched USING (trace_id)
WHERE occurred_at >= cutoff OR event_type = 'request_finished'
ORDER BY occurred_at, event_id
LIMIT 1 BY event_id
FORMAT JSONEachRow`, windowSeconds, slowThresholdMS)
	sources := map[string]Badcase{}
	var events []traceRow
	err := ck.QueryJSONEachRow(ctx, query, func(line []byte) error {
		var row traceRow
		if err := json.Unmarshal(line, &row); err != nil {
			return err
		}
		if row.TraceID == "" {
			return fmt.Errorf("missing trace_id in ClickHouse row")
		}
		if row.EventType == "request_finished" {
			sources[row.TraceID] = row.Badcase
		}
		if row.Recent != 0 || row.SemanticFail != 0 {
			events = append(events, row)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	var bad []Badcase
	for _, ev := range events {
		b := ev.Badcase
		if src, ok := sources[b.TraceID]; ok {
			b.Input, b.InputRef, b.RecordingSetID = src.Input, src.InputRef, src.RecordingSetID
		}
		if ev.SemanticFail != 0 && ev.EventType == "request_finished" {
			semantic := Badcase{
				TraceID: b.TraceID, Input: b.Input, InputRef: b.InputRef,
				RecordingSetID: b.RecordingSetID, ErrorType: "semantic_fail",
			}
			if ev.RubricResults != "" {
				var results []protocol.RubricItemResult
				if err := json.Unmarshal([]byte(ev.RubricResults), &results); err != nil {
					return nil, fmt.Errorf("trace %s rubric_results: %w", b.TraceID, err)
				}
				var failed []string
				for _, item := range results {
					if !item.Passed {
						semantic.FailedRubricID = cmp.Or(semantic.FailedRubricID, item.ID)
						failed = append(failed, item.ID+": "+item.Evidence)
					}
				}
				semantic.FailureContext = strings.Join(failed, " | ")
			}
			bad = append(bad, semantic)
		}
		if ev.Recent == 0 {
			continue
		}
		feedback := ev.EventType == "feedback" || b.SignalType != ""
		if feedback && (ev.SignalValue > 0 || slices.Contains([]string{"thumbs_up", "positive", "like"}, strings.ToLower(b.SignalType))) {
			if ev.EventType == "feedback" {
				continue
			}
			feedback = false
		}
		if b.ErrorType == "" {
			switch {
			case feedback:
				b.ErrorType = "feedback"
			case ev.Status == "error":
				b.ErrorType = "request_error"
			case ev.LoopDetected != 0:
				b.ErrorType = "loop_detected"
			case ev.Slow != 0:
				b.ErrorType = "slow"
			}
		}
		if b.ErrorType != "" {
			bad = append(bad, b)
		}
		if ev.Tools == "" {
			continue
		}
		var tools []collector.Tool
		if err := json.Unmarshal([]byte(ev.Tools), &tools); err != nil {
			return nil, fmt.Errorf("trace %s tools: %w", ev.TraceID, err)
		}
		for _, tool := range tools {
			if tool.Status < 400 && tool.ErrorType == "" {
				continue
			}
			failure := b
			failure.ToolName = tool.Name
			failure.ErrorType = cmp.Or(tool.ErrorType, "tool_error")
			if failure.ToolName != b.ToolName || failure.ErrorType != b.ErrorType {
				bad = append(bad, failure)
			}
		}
	}
	return bad, nil
}

func addCluster(report *protocol.MineReport, clusters map[[3]string]int, b Badcase) {
	key := [3]string{b.ErrorType, b.ToolName, b.SignalType}
	idx, ok := clusters[key]
	if !ok {
		idx = len(report.Clusters)
		clusters[key] = idx
		report.Clusters = append(report.Clusters, protocol.FailureCluster{
			ErrorType: b.ErrorType, ToolName: b.ToolName, SignalType: b.SignalType,
			RepresentativeInput: b.Input,
		})
	}
	cluster := &report.Clusters[idx]
	cluster.Count++
	cluster.SampleTraces = sample(cluster.SampleTraces, b.TraceID)
}

func (s *Service) Mine(ctx context.Context, req protocol.MineRequest) (protocol.MineReport, error) {
	report := protocol.MineReport{WindowSeconds: cmp.Or(req.WindowSeconds, 3600)}
	rows, err := ScanBadcases(ctx, s.ClickHouse, report.WindowSeconds, s.SlowThresholdMS)
	if err != nil {
		return report, err
	}
	report.TotalScanned = len(rows)
	items, err := s.ListTriage(ctx, "approved")
	if err != nil {
		return report, err
	}
	approved := make(map[string]protocol.TriageItem)
	covered := make(map[string]bool)
	for _, b := range rows {
		covered[b.TraceID] = true
	}
	for _, item := range items {
		if item.Oracle == nil || !item.Oracle.HasScoringRule() {
			continue
		}
		if _, ok := approved[item.TraceID]; ok {
			continue
		}
		approved[item.TraceID] = item
		if req.DatasetVersion != "" && !covered[item.TraceID] && item.Input != "" {
			rows = append(rows, Badcase{TraceID: item.TraceID, Input: item.Input, ErrorType: item.ErrorType, ToolName: item.ToolName, SignalType: item.SignalType, CorrectionText: item.CorrectionText})
		}
	}
	clusters := map[[3]string]int{}
	seen := map[string]bool{}
	inputs := map[string]string{}
	dataset := protocol.Dataset{JudgeVersion: req.JudgeVersion}
	for i := range rows {
		b := &rows[i]
		if b.InputRef != "" {
			input, ok := inputs[b.InputRef]
			if !ok {
				raw, err := s.Objects.Get(ctx, b.InputRef)
				if err != nil {
					return report, err
				}
				input = MaskPII(string(raw))
				inputs[b.InputRef] = input
			}
			b.Input = input
		} else {
			b.Input = MaskPII(cmp.Or(b.Input, approved[b.TraceID].Input))
		}
		b.CorrectionText = MaskPII(b.CorrectionText)
		b.FailureContext = MaskPII(b.FailureContext)
	}
	var assignments []assignment
	if s.EmbeddingModel != "" && len(rows) > 0 {
		if s.Judge == nil {
			return report, errors.New("embedding client not configured")
		}
		assignments, report.Clusters, err = s.embedFailures(ctx, rows)
		if err != nil {
			slog.WarnContext(ctx, "benchmark.embed_fallback", "error", err)
		}
	}
	for i, b := range rows {
		if assignments == nil {
			addCluster(&report, clusters, b)
		}

		ann := req.Annotations[b.TraceID]
		item, reviewed := approved[b.TraceID]
		annotated := ann.Oracle.HasScoringRule()
		if !reviewed && (!annotated || b.Input == "") {
			added, err := s.enqueue(ctx, b)
			if err != nil {
				return report, err
			}
			if added {
				report.TriageAdded++
			}
			continue
		}
		if b.Input == "" {
			continue
		}
		if !annotated {
			ann.Oracle = *item.Oracle
		}
		var identity string
		var train bool
		if assignments != nil {
			identity = assignments[i].id
			train = assignments[i].split == "train"
		} else {
			identity = normalizedIdentity(b.Input)
			train = trainingIdentity(identity)
		}
		if seen[identity] {
			continue
		}
		seen[identity] = true
		if train {
			report.TrainingSplit = append(report.TrainingSplit, b.TraceID)
			continue
		}
		report.EvalSplit = append(report.EvalSplit, b.TraceID)
		dataset.Cases = append(dataset.Cases, protocol.EvalCase{
			ID: cmp.Or(ann.CaseID, b.TraceID), SourceTraceID: b.TraceID, Input: b.Input,
			RecordingSetID: b.RecordingSetID, Tools: ann.Tools, Oracle: maskOracle(ann.Oracle),
		})
	}
	if req.DatasetVersion != "" && len(dataset.Cases) > 0 {
		if err := s.Scheduler.PutDataset(ctx, req.DatasetVersion, dataset); err != nil {
			return report, err
		}
		report.DatasetVersion = req.DatasetVersion
	}
	err = s.maybeTriggerOptimizer(ctx, req, &report)
	return report, err
}

func (s *Service) maybeTriggerOptimizer(ctx context.Context, req protocol.MineRequest, report *protocol.MineReport) error {
	if s.Optimizer == nil || (!req.TriggerOptimizer && (s.MinTriggerCount <= 0 || report.TotalScanned < s.MinTriggerCount)) {
		return nil
	}
	reason := "badcase_threshold"
	if req.TriggerOptimizer {
		reason = "manual"
	}
	report.TriggerID = uuid.NewString()
	result, err := s.Optimizer.Trigger(ctx, protocol.OptimizeTriggerRequest{
		TriggerID: report.TriggerID, Reason: reason, ParentVersion: req.ParentVersion,
		VisibleDatasetVersion: report.DatasetVersion, SealedDatasetRef: req.SealedDatasetRef,
		ClusterSummary: report.Clusters, PlatformEndpoints: s.PlatformEndpoints, TriggeredAt: time.Now().UTC(),
	})
	if err != nil {
		return err
	}
	report.Triggered = result.Accepted
	return nil
}
