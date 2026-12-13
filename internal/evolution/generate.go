// Package evolution mines production badcases from ClickHouse, redacts PII,
// splits examples from regression cases, and generates versioned candidate configs.
package evolution

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"regexp"
	"strings"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/configcenter"
	"github.com/Tsubaki-01/EvoHelix/internal/eval"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/proxy"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
)

var (
	phoneRe    = regexp.MustCompile(`(?:\+86[ -]?)?1[3-9][0-9]{9}\b`)
	secretRe   = regexp.MustCompile(`(?i)\b(?:sk-[a-z0-9_-]{6,}|eyJ[a-z0-9_-]+\.[a-z0-9_-]+\.[a-z0-9_-]+)\b`)
	bearerRe   = regexp.MustCompile(`(?i)\bbearer\s+[^\s"',;)}]+`)
	assignedRe = regexp.MustCompile(`(?i)((?:api[_-]?key|access[_-]?token|refresh[_-]?token|token|secret|password)["']?\s*[:=]\s*["']?)([^\s"',;}]+)`)
)

func maskPII(s string) string {
	s = assignedRe.ReplaceAllString(s, "${1}[redacted]")
	s = bearerRe.ReplaceAllString(s, "Bearer [redacted]")
	s = secretRe.ReplaceAllString(s, "[redacted]")
	return phoneRe.ReplaceAllString(s, "[phone]")
}

func normalizedIdentity(input string) string {
	return strings.Join(strings.Fields(maskPII(input)), " ")
}

// isTrainingSplit deterministically partitions ~20% of unique inputs into
// generation examples and ~80% into held-out regression cases to avoid data leakage.
func isTrainingSplit(input string) bool {
	return crc32.ChecksumIEEE([]byte(normalizedIdentity(input)))%5 == 0
}

type Annotation struct {
	CaseID        string              `json:"case_id,omitempty"`
	Tools         []protocol.ToolCall `json:"tools,omitempty"`
	Oracle        protocol.Oracle     `json:"oracle"`
	ExampleAnswer string              `json:"example_answer,omitempty"`
}

type Plan struct {
	WindowSeconds int                   `json:"window_seconds"`
	Parent        string                `json:"parent_version"`
	Dataset       string                `json:"dataset_version"`
	Candidate     string                `json:"candidate_version"`
	Judge         string                `json:"judge_version"`
	Metric        string                `json:"primary_metric"`
	Strategy      string                `json:"strategy,omitempty"` // "few_shot" (default) or "llm_diff"
	Submit        bool                  `json:"submit_release"`
	Annotations   map[string]Annotation `json:"annotations"`
}

type Lead struct {
	Trace  string `json:"source_trace_id"`
	Error  string `json:"error_type"`
	Tool   string `json:"tool_name,omitempty"`
	Input  string `json:"input,omitempty"`
	Reason string `json:"reason"`
}

type ErrorGroup struct {
	Error  string   `json:"error_type"`
	Tool   string   `json:"tool_name,omitempty"`
	Traces []string `json:"source_traces"`
}

type Report struct {
	Parent     string       `json:"parent_version,omitempty"`
	Dataset    string       `json:"dataset_version,omitempty"`
	Candidate  string       `json:"candidate_version,omitempty"`
	Examples   []string     `json:"example_traces,omitempty"`
	Regression []string     `json:"regression_traces,omitempty"`
	Leads      []Lead       `json:"leads"`
	Groups     []ErrorGroup `json:"groups,omitempty"`
	Release    string       `json:"release_id,omitempty"`
}

type Service struct {
	Jobs            eval.Jobs
	ClickHouse      *storage.ClickHouse
	Policies        *proxy.PolicyRegistry
	SlowThresholdMS int64
	Strategies      map[string]EvolutionStrategy
	Submit          func(ctx context.Context, dataset, parent, candidate, metric string) (string, error)
}

func (s Service) policies() *proxy.PolicyRegistry {
	if s.Policies != nil {
		return s.Policies
	}
	return proxy.DefaultPolicies()
}

func (s Service) strategy(name string) EvolutionStrategy {
	if name == "" {
		name = "few_shot"
	}
	if s.Strategies != nil {
		if strat, ok := s.Strategies[name]; ok {
			return strat
		}
	}
	return FewShotStrategy{}
}

func (s Service) orderToolCalls(b badcase, ann Annotation, recorded []proxy.RecordedCall) ([]protocol.ToolCall, error) {
	expected := ann.Tools
	if expected == nil {
		for _, t := range b.tools {
			expected = append(expected, protocol.ToolCall{Name: t.Name})
		}
	}
	if len(expected) != len(recorded) {
		return nil, errors.New("tool count differs from sealed recording")
	}

	policies := s.policies()
	seq := make(map[string]int)
	out := make([]protocol.ToolCall, 0, len(expected))
	for _, want := range expected {
		var targetKey string
		if len(want.Args) > 0 {
			var err error
			targetKey, _, err = policies.SequenceKeys(want.Name, want.Args)
			if err != nil {
				return nil, err
			}
		}

		var chosen *proxy.RecordedCall
		var chosenKey string
		for i := range recorded {
			rec := &recorded[i]
			if rec.Tool != want.Name {
				continue
			}
			key, _, err := policies.SequenceKeys(rec.Tool, rec.Args)
			if err != nil {
				return nil, err
			}
			if rec.Occurrence != seq[key] || (targetKey != "" && targetKey != key) {
				continue
			}
			if chosen != nil {
				return nil, errors.New("ambiguous tool call order; annotate explicit tool args")
			}
			chosen, chosenKey = rec, key
		}
		if chosen == nil {
			return nil, errors.New("required tool call absent from sealed recording")
		}
		if maskPII(string(chosen.Args)) != string(chosen.Args) {
			return nil, errors.New("tool arguments contain unredacted sensitive data")
		}
		seq[chosenKey]++
		out = append(out, protocol.ToolCall{Name: chosen.Tool, Args: chosen.Args})
	}
	return out, nil
}

func (s Service) buildCase(ctx context.Context, b badcase, ann Annotation, judgeVersion string) (protocol.EvalCase, string, error) {
	src := b.source
	input := src.Input
	if src.State == "object" && src.InputRef != "" {
		raw, err := s.Jobs.Objects.Get(ctx, src.InputRef)
		if errors.Is(err, storage.ErrNotFound) {
			return protocol.EvalCase{}, "input object missing", nil
		}
		if err != nil {
			return protocol.EvalCase{}, "", err
		}
		input = string(raw)
	} else if src.State != "inline" || input == "" {
		return protocol.EvalCase{}, "incomplete source input", nil
	}

	evalCase := protocol.EvalCase{
		ID:             src.Trace,
		SourceTraceID:  src.Trace,
		Input:          maskPII(input),
		RecordingSetID: src.Set,
		Oracle:         ann.Oracle,
	}
	if ann.CaseID != "" {
		evalCase.ID = ann.CaseID
	}
	evalCase.Oracle.Expected = maskPII(evalCase.Oracle.Expected)
	evalCase.Oracle.Rubric = maskPII(evalCase.Oracle.Rubric)
	if maskPII(evalCase.Oracle.Pattern) != evalCase.Oracle.Pattern || maskPII(string(evalCase.Oracle.Schema)) != string(evalCase.Oracle.Schema) {
		return evalCase, "oracle rules contain unredacted values", nil
	}
	o := evalCase.Oracle
	if o.Expected == "" && o.Pattern == "" && len(o.Schema) == 0 && o.Rubric == "" {
		return evalCase, "missing scoring annotation", nil
	}
	if o.Rubric != "" && (judgeVersion == "" || o.Model == "") {
		return evalCase, "rubric requires fixed judge_version and model", nil
	}

	if len(b.tools)+len(ann.Tools) > 0 {
		if src.Set == "" {
			return evalCase, "missing recording_set_id", nil
		}
		caseID, recorded, err := proxy.CallsForTrace(ctx, s.Jobs.Objects, src.Set, src.Trace, ann.CaseID)
		if errors.Is(err, storage.ErrNotFound) {
			return evalCase, "no sealed recording for source trace", nil
		}
		if errors.Is(err, proxy.ErrAmbiguousSource) {
			return evalCase, err.Error(), nil
		}
		if err != nil {
			return evalCase, "", err
		}
		evalCase.ID = caseID
		evalCase.Tools, err = s.orderToolCalls(b, ann, recorded)
		if err != nil {
			return evalCase, err.Error(), nil
		}
	}
	return evalCase, "", nil
}

func (s Service) collect(ctx context.Context, plan Plan) (protocol.Dataset, []Example, Report, error) {
	window := plan.WindowSeconds
	if window == 0 {
		window = 3600
	}
	rows, err := scanBadcases(ctx, s.ClickHouse, window, s.SlowThresholdMS)
	dataset := protocol.Dataset{JudgeVersion: plan.Judge}
	report := Report{Leads: []Lead{}}
	if err != nil {
		return dataset, nil, report, err
	}

	type dedupKey struct{ errorType, tool, input string }
	accepted := make(map[string]bool)
	caseIDs := make(map[string]bool)
	seenLeads := make(map[dedupKey]bool)
	grouped := make(map[dedupKey]bool)
	groupIndex := make(map[[2]string]int)
	var examples []Example

	for _, row := range rows {
		ann := plan.Annotations[row.source.Trace]
		evalCase, skipReason, err := s.buildCase(ctx, row, ann, plan.Judge)
		if err != nil {
			return dataset, nil, report, err
		}

		idKey := normalizedIdentity(evalCase.Input)
		groupInput := idKey
		if groupInput == "" {
			groupInput = row.source.Trace
		}
		gk := dedupKey{row.errorType, row.tool, groupInput}
		if !grouped[gk] {
			pair := [2]string{row.errorType, row.tool}
			idx, exists := groupIndex[pair]
			if !exists {
				idx = len(report.Groups)
				groupIndex[pair] = idx
				report.Groups = append(report.Groups, ErrorGroup{Error: row.errorType, Tool: row.tool})
			}
			report.Groups[idx].Traces = append(report.Groups[idx].Traces, row.source.Trace)
			grouped[gk] = true
		}

		if accepted[idKey] {
			continue
		}
		if skipReason == "" {
			if isTrainingSplit(evalCase.Input) {
				answer := ann.ExampleAnswer
				if answer == "" {
					answer = evalCase.Oracle.Expected
				}
				if answer == "" {
					skipReason = "generation requires corrected example_answer"
				} else {
					examples = append(examples, Example{Input: evalCase.Input, Answer: maskPII(answer), Trace: evalCase.SourceTraceID})
					report.Examples = append(report.Examples, evalCase.SourceTraceID)
				}
			} else if caseIDs[evalCase.ID] {
				skipReason = "duplicate case_id within dataset"
			} else {
				caseIDs[evalCase.ID] = true
				dataset.Cases = append(dataset.Cases, evalCase)
				report.Regression = append(report.Regression, evalCase.SourceTraceID)
			}
		}
		if skipReason == "" {
			accepted[idKey] = true
			continue
		}
		leadKey := dedupKey{row.errorType, row.tool, groupInput}
		if !seenLeads[leadKey] {
			report.Leads = append(report.Leads, Lead{
				Trace:  row.source.Trace,
				Error:  row.errorType,
				Tool:   row.tool,
				Input:  evalCase.Input,
				Reason: skipReason,
			})
			seenLeads[leadKey] = true
		}
	}
	return dataset, examples, report, nil
}

func (s Service) saveJSON(ctx context.Context, key string, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return s.Jobs.Objects.Put(ctx, key, raw)
}

func (s Service) saveImmutableJSON(ctx context.Context, key string, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	err = s.Jobs.Objects.Create(ctx, key, raw)
	if errors.Is(err, storage.ErrExists) {
		existing, getErr := s.Jobs.Objects.Get(ctx, key)
		if getErr != nil {
			return getErr
		}
		if bytes.Equal(existing, raw) {
			return nil
		}
	}
	return err
}

// Generate turns annotated badcases into a frozen golden regression set, a candidate
// configuration, lineage metadata, and optionally submits a paired release.
func (s Service) Generate(ctx context.Context, plan Plan) (Report, error) {
	dataset, examples, report, err := s.collect(ctx, plan)
	if err != nil {
		return report, err
	}
	if err := s.saveJSON(ctx, "evolution/leads/latest.json", report); err != nil {
		return report, err
	}
	if len(dataset.Cases) == 0 || len(examples) == 0 {
		return report, errors.New("generation requires both annotated regression cases and corrected examples")
	}
	if err := eval.ValidateDataset(dataset); err != nil {
		return report, err
	}
	if plan.Parent == "" {
		return report, errors.New("parent_version required")
	}
	if plan.Dataset == "" {
		plan.Dataset = fmt.Sprintf("golden_set_v%d", time.Now().UnixNano())
	}
	if plan.Candidate == "" {
		plan.Candidate = plan.Parent + "-" + plan.Dataset
	}

	parentCfg, err := configcenter.Get(ctx, s.Jobs.Etcd, plan.Parent)
	if err != nil {
		return report, err
	}
	report.Parent, report.Dataset, report.Candidate = plan.Parent, plan.Dataset, plan.Candidate

	if err := s.saveImmutableJSON(ctx, eval.DatasetKey(plan.Dataset), dataset); err != nil {
		return report, err
	}
	proposal, err := s.strategy(plan.Strategy).Generate(ctx, parentCfg, examples)
	if err != nil {
		return report, err
	}
	report.Examples = proposal.Sources
	if err := configcenter.Put(ctx, s.Jobs.Etcd, plan.Candidate, proposal.Config); err != nil {
		return report, err
	}

	lineage := report
	lineage.Leads = nil
	lineage.Groups = nil
	if err := s.saveImmutableJSON(ctx, "evolution/versions/"+plan.Candidate+".json", lineage); err != nil {
		return report, err
	}

	if plan.Submit {
		if s.Submit == nil {
			return report, errors.New("release submitter unavailable")
		}
		metric := plan.Metric
		if metric == "" {
			metric = "pass_rate"
		}
		report.Release, err = s.Submit(ctx, plan.Dataset, plan.Parent, plan.Candidate, metric)
	}
	return report, err
}
