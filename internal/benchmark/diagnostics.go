package benchmark

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

func sample(samples []string, value string) []string {
	if value != "" && len(samples) < 5 {
		return append(samples, value)
	}
	return samples
}

func (s *Service) Diagnostics(ctx context.Context, jobID string) (protocol.JobDiagnostics, error) {
	job, err := s.Scheduler.GetJob(ctx, jobID)
	if err != nil {
		return protocol.JobDiagnostics{}, err
	}
	d := protocol.JobDiagnostics{JobID: job.JobID, DatasetVersion: job.DatasetVersion, ConfigVersion: job.ConfigVersion, TotalTrials: len(job.Results)}
	rubrics := map[string]protocol.RubricFailureStat{}
	writes := map[string]protocol.WriteFailureStat{}
	tools := map[string]protocol.ToolFailureStat{}
	for _, r := range job.Results {
		if r.SafetyVeto {
			d.SafetyVetos++
		}
		for _, item := range r.RubricResults {
			if item.Passed {
				continue
			}
			stat := rubrics[item.ID]
			stat.ID, stat.Level = item.ID, item.Level
			stat.FailCount++
			stat.SampleEvidences = sample(stat.SampleEvidences, item.Evidence)
			rubrics[item.ID] = stat
		}
		for _, check := range r.WriteChecks {
			if check.Passed {
				continue
			}
			stat := writes[check.Tool]
			stat.Tool = check.Tool
			stat.FailCount++
			stat.SampleReasons = sample(stat.SampleReasons, check.Reason)
			writes[check.Tool] = stat
		}
		if r.Passed {
			continue
		}
		d.FailedTrials++
		d.SampleFailureArtifacts = sample(d.SampleFailureArtifacts, r.ArtifactsRef)
		if s.Objects == nil || r.ArtifactsRef == "" {
			continue
		}
		raw, err := s.Objects.Get(ctx, r.ArtifactsRef)
		var artifacts protocol.InvokeArtifacts
		if err == nil {
			err = json.Unmarshal(raw, &artifacts)
		}
		if err != nil {
			slog.WarnContext(ctx, "benchmark.artifact_skipped", "ref", r.ArtifactsRef, "error", err)
			continue
		}
		for _, step := range artifacts.Steps {
			if step.Tool == "" || (step.Status < 400 && step.Error == "") {
				continue
			}
			stat := tools[step.Tool]
			stat.Tool = step.Tool
			stat.ErrorCount++
			tools[step.Tool] = stat
		}
	}
	if d.TotalTrials > 0 {
		d.PassRate = float64(d.TotalTrials-d.FailedTrials) / float64(d.TotalTrials)
	}
	d.TopFailedRubrics = slices.SortedFunc(maps.Values(rubrics), func(a, b protocol.RubricFailureStat) int {
		return cmp.Or(b.FailCount-a.FailCount, cmp.Compare(a.ID, b.ID))
	})
	d.TopWriteFailures = slices.SortedFunc(maps.Values(writes), func(a, b protocol.WriteFailureStat) int {
		return cmp.Or(b.FailCount-a.FailCount, cmp.Compare(a.Tool, b.Tool))
	})
	d.TopToolErrors = slices.SortedFunc(maps.Values(tools), func(a, b protocol.ToolFailureStat) int {
		return cmp.Or(b.ErrorCount-a.ErrorCount, cmp.Compare(a.Tool, b.Tool))
	})
	return d, nil
}

func (s *Service) DraftRubrics(ctx context.Context, req protocol.DraftRubricsRequest) (protocol.DraftRubricsResponse, error) {
	var resp protocol.DraftRubricsResponse
	if req.JudgeModel == "" || len(req.Cases) == 0 {
		return resp, invalidInput("judge_model and cases required")
	}
	if s.Judge == nil {
		return resp, errors.New("rubric judge is not configured")
	}
	judge := evalJudge(s.Judge)
	for _, c := range req.Cases {
		payload, err := json.Marshal(map[string]any{"case": c, "domain_hint": req.DomainHint})
		if err != nil {
			return protocol.DraftRubricsResponse{}, err
		}
		reply, err := judge.Complete(ctx, model.Request{Model: req.JudgeModel, ResponseFormat: map[string]any{"type": "json_object"}, Messages: []model.Message{
			{Role: "system", Content: `Draft a scoring rubric for the given case. Return only JSON {"items":[{"id":"...","level":"essential","description":"..."}]}. Use unique IDs and levels essential, important, pitfall or veto.`},
			{Role: "user", Content: string(payload)},
		}})
		if err != nil {
			return protocol.DraftRubricsResponse{}, err
		}
		var draft struct {
			Items []protocol.RubricItem `json:"items"`
		}
		if err := json.Unmarshal([]byte(protocol.ExtractJSONObject(reply.Content)), &draft); err != nil {
			return protocol.DraftRubricsResponse{}, fmt.Errorf("case %s draft: %w", c.ID, err)
		}
		if len(draft.Items) == 0 {
			return protocol.DraftRubricsResponse{}, fmt.Errorf("case %s: empty rubric draft", c.ID)
		}
		if err := protocol.ValidateRubric(draft.Items); err != nil {
			return protocol.DraftRubricsResponse{}, fmt.Errorf("case %s: %w", c.ID, err)
		}
		c.Oracle.RubricItems = draft.Items
		c.Oracle.Model = req.JudgeModel
		resp.Cases = append(resp.Cases, c)
	}
	return resp, nil
}
