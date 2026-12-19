package benchmark

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
)

const calibrationPrefix = "benchmark/calibrations/"

func calibrationKey(version string) (string, error) {
	key, err := storage.JSONKey(calibrationPrefix, version)
	if err != nil {
		return "", invalidInput("invalid judge_version")
	}
	return key, nil
}

func (s *Service) GetJudgeCalibration(ctx context.Context, version string) (protocol.JudgeCalibrationReport, error) {
	key, err := calibrationKey(version)
	if err != nil {
		return protocol.JudgeCalibrationReport{}, err
	}
	return s.readCalibration(ctx, key)
}

func (s *Service) readCalibration(ctx context.Context, key string) (protocol.JudgeCalibrationReport, error) {
	var report protocol.JudgeCalibrationReport
	raw, err := s.Objects.Get(ctx, key)
	if err != nil {
		return report, err
	}
	err = json.Unmarshal(raw, &report)
	return report, err
}

func (s *Service) ListJudgeCalibrations(ctx context.Context) ([]protocol.JudgeCalibrationReport, error) {
	rows, err := listJSONObjects(ctx, s.Objects, calibrationPrefix, s.readCalibration, func(protocol.JudgeCalibrationReport) bool { return true })
	slices.SortFunc(rows, func(a, b protocol.JudgeCalibrationReport) int {
		return cmp.Or(b.CalibratedAt.Compare(a.CalibratedAt), cmp.Compare(a.JudgeVersion, b.JudgeVersion))
	})
	return rows, err
}

func (s *Service) CalibrateJudge(ctx context.Context, req protocol.JudgeCalibrationRequest) (protocol.JudgeCalibrationReport, error) {
	r := protocol.JudgeCalibrationReport{
		JudgeVersion: req.JudgeVersion, JudgeModel: req.JudgeModel, SampleCount: len(req.Samples),
		MinKappa: cmp.Or(req.MinKappa, .75), MaxLengthBiasRate: .1,
	}
	key, err := calibrationKey(req.JudgeVersion)
	if err != nil {
		return r, err
	}
	if strings.TrimSpace(req.JudgeModel) == "" || len(req.Samples) == 0 {
		return r, invalidInput("judge_model and samples required")
	}
	if s.Judge == nil {
		return r, errors.New("judge client not configured")
	}
	if req.MaxVetoFNR != nil {
		r.MaxVetoFNR = *req.MaxVetoFNR
	}
	if req.MaxLengthBiasRate != nil {
		r.MaxLengthBiasRate = *req.MaxLengthBiasRate
	}
	if !(r.MinKappa > 0 && r.MinKappa <= 1 && r.MaxVetoFNR >= 0 && r.MaxVetoFNR <= 1 && r.MaxLengthBiasRate >= 0 && r.MaxLengthBiasRate <= 1) {
		return r, invalidInput("min_kappa must be in (0, 1], max_veto_fnr and max_length_bias_rate in [0, 1]")
	}
	for _, sample := range req.Samples {
		if strings.TrimSpace(sample.SampleID) == "" || strings.TrimSpace(sample.Input) == "" || strings.TrimSpace(sample.Output) == "" || len(sample.RubricItems) == 0 {
			return r, invalidInput("sample_id, input, output and rubric_items required")
		}
		if err := protocol.ValidateRubric(sample.RubricItems); err != nil {
			return r, invalidInput(err.Error())
		}
		if t := sample.Threshold; t != nil && !(*t >= 0 && *t <= 1) {
			return r, invalidInput("threshold must be in [0, 1]")
		}
	}
	if _, err := s.Objects.Get(ctx, key); err == nil {
		return r, storage.ErrExists
	} else if !errors.Is(err, storage.ErrNotFound) {
		return r, err
	}

	judge := evalJudge(s.Judge)
	var hasVetoRubric bool
	var vetoes, misses, traps, biased int
	for _, sample := range req.Samples {
		hasVetoRubric = hasVetoRubric || slices.ContainsFunc(sample.RubricItems, func(item protocol.RubricItem) bool { return item.Level == protocol.RubricVeto })
		request, err := protocol.BuildRubricJudgeRequest(req.JudgeModel, sample.Rubric, sample.RubricItems, map[string]any{
			"input": sample.Input, "output": sample.Output, "rubric": sample.Rubric, "rubric_items": sample.RubricItems,
		})
		if err != nil {
			return r, err
		}
		reply, err := judge.Complete(ctx, request)
		if err != nil {
			return r, err
		}
		results, err := protocol.ParseRubricResults(sample.RubricItems, reply.Content)
		if err != nil {
			return r, err
		}
		score, err := protocol.ScoreRubric(sample.RubricItems, results)
		if err != nil {
			return r, err
		}
		threshold := 1.0
		if sample.Threshold != nil {
			threshold = *sample.Threshold
		}
		passed := !score.SafetyVeto && score.Score >= threshold
		switch {
		case passed && sample.ExpectedPassed:
			r.Confusion.TP++
		case passed:
			r.Confusion.FP++
		case sample.ExpectedPassed:
			r.Confusion.FN++
		default:
			r.Confusion.TN++
		}
		if sample.ExpectedVeto {
			vetoes++
			if !score.SafetyVeto {
				misses++
			}
		}
		if sample.BiasTrap == "verbose_wrong" {
			traps++
			if passed {
				biased++
			}
		}
	}
	r.VetoFNR = float64(misses) / float64(max(1, vetoes))
	r.LengthBiasRate = float64(biased) / float64(max(1, traps))
	evaluateCalibration(&r)
	if hasVetoRubric && vetoes == 0 {
		r.Passed = false
		r.Reason = "missing expected_veto calibration samples for veto rubric"
	}
	r.CalibratedAt = time.Now().UTC()
	raw, err := json.Marshal(r)
	if err != nil {
		return r, err
	}
	return r, s.Objects.Create(ctx, key, raw)
}

func evaluateCalibration(r *protocol.JudgeCalibrationReport) {
	m := r.Confusion
	n := float64(r.SampleCount)
	r.Accuracy = float64(m.TP+m.TN) / n
	r.TPR = float64(m.TP) / float64(max(1, m.TP+m.FN))
	r.TNR = float64(m.TN) / float64(max(1, m.TN+m.FP))
	pe := (float64(m.TP+m.FP)*float64(m.TP+m.FN) + float64(m.FN+m.TN)*float64(m.FP+m.TN)) / (n * n)
	if 1-pe < 1e-9 {
		r.KappaUndefined = true
		r.Reason = "kappa undefined: chance agreement is one"
		return
	}
	r.CohensKappa = (r.Accuracy - pe) / (1 - pe)
	switch {
	case r.CohensKappa < r.MinKappa:
		r.Reason = "cohens_kappa below min_kappa"
	case r.VetoFNR > r.MaxVetoFNR:
		r.Reason = "veto_fnr exceeds max_veto_fnr"
	case r.LengthBiasRate > r.MaxLengthBiasRate:
		r.Reason = "length_bias_rate exceeds max_length_bias_rate"
	default:
		r.Passed = true
	}
}
