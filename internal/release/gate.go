// Package release implements paired offline quality gates, stepped canary
// rollouts (5/25/50/100%), and fast/slow dual-path automatic circuit breaking.
package release

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

const DefaultMetric = "pass_rate"

var gateMetrics = []string{"pass_rate", "pass_pow_k", "pass_at_k", "tool_error_rate", "avg_agent_tokens", "cost_micros", "p99_latency_ms"}

func validMetric(metric string) bool { return slices.Contains(gateMetrics, metric) }

func secondaryMetrics(primary string, checks map[string]bool) []string {
	var secondary []string
	for _, m := range gateMetrics {
		if _, ok := checks[m]; ok && m != primary {
			secondary = append(secondary, m)
		}
	}
	return secondary
}

func gateTotals(stats protocol.RunStats) protocol.GateTotals {
	return protocol.GateTotals{
		Cases: stats.Cases, Trials: stats.Trials, Passed: stats.PassedTrials,
		PassRate: stats.PassRate, PassAtK: stats.PassAtK, PassPowK: stats.PassPowK,
		Calls: stats.Calls, Errors: stats.Errors, Tokens: stats.Tokens, P99: stats.P99,
		CostMicros: stats.CostMicros, SafetyVetos: stats.SafetyVetos, Sources: stats.Sources,
	}
}

// Keep the single-trial diagnostic names used by existing release clients.
func evidenceReason(err error, rows []protocol.EvalResult, expectedIDs []string, trialsPerCase int) string {
	if trialsPerCase > 1 || len(rows) != len(expectedIDs) {
		return err.Error()
	}
	seen := make(map[string]bool, len(rows))
	for _, r := range rows {
		if seen[r.CaseID] {
			return "duplicate case " + r.CaseID
		}
		seen[r.CaseID] = true
	}
	for _, id := range expectedIDs {
		if !seen[id] {
			return "missing case " + id
		}
	}
	return err.Error()
}

func EvaluateGate(primary string, baseline, candidate []protocol.EvalResult, expectedIDs []string, usesTools bool) protocol.GateResult {
	return EvaluateGateWithTrials(primary, baseline, candidate, expectedIDs, usesTools, 1)
}

// EvaluateGateWithTrials requires strict improvement on the primary metric.
func EvaluateGateWithTrials(primary string, baseline, candidate []protocol.EvalResult, expectedIDs []string, usesTools bool, trialsPerCase int) protocol.GateResult {
	return EvaluateGateWithOptions(primary, baseline, candidate, expectedIDs, usesTools, Options{TrialsPerCase: trialsPerCase})
}

func (o Options) statConfig() protocol.StatConfig {
	return protocol.StatConfig{Alpha: o.SignificanceAlpha, MinCases: o.MinStatCases, NonInferiorityMargin: o.NonInferiorityMargin, LatencyTolerance: o.LatencyTolerance, TrialsPerCase: o.TrialsPerCase}
}

func EvaluateGateWithOptions(primary string, baseline, candidate []protocol.EvalResult, expectedIDs []string, usesTools bool, opts Options) protocol.GateResult {
	opts = opts.withDefaults()
	trialsPerCase := opts.TrialsPerCase
	res := protocol.GateResult{Status: "GATE_PENDING", Checks: make(map[string]bool)}
	base, err := protocol.SummarizeResults(baseline, expectedIDs, trialsPerCase)
	if err != nil {
		if errors.Is(err, protocol.ErrExecutionFailed) {
			res.Status = "GATE_REJECTED"
		}
		res.Reason = evidenceReason(err, baseline, expectedIDs, trialsPerCase)
		return res
	}
	res.Baseline = gateTotals(base)
	cand, err := protocol.SummarizeResults(candidate, expectedIDs, trialsPerCase)
	if err != nil {
		if errors.Is(err, protocol.ErrExecutionFailed) {
			res.Status = "GATE_REJECTED"
		}
		res.Reason = evidenceReason(err, candidate, expectedIDs, trialsPerCase)
		return res
	}
	res.Candidate = gateTotals(cand)
	paired := protocol.PairRuns(baseline, candidate, expectedIDs, opts.statConfig())
	res.Wins, res.Losses, res.Ties = paired.Wins, paired.Losses, paired.Ties
	if base.CostMicros > 0 {
		res.CostROIRatio = float64(cand.CostMicros) / float64(base.CostMicros)
	}
	if cand.SafetyVetos > 0 {
		res.Checks["safety_veto"] = false
		res.Status, res.Reason = "REJECTED_SAFETY", "candidate triggered safety veto"
		return res
	}
	if !validMetric(primary) {
		res.Reason = "unknown primary metric"
		return res
	}
	if primary == "cost_micros" && base.CostMicros <= 0 {
		res.Reason = "baseline cost denominator missing"
		return res
	}
	if primary != "cost_micros" && base.Tokens <= 0 {
		res.Reason = "zero baseline token denominator"
		return res
	}

	if base.Calls == 0 || cand.Calls == 0 {
		if usesTools || base.Calls != cand.Calls || primary == "tool_error_rate" {
			res.Reason = "tool denominator missing"
			return res
		}
	} else {
		lhs := cand.Errors * base.Calls
		rhs := base.Errors * cand.Calls
		res.Checks["tool_error_rate"] = lhs < rhs || (primary != "tool_error_rate" && lhs == rhs)
	}

	res.Checks["pass_rate"] = cand.PassedTrials > base.PassedTrials || (primary != "pass_rate" && cand.PassedTrials == base.PassedTrials)
	if trialsPerCase > 1 || primary == "pass_pow_k" {
		res.Checks["pass_pow_k"] = cand.PassPowK > base.PassPowK || (primary != "pass_pow_k" && cand.PassPowK == base.PassPowK)
	}
	if trialsPerCase > 1 || primary == "pass_at_k" {
		res.Checks["pass_at_k"] = cand.PassAtK > base.PassAtK || (primary != "pass_at_k" && cand.PassAtK == base.PassAtK)
	}
	res.Checks["p99_latency_ms"] = cand.P99 < base.P99 || (primary != "p99_latency_ms" && float64(cand.P99) <= float64(base.P99)*(1+opts.LatencyTolerance))
	switch {
	case primary == "cost_micros":
		res.Checks["cost_micros"] = cand.CostMicros < base.CostMicros
	case primary == "avg_agent_tokens":
		res.Checks["avg_agent_tokens"] = cand.Tokens < base.Tokens
		if base.CostMicros > 0 {
			res.Checks["cost_micros"] = 10*cand.CostMicros < 11*base.CostMicros
		}
	case base.CostMicros > 0:
		res.Checks["cost_micros"] = 10*cand.CostMicros < 11*base.CostMicros
	default:
		res.Checks["avg_agent_tokens"] = 10*cand.Tokens < 11*base.Tokens
	}

	res.Significance = paired.Significance(primary, secondaryMetrics(primary, res.Checks)...)
	if opts.SignificanceAlpha > 0 {
		s := res.Significance
		switch {
		case s.LowPower && opts.LowPowerPolicy == "reject":
			res.Checks[primary] = false
			res.Status, res.Reason = "GATE_REJECTED", primary+" insufficient statistical power"
			return res
		case !s.LowPower:
			res.Checks[primary] = s.Significant
			for metric, c := range s.SecondaryChecks {
				res.Checks[metric] = c.Passed
			}
			if !s.Significant {
				res.Status, res.Reason = "GATE_REJECTED", primary+" improvement not statistically significant"
				return res
			}
		}
	}
	for _, metric := range gateMetrics {
		if passed, checked := res.Checks[metric]; checked && !passed {
			res.Status = "GATE_REJECTED"
			res.Reason = metric + " outside release bounds"
			return res
		}
	}
	res.Status = "READY_FOR_CANARY"
	return res
}

func EvaluateSealedGate(visibleGate protocol.GateResult, baseSealed, candSealed []protocol.EvalResult, expectedSealedIDs []string, trialsPerCase int, maxOverfitGap float64) protocol.SealedGateResult {
	return EvaluateSealedGateWithOptions(DefaultMetric, visibleGate, nil, baseSealed, candSealed, expectedSealedIDs, Options{TrialsPerCase: trialsPerCase, MaxOverfitGap: maxOverfitGap})
}

func EvaluateSealedGateWithOptions(primary string, visibleGate protocol.GateResult, candVisible, baseSealed, candSealed []protocol.EvalResult, expectedSealedIDs []string, opts Options) protocol.SealedGateResult {
	opts = opts.withDefaults()
	res := protocol.SealedGateResult{VisiblePassRate: visibleGate.Candidate.PassRate}
	base, err := protocol.SummarizeResults(baseSealed, expectedSealedIDs, opts.TrialsPerCase)
	var cand protocol.RunStats
	if err == nil {
		cand, err = protocol.SummarizeResults(candSealed, expectedSealedIDs, opts.TrialsPerCase)
	}
	if err != nil {
		res.Status = "SEALED_GATE_PENDING"
		// Only count diagnostics are free of case IDs and raw execution errors.
		res.Reason = "sealed evaluation evidence incomplete or invalid"
		var mismatch *protocol.ResultCountMismatch
		if errors.Is(err, protocol.ErrExecutionFailed) {
			res.Status, res.Reason = "GATE_REJECTED", "sealed evaluation execution failed"
		} else if errors.As(err, &mismatch) {
			res.Reason = err.Error()
		}
		return res
	}
	res.SealedPassRate = cand.PassRate
	res.SealedPassPowK = cand.PassPowK
	res.CandidateSafetyVetos = cand.SafetyVetos
	res.GeneralizationGap = res.VisiblePassRate - cand.PassRate
	visibleIDs := make([]string, len(candVisible))
	for i, r := range candVisible {
		visibleIDs[i] = r.CaseID
	}
	slices.Sort(visibleIDs)
	res.GeneralizationGapCILow, res.GeneralizationGapCIHigh = protocol.SealedGeneralizationCI(res.VisiblePassRate, candVisible, slices.Compact(visibleIDs), candSealed, expectedSealedIDs, opts.TrialsPerCase, opts.SignificanceAlpha)
	primary = cmp.Or(primary, DefaultMetric)
	checks := map[string]bool{
		"pass_rate":      cand.PassedTrials >= base.PassedTrials,
		"p99_latency_ms": float64(cand.P99) <= float64(base.P99)*(1+opts.LatencyTolerance),
	}
	if opts.TrialsPerCase > 1 || primary == "pass_pow_k" {
		checks["pass_pow_k"] = cand.PassPowK >= base.PassPowK
	}
	if base.CostMicros > 0 {
		checks["cost_micros"] = 10*cand.CostMicros < 11*base.CostMicros
	}
	sig := protocol.PairRuns(baseSealed, candSealed, expectedSealedIDs, opts.statConfig()).Significance(primary, secondaryMetrics(primary, checks)...)
	res.SealedSignificance = sig
	if _, ok := checks[primary]; !ok {
		checks[primary] = sig.Gain >= 0
	}
	lowPower := sig.LowPower || len(expectedSealedIDs) < opts.MinStatCases
	gap := res.GeneralizationGap
	if opts.SignificanceAlpha > 0 && !lowPower {
		gap = res.GeneralizationGapCILow
		margin := opts.NonInferiorityMargin
		switch primary {
		case "cost_micros", "avg_agent_tokens":
			margin = .10
		case "p99_latency_ms":
			margin = opts.LatencyTolerance
		}
		checks[primary] = sig.CILow >= -margin
		for m, c := range sig.SecondaryChecks {
			checks[m] = c.Passed
		}
	}
	switch {
	case cand.SafetyVetos > 0:
		res.Status, res.Reason = "REJECTED_SAFETY", "sealed safety veto triggered"
	case gap > opts.MaxOverfitGap:
		res.Status = "REJECTED_OVERFIT"
		res.Reason = fmt.Sprintf("generalization gap %.3f exceeds limit %.3f", gap, opts.MaxOverfitGap)
	case opts.SignificanceAlpha > 0 && lowPower && opts.LowPowerPolicy == "reject":
		res.Status, res.Reason = "GATE_REJECTED", "sealed evaluation insufficient statistical power"
	default:
		res.Status = "READY_FOR_CANARY"
		for _, m := range gateMetrics {
			if passed, ok := checks[m]; ok && !passed {
				res.Status, res.Reason = "GATE_REJECTED", m+" regressed on sealed dataset"
				break
			}
		}
	}
	return res
}
