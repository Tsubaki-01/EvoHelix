// Package release implements paired offline quality gates, stepped canary
// rollouts (5/25/50/100%), and fast/slow dual-path automatic circuit breaking.
package release

import (
	"errors"
	"fmt"
	"slices"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

const DefaultMetric = "pass_rate"

var gateMetrics = []string{"pass_rate", "pass_pow_k", "pass_at_k", "tool_error_rate", "avg_agent_tokens", "cost_micros", "p99_latency_ms"}

func validMetric(metric string) bool { return slices.Contains(gateMetrics, metric) }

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
		if r.ExecutionError != "" {
			return "execution error: " + err.Error()
		}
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
	res := protocol.GateResult{Status: "GATE_PENDING", Checks: make(map[string]bool)}
	base, err := protocol.SummarizeResults(baseline, expectedIDs, trialsPerCase)
	if err != nil {
		res.Reason = evidenceReason(err, baseline, expectedIDs, trialsPerCase)
		return res
	}
	res.Baseline = gateTotals(base)
	cand, err := protocol.SummarizeResults(candidate, expectedIDs, trialsPerCase)
	if err != nil {
		res.Reason = evidenceReason(err, candidate, expectedIDs, trialsPerCase)
		return res
	}
	res.Candidate = gateTotals(cand)
	paired := protocol.CompareRuns("", "", baseline, candidate, trialsPerCase, trialsPerCase)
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
	res.Checks["p99_latency_ms"] = cand.P99 < base.P99 || (primary != "p99_latency_ms" && cand.P99 == base.P99)
	if primary == "cost_micros" {
		res.Checks["cost_micros"] = cand.CostMicros < base.CostMicros
	} else {
		if primary == "avg_agent_tokens" {
			res.Checks["avg_agent_tokens"] = cand.Tokens < base.Tokens
		} else {
			res.Checks["avg_agent_tokens"] = 10*cand.Tokens < 11*base.Tokens
		}
		if base.CostMicros > 0 {
			res.Checks["cost_micros"] = 10*cand.CostMicros < 11*base.CostMicros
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
	opts := (Options{TrialsPerCase: trialsPerCase, MaxOverfitGap: maxOverfitGap}).withDefaults()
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
		if errors.As(err, &mismatch) {
			res.Reason = err.Error()
		}
		return res
	}
	res.SealedPassRate = cand.PassRate
	res.SealedPassPowK = cand.PassPowK
	res.CandidateSafetyVetos = cand.SafetyVetos
	res.GeneralizationGap = res.VisiblePassRate - cand.PassRate
	switch {
	case cand.SafetyVetos > 0:
		res.Status, res.Reason = "REJECTED_SAFETY", "sealed safety veto triggered"
	case res.GeneralizationGap > opts.MaxOverfitGap:
		res.Status = "REJECTED_OVERFIT"
		res.Reason = fmt.Sprintf("generalization gap %.3f exceeds limit %.3f", res.GeneralizationGap, opts.MaxOverfitGap)
	case cand.PassedTrials < base.PassedTrials:
		res.Status, res.Reason = "GATE_REJECTED", "sealed pass_rate regressed below baseline"
	default:
		res.Status = "READY_FOR_CANARY"
	}
	return res
}
