// Package release implements paired offline quality gates, stepped canary
// rollouts (5/25/50/100%), and fast/slow dual-path automatic circuit breaking.
package release

import (
	"fmt"
	"math"
	"sort"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

const DefaultMetric = "pass_rate"

func validMetric(metric string) bool {
	switch metric {
	case "pass_rate", "tool_error_rate", "avg_agent_tokens", "p99_latency_ms":
		return true
	default:
		return false
	}
}

func summarizeResults(rows []protocol.EvalResult, expectedIDs []string) (protocol.GateTotals, error) {
	var totals protocol.GateTotals
	seen := make(map[string]bool, len(rows))
	latencies := make([]int64, 0, len(rows))

	for _, r := range rows {
		if r.ExecutionError != "" {
			return totals, fmt.Errorf("case %s execution error: %s", r.CaseID, r.ExecutionError)
		}
		if r.JudgeRequired && r.JudgeScore == nil {
			return totals, fmt.Errorf("case %s missing judge score", r.CaseID)
		}
		if score := r.JudgeScore; score != nil && !(*score >= 0 && *score <= 1) {
			return totals, fmt.Errorf("case %s invalid judge score", r.CaseID)
		}
		if seen[r.CaseID] {
			return totals, fmt.Errorf("duplicate case %s", r.CaseID)
		}
		seen[r.CaseID] = true
		totals.Cases++
		if r.Passed {
			totals.Passed++
		}
		totals.Calls += r.ToolCallCount
		totals.Errors += r.ToolErrorCount
		totals.Tokens += r.TokenUsage
		latencies = append(latencies, r.LatencyMS)
	}

	if len(rows) != len(expectedIDs) || len(rows) == 0 {
		return totals, fmt.Errorf("expected %d cases, got %d", len(expectedIDs), len(rows))
	}
	for _, id := range expectedIDs {
		if !seen[id] {
			return totals, fmt.Errorf("missing case %s", id)
		}
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	totals.P99 = latencies[int(math.Ceil(0.99*float64(len(latencies))))-1]
	return totals, nil
}

// EvaluateGate checks the selected primary metric for strict improvement while
// holding all remaining applicable metrics within release safety bounds.
func EvaluateGate(primary string, baseline, candidate []protocol.EvalResult, expectedIDs []string, usesTools bool) protocol.GateResult {
	res := protocol.GateResult{Status: "GATE_PENDING", Checks: make(map[string]bool)}
	var err error
	res.Baseline, err = summarizeResults(baseline, expectedIDs)
	if err == nil {
		res.Candidate, err = summarizeResults(candidate, expectedIDs)
	}
	if err != nil {
		res.Reason = err.Error()
		return res
	}

	base, cand := res.Baseline, res.Candidate
	if !validMetric(primary) || base.Tokens == 0 {
		res.Reason = "unknown primary metric or zero baseline token denominator"
		return res
	}

	if base.Calls == 0 || cand.Calls == 0 {
		if usesTools || base.Calls != cand.Calls || primary == "tool_error_rate" {
			res.Reason = "tool denominator missing"
			return res
		}
	} else {
		// Compare cand.Errors/cand.Calls vs base.Errors/base.Calls with exact integer cross-multiplication.
		lhs := cand.Errors * base.Calls
		rhs := base.Errors * cand.Calls
		res.Checks["tool_error_rate"] = lhs < rhs || (primary != "tool_error_rate" && lhs == rhs)
	}

	res.Checks["pass_rate"] = cand.Passed > base.Passed || (primary != "pass_rate" && cand.Passed == base.Passed)
	res.Checks["p99_latency_ms"] = cand.P99 < base.P99 || (primary != "p99_latency_ms" && cand.P99 == base.P99)
	if primary == "avg_agent_tokens" {
		res.Checks["avg_agent_tokens"] = cand.Tokens < base.Tokens
	} else {
		// Candidate token cost increase must stay strictly below +10%.
		res.Checks["avg_agent_tokens"] = 10*cand.Tokens < 11*base.Tokens
	}

	for metric, ok := range res.Checks {
		if !ok {
			res.Status = "GATE_REJECTED"
			res.Reason = metric + " outside release bounds"
			return res
		}
	}
	res.Status = "READY_FOR_CANARY"
	return res
}
