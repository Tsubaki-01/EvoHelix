package release

import (
	"math"
	"strings"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

func TestEvaluateGateMetrics(t *testing.T) {
	base := protocol.EvalResult{CaseID: "a", ToolCallCount: 10, ToolErrorCount: 2, TokenUsage: 1000, LatencyMS: 100}
	for _, tc := range []struct {
		name, primary                  string
		passed                         bool
		calls, errors, tokens, latency int64
		failedMetric                   string
	}{
		{"quality better", "pass_rate", true, 10, 2, 1000, 100, ""},
		{"quality tied", "pass_rate", false, 10, 2, 1000, 100, "pass_rate"},
		{"tool rate better", "tool_error_rate", false, 20, 3, 1000, 100, ""},
		{"tool rate tied", "tool_error_rate", false, 5, 1, 1000, 100, "tool_error_rate"},
		{"tokens better", "avg_agent_tokens", false, 10, 2, 999, 100, ""},
		{"tokens tied", "avg_agent_tokens", false, 10, 2, 1000, 100, "avg_agent_tokens"},
		{"latency better", "p99_latency_ms", false, 10, 2, 1000, 99, ""},
		{"latency tied", "p99_latency_ms", false, 10, 2, 1000, 100, "p99_latency_ms"},
		{"tokens plus 9.9 percent", "pass_rate", true, 10, 2, 1099, 100, ""},
		{"tokens plus 10 percent", "pass_rate", true, 10, 2, 1100, 100, "avg_agent_tokens"},
		{"secondary latency loss", "pass_rate", true, 10, 2, 1000, 101, "p99_latency_ms"},
		{"secondary tool loss", "avg_agent_tokens", false, 10, 3, 900, 100, "tool_error_rate"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cand := protocol.EvalResult{CaseID: "a", Passed: tc.passed, ToolCallCount: tc.calls, ToolErrorCount: tc.errors, TokenUsage: tc.tokens, LatencyMS: tc.latency}
			gate := EvaluateGate(tc.primary, []protocol.EvalResult{base}, []protocol.EvalResult{cand}, []string{"a"}, true)
			want := "READY_FOR_CANARY"
			if tc.failedMetric != "" {
				want = "GATE_REJECTED"
			}
			if gate.Status != want || len(gate.Checks) != 4 {
				t.Fatalf("gate = %+v", gate)
			}
			for metric, ok := range gate.Checks {
				if ok != (metric != tc.failedMetric) {
					t.Fatalf("checks = %v", gate.Checks)
				}
			}
		})
	}
}

func TestGateEvidence(t *testing.T) {
	a := protocol.EvalResult{CaseID: "a", TokenUsage: 100}
	b := protocol.EvalResult{CaseID: "b", TokenUsage: 100}
	improved := a
	improved.Passed = true
	base := []protocol.EvalResult{a, b}
	for _, tc := range []struct {
		name, primary string
		rows          []protocol.EvalResult
		tools         bool
		reason        string
	}{
		{"no tools", "pass_rate", []protocol.EvalResult{b, improved}, false, ""},
		{"tools required", "pass_rate", []protocol.EvalResult{b, improved}, true, "tool denominator"},
		{"tool primary without calls", "tool_error_rate", []protocol.EvalResult{b, improved}, false, "tool denominator"},
		{"missing", "pass_rate", []protocol.EvalResult{improved}, false, "expected 2"},
		{"extra", "pass_rate", []protocol.EvalResult{improved, b, {CaseID: "c"}}, false, "expected 2"},
		{"wrong id", "pass_rate", []protocol.EvalResult{improved, {CaseID: "c"}}, false, "missing case b"},
		{"duplicate", "pass_rate", []protocol.EvalResult{improved, improved}, false, "duplicate case"},
		{"execution error", "pass_rate", []protocol.EvalResult{improved, {CaseID: "b", ExecutionError: "timeout"}}, false, "execution error"},
		{"unknown primary", "invalid", []protocol.EvalResult{improved, b}, false, "unknown primary"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gate := EvaluateGate(tc.primary, base, tc.rows, []string{"a", "b"}, tc.tools)
			if tc.reason == "" {
				if gate.Status != "READY_FOR_CANARY" || len(gate.Checks) != 3 {
					t.Fatalf("gate = %+v", gate)
				}
			} else if gate.Status != "GATE_PENDING" || !strings.Contains(gate.Reason, tc.reason) {
				t.Fatalf("gate = %+v", gate)
			}
		})
	}
}

func TestGateJudgeScores(t *testing.T) {
	zero, one, low, high, nan := 0.0, 1.0, -0.1, 1.1, math.NaN()
	for _, tc := range []struct {
		name  string
		score *float64
		valid bool
	}{
		{"missing", nil, false}, {"below zero", &low, false}, {"above one", &high, false},
		{"NaN", &nan, false}, {"zero", &zero, true}, {"one", &one, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := protocol.EvalResult{CaseID: "a", TokenUsage: 10, JudgeRequired: true, JudgeScore: &zero}
			cand := base
			cand.Passed, cand.JudgeScore = true, tc.score
			got := EvaluateGate("pass_rate", []protocol.EvalResult{base}, []protocol.EvalResult{cand}, []string{"a"}, false)
			if tc.valid && got.Status != "READY_FOR_CANARY" || !tc.valid && (got.Status != "GATE_PENDING" || !strings.Contains(got.Reason, "judge score")) {
				t.Fatalf("status=%s reason=%q", got.Status, got.Reason)
			}
		})
	}
}
