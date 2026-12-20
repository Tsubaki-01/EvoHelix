package release

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

func TestGateCostAndSafety(t *testing.T) {
	base := []protocol.EvalResult{{CaseID: "a", TokenUsage: 100, CostMicros: 1000}}
	candidate := []protocol.EvalResult{{CaseID: "a", TokenUsage: 150, CostMicros: 750}}
	evaluate := func(metric string) protocol.GateResult {
		return EvaluateGate(metric, base, candidate, []string{"a"}, false)
	}
	gate := evaluate("cost_micros")
	if _, checked := gate.Checks["avg_agent_tokens"]; checked || gate.Status != "READY_FOR_CANARY" || !gate.Checks["cost_micros"] || gate.CostROIRatio != .75 {
		t.Fatalf("cheaper model using more tokens: %+v", gate)
	}
	candidate[0].CostMicros = 1000
	if got := evaluate("cost_micros"); got.Status != "GATE_REJECTED" || got.Checks["cost_micros"] {
		t.Fatalf("tied cost: %+v", got)
	}
	candidate[0].Passed, candidate[0].TokenUsage = true, 120
	for _, tc := range []struct {
		cost   int64
		status string
	}{{750, "READY_FOR_CANARY"}, {1099, "READY_FOR_CANARY"}, {1100, "GATE_REJECTED"}} {
		candidate[0].CostMicros = tc.cost
		got := evaluate("pass_rate")
		if _, checked := got.Checks["avg_agent_tokens"]; checked || got.Status != tc.status || got.Checks["cost_micros"] != (tc.cost < 1100) {
			t.Fatalf("cost %d: %+v", tc.cost, got)
		}
	}
	base[0].CostMicros = 0
	if got := evaluate("cost_micros"); got.Status != "GATE_PENDING" || !strings.Contains(got.Reason, "cost denominator") {
		t.Fatalf("no cost: %+v", got)
	}
	candidate[0].SafetyVeto = true
	gate = evaluate("cost_micros")
	if veto, ok := gate.Checks["safety_veto"]; !ok || veto || len(gate.Checks) != 1 || gate.Status != "REJECTED_SAFETY" || gate.Reason != "candidate triggered safety veto" || gate.Candidate.SafetyVetos != 1 {
		t.Fatalf("veto: %+v", gate)
	}
}

func TestGateTrialReliability(t *testing.T) {
	rows := func(outcomes string) []protocol.EvalResult {
		out := make([]protocol.EvalResult, len(outcomes))
		for i, p := range outcomes {
			out[i] = protocol.EvalResult{CaseID: string("ab"[i/2]), TrialIdx: i % 2, Passed: p == '1', TokenUsage: 5, CostMicros: 3, Sources: map[string]int{"L1": 1}}
		}
		return out
	}
	for _, tc := range []struct{ metric, base, cand, status, failed string }{
		{"pass_pow_k", "1010", "1110", "READY_FOR_CANARY", ""},
		{"pass_at_k", "1100", "1110", "READY_FOR_CANARY", ""},
		{"pass_pow_k", "1000", "1010", "GATE_REJECTED", "pass_pow_k"},
		{"pass_at_k", "1010", "1110", "GATE_REJECTED", "pass_at_k"},
		{"pass_at_k", "1100", "1010", "GATE_REJECTED", "pass_pow_k"},
		{"pass_pow_k", "1010", "1100", "GATE_REJECTED", "pass_at_k"},
	} {
		t.Run(tc.metric+tc.base+tc.cand, func(t *testing.T) {
			g := EvaluateGateWithTrials(tc.metric, rows(tc.base), rows(tc.cand), []string{"a", "b"}, false, 2)
			if g.Status != tc.status || len(g.Checks) != 5 || tc.failed != "" && !strings.Contains(g.Reason, tc.failed) {
				t.Fatalf("gate: %+v", g)
			}
			if tc.status == "READY_FOR_CANARY" && (g.Wins != 1 || g.Ties != 1 || g.Losses != 0 || g.Candidate.Cases != 2 || g.Candidate.Trials != 4 ||
				g.Candidate.Passed != 3 || g.Candidate.PassRate != .75 || g.Candidate.PassPowK != .5 || g.Candidate.PassAtK != 1 || g.Candidate.Sources["L1"] != 4) {
				t.Fatalf("stats: %+v", g)
			}
		})
	}
	if got := EvaluateGateWithTrials("pass_rate", rows("1010"), rows("111"), []string{"a", "b"}, false, 2); got.Status != "GATE_PENDING" {
		t.Fatalf("incomplete: %+v", got)
	}
	if got := EvaluateGateWithTrials("pass_rate", rows("1010"), rows("11"), []string{"a", "b"}, false, 2); got.Status != "GATE_PENDING" || !strings.Contains(got.Reason, "expected 2 cases x 2 trials") {
		t.Fatalf("completed trials of one case: %+v", got)
	}
}

func TestEvaluateSealedGate(t *testing.T) {
	const secret = "sealed-case-id"
	base := []protocol.EvalResult{{CaseID: secret, Passed: true}, {CaseID: secret, TrialIdx: 1, Passed: true}}
	for _, tc := range []struct {
		name, status     string
		secondPass, veto bool
		visible, limit   float64
	}{
		{"pass", "READY_FOR_CANARY", true, false, 1, 0},
		{"overfit", "REJECTED_OVERFIT", false, false, 1, 0},
		{"veto before overfit", "REJECTED_SAFETY", false, true, 1, 0},
		{"regressed", "GATE_REJECTED", false, false, .5, 0},
		{"gap equal to limit", "GATE_REJECTED", false, false, 1, .5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cand := []protocol.EvalResult{base[0], {CaseID: secret, TrialIdx: 1, Passed: tc.secondPass, SafetyVeto: tc.veto, ArtifactsRef: "private-trajectory"}}
			visible := protocol.GateResult{Candidate: protocol.GateTotals{PassRate: tc.visible}}
			g := EvaluateSealedGate(visible, base, cand, []string{secret}, 2, tc.limit)
			if g.Status != tc.status || g.VisiblePassRate != tc.visible || g.GeneralizationGap != tc.visible-g.SealedPassRate || (g.SealedPassPowK == 1) != tc.secondPass || (g.CandidateSafetyVetos == 1) != tc.veto {
				t.Fatalf("sealed verdict: %+v", g)
			}
			if tc.status == "REJECTED_OVERFIT" && g.Reason != "generalization gap 0.500 exceeds limit 0.150" {
				t.Fatal(g.Reason)
			}
			raw, err := json.Marshal(g)
			if err != nil || strings.Contains(string(raw), secret) || strings.Contains(string(raw), "trajectory") || strings.Contains(string(raw), "case_id") {
				t.Fatalf("sealed json: %s, %v", raw, err)
			}
		})
	}
	for _, bad := range [][]protocol.EvalResult{base[:1], {base[0], {CaseID: secret, TrialIdx: 1, ExecutionError: "private-trajectory"}}} {
		g := EvaluateSealedGate(protocol.GateResult{}, base, bad, []string{secret}, 2, 0)
		want := "SEALED_GATE_PENDING"
		if len(bad) == 2 {
			want = "GATE_REJECTED"
			if g.Reason != "sealed evaluation execution failed" {
				t.Fatal(g.Reason)
			}
		}
		if g.Status != want || g.Reason == "" || strings.Contains(g.Reason, secret) || strings.Contains(g.Reason, "private-trajectory") {
			t.Fatalf("incomplete sealed verdict: %+v", g)
		}
	}
}

func TestGateFailureOrder(t *testing.T) {
	base := []protocol.EvalResult{{CaseID: "a", Passed: true, TokenUsage: 10, LatencyMS: 1}}
	cand := []protocol.EvalResult{{CaseID: "a", TokenUsage: 50, LatencyMS: 10}}
	gate := EvaluateGate("pass_rate", base, cand, []string{"a"}, false)
	if gate.Reason != "pass_rate outside release bounds" {
		t.Fatal(gate)
	}
}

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
		{"secondary latency bound", "pass_rate", true, 10, 2, 1000, 110, ""},
		{"secondary latency loss", "pass_rate", true, 10, 2, 1000, 111, "p99_latency_ms"},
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
		{"wrong id", "pass_rate", []protocol.EvalResult{improved, {CaseID: "c"}}, false, "unexpected or duplicate trial c/0"},
		{"duplicate", "pass_rate", []protocol.EvalResult{improved, improved}, false, "unexpected or duplicate trial a/0"},
		{"execution error", "pass_rate", []protocol.EvalResult{improved, {CaseID: "b", ExecutionError: "timeout"}}, false, "execution error"},
		{"unknown primary", "invalid", []protocol.EvalResult{improved, b}, false, "unknown primary"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gate := EvaluateGate(tc.primary, base, tc.rows, []string{"a", "b"}, tc.tools)
			if tc.reason == "" {
				if gate.Status != "READY_FOR_CANARY" || len(gate.Checks) != 3 {
					t.Fatalf("gate = %+v", gate)
				}
			} else if tc.name == "execution error" {
				if gate.Status != "GATE_REJECTED" || !strings.Contains(gate.Reason, tc.reason) {
					t.Fatal(gate)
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
			if tc.valid && got.Status != "READY_FOR_CANARY" || !tc.valid && (got.Status != "GATE_REJECTED" || !strings.Contains(got.Reason, "judge score")) {
				t.Fatalf("status=%s reason=%q", got.Status, got.Reason)
			}
		})
	}
}

func statisticalRows(n int) ([]string, []protocol.EvalResult, []protocol.EvalResult) {
	var ids []string
	var base, cand []protocol.EvalResult
	for i := range n {
		id := fmt.Sprintf("secret-%d", i)
		ids = append(ids, id)
		r := protocol.EvalResult{CaseID: id, TokenUsage: 100, LatencyMS: 100, ToolCallCount: 100}
		base = append(base, r)
		r.Passed = true
		cand = append(cand, r)
	}
	return ids, base, cand
}

func TestStatisticalGateModesAndP99(t *testing.T) {
	ids, a, b := statisticalRows(20)
	opts := Options{}
	run := func(metric string) protocol.GateResult { return EvaluateGateWithOptions(metric, a, b, ids, true, opts) }
	b[0].LatencyMS = 111
	if g := run("pass_rate"); g.Status != "GATE_REJECTED" || !g.Significance.Significant {
		t.Fatal(g)
	}
	b[0].LatencyMS = 110
	opts.SignificanceAlpha = .05
	g := run("pass_rate")
	c := g.Significance.SecondaryChecks["p99_latency_ms"]
	if g.Status != "READY_FOR_CANARY" || c.Method != "ratio_bound" || !c.LowPower || !c.Passed {
		t.Fatal(g, c)
	}
	for i := range b {
		b[i].LatencyMS = 90
		b[i].ToolErrorCount = 3
	}
	if g := run("pass_rate"); g.Reason != "tool_error_rate outside release bounds" {
		t.Fatal(g)
	}
	opts.NonInferiorityMargin = .04
	if g := run("pass_rate"); g.Status != "READY_FOR_CANARY" {
		t.Fatal(g)
	}
	for i := range b {
		b[i].ToolErrorCount = 0
	}
	if g := run("p99_latency_ms"); g.Status != "READY_FOR_CANARY" || g.Significance.Method != "ratio_bound" || g.Significance.PValue != 1 || g.Significance.Gain != .1 {
		t.Fatal(g)
	}
	opts.LowPowerPolicy = "reject"
	if g := run("p99_latency_ms"); g.Reason != "p99_latency_ms insufficient statistical power" || g.Checks["p99_latency_ms"] {
		t.Fatal(g)
	}
	for i := range b {
		a[i].Passed = i >= 6
		b[i].Passed = i < 6 || i >= 11
	}
	if g := run("pass_rate"); g.Reason != "pass_rate improvement not statistically significant" {
		t.Fatal(g)
	}
}

func TestSealedStatisticalGapAndRedaction(t *testing.T) {
	ids, a, b := statisticalRows(20)
	v := protocol.GateResult{Candidate: protocol.GateTotals{PassRate: 1}}
	opts := Options{SignificanceAlpha: .05}
	run := func() protocol.SealedGateResult { return EvaluateSealedGateWithOptions("", v, nil, a, b, ids, opts) }
	for i := range b {
		b[i].Passed = i < 16
	}
	g := run()
	data, err := json.Marshal(g)
	if err != nil || strings.Contains(string(data), "secret-") || strings.Contains(string(data), "case_id") || g.SealedSignificance == nil || g.Status != "READY_FOR_CANARY" || g.GeneralizationGapCILow >= .15 || g.GeneralizationGapCIHigh <= .2 {
		t.Fatal(g, string(data), err)
	}
	for i := range b {
		b[i].Passed = false
	}
	if g := run(); g.Status != "REJECTED_OVERFIT" || g.GeneralizationGapCILow != 1 {
		t.Fatal(g)
	}
	v.Candidate.PassRate = 0
	a[0].Passed = true
	if g := run(); g.Status != "GATE_REJECTED" {
		t.Fatal(g)
	}
	opts.MinStatCases = 21
	opts.LowPowerPolicy = "reject"
	if g := run(); g.Reason != "sealed evaluation insufficient statistical power" {
		t.Fatal(g)
	}
	opts.LowPowerPolicy = "fallback_deterministic"
	if g := run(); g.Reason != "pass_rate regressed on sealed dataset" {
		t.Fatal(g)
	}
	b[0].SafetyVeto = true
	if g := run(); g.Status != "REJECTED_SAFETY" {
		t.Fatal(g)
	}
}

func TestInvalidStatisticalOptions(t *testing.T) {
	for _, alpha := range []float64{-1, 1, math.NaN(), .05} {
		o := Defaults()
		o.SignificanceAlpha = alpha
		if alpha == .05 {
			o.LowPowerPolicy = "unknown"
		}
		_, err := (Controller{}).CreateWithSealed(context.Background(), "", "", "", "", "", "", "", o)
		if _, ok := err.(invalidInput); !ok {
			t.Fatal(err)
		}
	}
}

func TestGateEarlyPairCounts(t *testing.T) {
	ids, a, b := statisticalRows(2)
	b[0].SafetyVeto = true
	g := EvaluateGate("pass_rate", a, b, ids, true)
	if g.Wins != 2 || g.Significance != nil || g.Status != "REJECTED_SAFETY" {
		t.Fatal(g)
	}
}

func TestSealedRegression(t *testing.T) {
	ids, base, cand := statisticalRows(20)
	for i := range base {
		base[i].CostMicros = 100
		cand[i].CostMicros = 100
	}
	for _, metric := range []string{"cost_micros", "p99_latency_ms", "avg_agent_tokens"} {
		rows := append([]protocol.EvalResult(nil), cand...)
		primary := DefaultMetric
		for i := range rows {
			switch metric {
			case "cost_micros":
				rows[i].CostMicros = 111
			case "p99_latency_ms":
				rows[i].LatencyMS = 111
			case "avg_agent_tokens":
				primary = metric
				rows[i].TokenUsage = 111
			}
		}
		for _, alpha := range []float64{0, .05} {
			g := EvaluateSealedGateWithOptions(primary, protocol.GateResult{}, nil, base, rows, ids, Options{SignificanceAlpha: alpha})
			if g.Status != "GATE_REJECTED" || g.Reason != metric+" regressed on sealed dataset" || g.SealedSignificance.Metric != primary {
				t.Fatal(g)
			}
		}
	}
	a := []protocol.EvalResult{{CaseID: "a", Passed: true}, {CaseID: "a", TrialIdx: 1, Passed: true}, {CaseID: "b"}, {CaseID: "b", TrialIdx: 1}}
	b := append([]protocol.EvalResult(nil), a...)
	b[1].Passed, b[2].Passed = false, true
	g := EvaluateSealedGate(protocol.GateResult{}, a, b, []string{"a", "b"}, 2, .15)
	if g.Status != "GATE_REJECTED" || g.Reason != "pass_pow_k regressed on sealed dataset" {
		t.Fatal(g)
	}
}
