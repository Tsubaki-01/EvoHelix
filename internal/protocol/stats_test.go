package protocol

import (
	"math"
	"reflect"
	"slices"
	"strconv"
	"testing"
)

func TestExactMcNemarReference(t *testing.T) {
	for _, tc := range []struct {
		w, l int
		want float64
	}{
		{0, 0, 1}, {5, 0, .03125}, {4, 0, .0625}, {6, 1, .0625}, {7, 1, .03515625}, {10, 2, 79.0 / 4096}, {950, 0, math.Exp2(-950)}, {1000, 0, math.Exp2(-1000)}, {0, 950, 1},
	} {
		got := ExactMcNemarPValue(tc.w, tc.l)
		if !(math.Abs(got-tc.want) <= 1e-11*tc.want) {
			t.Errorf("%d:%d got %g want %g", tc.w, tc.l, got, tc.want)
		}
	}
}

func TestPairedBootstrapDeterminismAndDirection(t *testing.T) {
	var ids []string
	var a, b []EvalResult
	for i := range 100 {
		id := strconv.Itoa(i)
		ids = append(ids, id)
		for j := range 2 {
			r := EvalResult{CaseID: id, TrialIdx: j, CostMicros: 100, ToolCallCount: 4, ToolErrorCount: 2, LatencyMS: 100, Passed: j == 0}
			a = append(a, r)
			r.CostMicros = 80
			r.ToolErrorCount = 1
			r.LatencyMS = 90
			r.Passed = i < 80
			b = append(b, r)
		}
	}
	run := func() *StatSignificance {
		return PairRuns(a, b, ids, StatConfig{TrialsPerCase: 2}).Significance("pass_rate", "cost_micros", "tool_error_rate", "p99_latency_ms", "pass_at_k", "pass_pow_k")
	}
	s := run()
	if ids[2] != "2" || !reflect.DeepEqual(s, run()) {
		t.Fatal("unstable replay or input mutated")
	}
	slices.Reverse(ids)
	slices.Reverse(b)
	if !reflect.DeepEqual(s, run()) {
		t.Fatal("order changed statistics")
	}
	if s.Method != "paired_cluster_bootstrap" || !s.Significant || s.CILow >= s.CIHigh || math.Abs(s.Gain-.3) > 1e-12 {
		t.Fatalf("%+v", s)
	}
	for metric, want := range map[string]float64{"cost_micros": .2, "tool_error_rate": .25, "p99_latency_ms": .1, "pass_at_k": -.2, "pass_pow_k": .8} {
		c := s.SecondaryChecks[metric]
		if math.Abs(c.Gain-want) > 1e-12 || c.Passed != (want > 0) || c.Method != "paired_cluster_bootstrap" {
			t.Errorf("%+v", c)
		}
	}
	if got := CompareRuns("", "", a, b, 2, 2).Significance; got.Method != s.Method || got.CILow != s.CILow {
		t.Fatal(got)
	}
}

func TestComparisonCommonCasesAndPower(t *testing.T) {
	a, b := []EvalResult{{CaseID: "only-a", Passed: true}}, []EvalResult{{CaseID: "only-b"}}
	if CompareRuns("", "", a, b, 1, 1).Significance != nil {
		t.Fatal("unpaired comparison")
	}
	for i := range 20 {
		id := strconv.Itoa(i)
		a = append(a, EvalResult{CaseID: id})
		b = append(b, EvalResult{CaseID: id, Passed: i < 4})
	}
	s := CompareRuns("", "", a, b, 1, 1).Significance
	if s.Method != "exact_mcnemar" || !s.LowPower || s.Significant || s.Gain != .2 {
		t.Fatal(s)
	}
	b[5].Passed = true
	s = CompareRuns("", "", a, b, 1, 1).Significance
	if !s.Significant || s.LowPower || s.Gain != .25 {
		t.Fatal(s)
	}
	if CompareRuns("", "", a, b, 1, 2).Significance.Method != "paired_cluster_bootstrap" {
		t.Fatal("unequal trials")
	}
}

func TestBootstrapOneSidedAlpha(t *testing.T) {
	var ids []string
	var a, b []EvalResult
	for i := range 100 {
		id := strconv.Itoa(i)
		ids = append(ids, id)
		a = append(a, EvalResult{CaseID: id, Passed: i == 6})
		b = append(b, EvalResult{CaseID: id, Passed: i < 6})
	}
	s := PairRuns(a, b, ids, StatConfig{}).Significance("pass_at_k")
	if s.Significant || s.CILow > 0 || math.Abs(s.PValue-.0625) > .02 {
		t.Fatalf("%+v", s)
	}
}

func TestSparsePairedGain(t *testing.T) {
	var ids []string
	var a, b []EvalResult
	for i := range 20 {
		id := strconv.Itoa(i)
		ids = append(ids, id)
		for j := range 2 {
			r := EvalResult{CaseID: id, TrialIdx: j, CostMicros: 100}
			a = append(a, r)
			if i < 4 {
				r.Passed = true
				r.CostMicros = 80
			}
			b = append(b, r)
		}
	}
	pairs := PairRuns(a, b, ids, StatConfig{TrialsPerCase: 2})
	for _, m := range []string{"pass_rate", "cost_micros"} {
		s := pairs.Significance(m)
		if !s.LowPower || s.Significant || s.PValue != 126.0/2001 {
			t.Error(s)
		}
	}
}
func TestAlphaAndP99Fallback(t *testing.T) {
	var ids []string
	var a, b []EvalResult
	for i := range 50 {
		id := strconv.Itoa(i)
		ids = append(ids, id)
		a = append(a, EvalResult{CaseID: id, LatencyMS: 100})
		b = append(b, EvalResult{CaseID: id, LatencyMS: 105, Passed: i < 25})
	}
	run := func(alpha float64) *StatSignificance {
		return PairRuns(a, b, ids, StatConfig{Alpha: alpha}).Significance("pass_rate", "p99_latency_ms")
	}
	wide, narrow := run(.05), run(.5)
	if wide.CILow >= narrow.CILow || wide.CIHigh <= narrow.CIHigh {
		t.Fatal(wide, narrow)
	}
	if c := wide.SecondaryChecks["p99_latency_ms"]; c.Method != "ratio_bound" || !c.Passed || !c.LowPower {
		t.Fatal(c)
	}
}

func TestSealedGeneralizationVisibleVariance(t *testing.T) {
	visible := []EvalResult{{CaseID: "a", Passed: true}, {CaseID: "b"}}
	sealed := []EvalResult{{CaseID: "c"}}
	low, high := SealedGeneralizationCI(.5, visible, []string{"a", "b"}, sealed, []string{"c"}, 1, 0)
	if low != 0 || high != 1 {
		t.Fatal(low, high)
	}
	low, high = SealedGeneralizationCI(.5, nil, nil, sealed, []string{"c"}, 1, .05)
	if low != .5 || high != .5 {
		t.Fatal(low, high)
	}
}
