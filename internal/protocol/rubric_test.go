package protocol

import (
	"encoding/json"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func TestScoreRubric(t *testing.T) {
	items := []RubricItem{
		{ID: "a", Level: RubricEssential}, {ID: "b", Level: RubricImportant, Weight: -1},
		{ID: "p", Level: RubricPitfall}, {ID: "v", Level: RubricVeto},
	}
	for _, tc := range []struct {
		name           string
		items          []RubricItem
		passed, failed string
		score          float64
		veto           bool
		missing        []string
	}{
		{"all", items, "abpv", "", 1, false, nil},
		{"weighted", items, "apv", "b", .75, false, nil},
		{"pitfall", items, "av", "pb", .25, false, nil},
		{"clamped", items, "bv", "", 0, false, []string{"a", "p"}},
		{"veto", items, "abp", "v", 0, true, nil},
		{"missing veto", items, "a", "", 0, true, []string{"b", "p", "v"}},
		{"veto only", items[3:], "v", "", 1, false, nil},
		{"pitfalls only", []RubricItem{{ID: "p", Level: RubricPitfall}, {ID: "q", Level: RubricPitfall, Weight: 6}}, "q", "p", .75, false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var results []RubricItemResult
			for _, id := range tc.passed {
				results = append(results, RubricItemResult{ID: string(id), Passed: true})
			}
			for _, id := range tc.failed {
				results = append(results, RubricItemResult{ID: string(id)})
			}
			got, err := ScoreRubric(tc.items, results)
			if err != nil || got.Score != tc.score || got.SafetyVeto != tc.veto || !slices.Equal(got.MissingIDs, tc.missing) {
				t.Fatalf("score = %+v, err = %v", got, err)
			}
		})
	}
	for _, invalid := range [][]RubricItem{
		{{Level: RubricVeto}}, {items[0], items[0]}, {{ID: "x", Level: "unknown"}},
	} {
		if _, err := ScoreRubric(invalid, nil); err == nil {
			t.Errorf("accepted %+v", invalid)
		}
	}
}

func TestCheckWriteIntents(t *testing.T) {
	writes := []WriteIntent{
		{Tool: "save", Args: json.RawMessage(`{"id":1.0,"details":{"keys":[true,2],"name":"a"},"empty":null}`)},
		{Tool: "save", Args: json.RawMessage(`{"id":1e0,"details":{},"large":9007199254740993}`)},
		{Tool: "send", Args: json.RawMessage(`{"id":1}`)},
	}
	checks := []WriteIntentAssertion{
		{Tool: "save", ExpectedFields: map[string]any{"id": 1}, MinCount: 2, MaxCount: 2},
		{Tool: "save", ExpectedFields: map[string]any{"details": map[string]any{"name": "a", "keys": []any{true, 2.0}}}},
		{Tool: "save", ExpectedFields: map[string]any{"empty": nil}, MaxCount: 1, MinCount: 1},
		{Tool: "save", ExpectedFields: map[string]any{"missing": nil}},
		{Tool: "save", ExpectedFields: map[string]any{"large": int64(9007199254740992)}, Forbidden: true},
		{Tool: "send", Forbidden: true}, {Tool: "delete", Forbidden: true}, {Tool: "delete"},
		{Tool: "save", MaxCount: 1}, {Tool: "save", MinCount: 3}, {Tool: "delete", MaxCount: 1},
	}
	ok, got := CheckWriteIntents(checks, writes)
	if ok || len(got) != len(checks) {
		t.Fatalf("checks: %+v", got)
	}
	for i, want := range []bool{true, true, true, false, true, false, true, false, false, false, true} {
		if got[i].Tool != checks[i].Tool || got[i].Passed != want || !want && got[i].Reason == "" {
			t.Errorf("check %d: %+v", i, got[i])
		}
	}
	if ok, _ := CheckWriteIntents(checks[:3], writes); !ok {
		t.Fatal("matching writes failed")
	}
	var largeID WriteIntentAssertion
	if err := json.Unmarshal([]byte(`{"tool":"save","expected_fields":{"large":9007199254740993}}`), &largeID); err != nil {
		t.Fatal(err)
	}
	if ok, _ := CheckWriteIntents([]WriteIntentAssertion{largeID}, writes); !ok {
		t.Fatal("lost precision decoding assertion")
	}
}

func TestWriteIntentMalformedArguments(t *testing.T) {
	writes := []WriteIntent{{Tool: "save", Args: json.RawMessage("{")}}
	match := WriteIntentAssertion{Tool: "save", ExpectedFields: map[string]any{"id": 1}}
	ok, checks := CheckWriteIntents([]WriteIntentAssertion{{Tool: "save"}, match, match}, writes)
	if ok || !checks[0].Passed || checks[1].Passed || checks[2].Passed {
		t.Fatal(checks)
	}
}

func TestSummarizeResults(t *testing.T) {
	one, high, nan := 1.0, 1.1, math.NaN()
	rows := []EvalResult{
		{CaseID: "a", Passed: true, ToolCallCount: 2, TokenUsage: 11, CostMicros: 3, LatencyMS: 3, Sources: map[string]int{"L1": 2}},
		{CaseID: "a", TrialIdx: 1, Passed: true, LatencyMS: 18, JudgeRequired: true, JudgeScore: &one},
		{CaseID: "b", Passed: true, LatencyMS: 6, CostMicros: 8, ToolCallCount: 1, ToolErrorCount: 1, Sources: map[string]int{"L1": 1, "L2": 2}},
		{CaseID: "b", TrialIdx: 1, SafetyVeto: true, LatencyMS: 7},
	}
	got, err := SummarizeResults(rows, []string{"b", "a"}, 2)
	want := RunStats{Cases: 2, Trials: 4, PassedTrials: 3, PassRate: .75, PassAtK: 1, PassPowK: .5, Calls: 3, Errors: 1, Tokens: 11, CostMicros: 11, P99: 18, SafetyVetos: 1, Sources: map[string]int{"L1": 3, "L2": 2}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("stats: %+v, err: %v", got, err)
	}
	if _, err := SummarizeResults(rows[:1], []string{"a"}, 0); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []EvalResult{
		{CaseID: "a"}, {CaseID: "other", TrialIdx: 1}, {CaseID: "b", TrialIdx: 2}, {CaseID: "b", TrialIdx: -1},
		{CaseID: "b", TrialIdx: 1, ExecutionError: "timeout"}, {CaseID: "b", TrialIdx: 1, JudgeRequired: true},
		{CaseID: "b", TrialIdx: 1, JudgeRequired: true, JudgeScore: &high}, {CaseID: "b", TrialIdx: 1, JudgeScore: &nan},
	} {
		rows[3] = bad
		if _, err := SummarizeResults(rows, []string{"a", "b"}, 2); err == nil {
			t.Errorf("accepted %+v", bad)
		}
	}
	if _, err := SummarizeResults(rows[:3], []string{"a", "b"}, 2); err == nil {
		t.Fatal("accepted incomplete trials")
	}
	rows[3] = EvalResult{CaseID: "c", ExecutionError: "timeout"}
	partial := SummarizeJobResults(rows, 2)
	if partial.ExecutionFailed != 1 || partial.PassRate != .75 || partial.PassAtK != 2.0/3 || partial.PassPowK != 1.0/3 {
		t.Fatalf("partial: %+v", partial)
	}
	many := make([]EvalResult, 100)
	for i := range many {
		many[i].LatencyMS = int64(100 - i)
	}
	if p99 := SummarizeJobResults(many, 1).P99; p99 != 99 {
		t.Fatalf("p99=%d", p99)
	}
	if _, err := json.Marshal(SummarizeJobResults(nil, 2)); err != nil {
		t.Fatal(err)
	}
}

func TestCompareRuns(t *testing.T) {
	base := []EvalResult{{CaseID: "a", Passed: true, CostMicros: 7, LatencyMS: 10}, {CaseID: "b"}, {CaseID: "c", Passed: true}, {CaseID: "only-base"}}
	cand := []EvalResult{{CaseID: "a", Passed: true, CostMicros: 3, LatencyMS: 14}, {CaseID: "a", TrialIdx: 1},
		{CaseID: "b", Passed: true}, {CaseID: "b", TrialIdx: 1}, {CaseID: "c", Passed: true}, {CaseID: "c", TrialIdx: 1, Passed: true}}
	got := CompareRuns("base", "cand", base, cand, 1, 2)
	if got.BaselineJobID != "base" || got.CandidateJobID != "cand" || got.Wins != 1 || got.Losses != 1 || got.Ties != 1 ||
		got.PassRateDelta != got.Candidate.PassRate-.5 || got.PassPowKDelta != got.Candidate.PassPowK-.5 || got.CostMicrosDelta != -4 || got.P99Delta != 4 {
		t.Fatalf("comparison: %+v", got)
	}
}

func TestBuildRubricJudgeRequest(t *testing.T) {
	for _, items := range [][]RubricItem{nil, {{ID: "a", Level: "essential"}}} {
		r, err := BuildRubricJudgeRequest("m", "criteria", items, map[string]string{"input": "q"})
		if err != nil || r.Model != "m" || len(r.Messages) != 2 || r.Messages[0].Role != "system" || r.Messages[1].Role != "user" || r.Messages[1].Content != `{"input":"q"}` {
			t.Fatal(r, err)
		}
		prefix := "EVOHELIX_JUDGE: criteria\n"
		system := r.Messages[0].Content
		if r.ResponseFormat["type"] != "json_object" || !strings.Contains(strings.ToLower(system), "json") {
			t.Fatal("DeepSeek JSON mode requires an explicit JSON instruction")
		}
		if len(items) == 0 {
			if system != prefix+"Return a JSON object with a numeric score between 0 and 1." {
				t.Fatal(system)
			}
		} else if !strings.HasPrefix(system, prefix) || !strings.Contains(system, "verbatim") || !strings.Contains(system, "items") {
			t.Fatal(system)
		}
	}
	if _, err := BuildRubricJudgeRequest("m", "", nil, make(chan int)); err == nil {
		t.Fatal("invalid payload accepted")
	}
}
