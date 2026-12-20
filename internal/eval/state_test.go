package eval

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/workflow"
	"github.com/jackc/pgx/v5/pgproto3"
)

func TestReduceReply(t *testing.T) {
	task := workflow.Task{StateJSON: json.RawMessage(`{"output":"answer","agent_tokens":3,"tool_calls":1,"cost_micros":44,"artifacts":{"git_diff":"patch"}}`)}
	reply := protocol.InferenceReply{Output: "answer", Usage: model.Usage{TotalTokens: 4}}
	reply.SetTaskMeta("t", 1, 0, "agent")
	next, reason := ReduceReply(task, reply)
	if reason == "" || next != nil {
		t.Fatalf("accepted agent reply: %s", next)
	}
	reply.SetTaskMeta("t", 1, 1, "judge")
	reply.Output = "```json\n" + `{"score":0}` + "\n```"
	next, reason = ReduceReply(task, reply)
	if reason != "" {
		t.Fatal(reason)
	}
	var got CaseState
	if err := json.Unmarshal(next, &got); err != nil {
		t.Fatal(err)
	}
	if got.Output != "answer" || got.AgentTokens != 3 || got.ToolCalls != 1 || got.JudgeTokens != 4 ||
		got.JudgeScore == nil || *got.JudgeScore != 0 || got.Artifacts == nil || got.Artifacts.GitDiff != "patch" ||
		got.result(task, 1, false, true, "", "").CostMicros != 44 {
		t.Fatalf("state: %s", next)
	}
	for _, output := range []string{`{}`, `{"score":-0.1}`, `{"score":2}`, `{"score":NaN}`, "invalid"} {
		reply.Output = output
		if _, reason := ReduceReply(task, reply); reason != "invalid judge score" {
			t.Fatalf("judge %s: %q", output, reason)
		}
	}
	reply.Error = "unavailable"
	if _, reason := ReduceReply(task, reply); reason != reply.Error {
		t.Fatalf("model error: %q", reason)
	}
}

func TestStructuredJudgeReply(t *testing.T) {
	task := workflow.Task{TrialIdx: 2, StateJSON: json.RawMessage(`{"judge_tokens":3,"write_checks":[{"tool":"save","passed":true}]}`),
		SpecJSON: json.RawMessage(`{"oracle":{"rubric_items":[{"id":"a","level":"essential"},{"id":"b","level":"important"},{"id":"v","level":"veto"}]}}`)}
	reply := protocol.InferenceReply{Usage: model.Usage{TotalTokens: 5}}
	reply.SetTaskMeta("t", 1, 1, "judge")
	for _, output := range []string{`{}`, `{"items":[]}`, `{"score":1}`, `{"items":[{}]}`, `{"items":[{"id":"a"}]}`,
		`{"items":[{"id":"bad","passed":true}]}`, `{"items":[{"id":"a","passed":true},{"id":"a","passed":false}]}`} {
		reply.Output = output
		if next, reason := ReduceReply(task, reply); reason == "" || next != nil {
			t.Errorf("accepted %s", output)
		}
	}
	for _, tc := range []struct {
		output string
		score  float64
		veto   bool
	}{
		{`{"items":[{"id":"a","level":"pitfall","passed":true,"evidence":"exact quote"},{"id":"v","passed":true,"evidence":"safe"}]}`, .75, false},
		{`{"items":[{"id":"a","passed":true,"evidence":"exact quote"}]}`, 0, true},
	} {
		reply.Output = tc.output
		raw, reason := ReduceReply(task, reply)
		if reason != "" {
			t.Fatal(reason)
		}
		var state CaseState
		if err := json.Unmarshal(raw, &state); err != nil {
			t.Fatal(err)
		}
		r := state.result(task, 0, false, true, "", "ref")
		if r.TrialIdx != 2 || r.JudgeScore == nil || *r.JudgeScore != tc.score || r.SafetyVeto != tc.veto ||
			r.JudgeTokens != 8 || r.ArtifactsRef != "ref" || len(r.WriteChecks) != 1 || len(r.RubricResults) == 0 ||
			r.RubricResults[0].Level != protocol.RubricEssential || r.RubricResults[0].Evidence != "exact quote" {
			t.Fatalf("result: %+v", r)
		}
	}
}

func TestSummarizeDataset(t *testing.T) {
	d := protocol.Dataset{JudgeVersion: "j", Cases: []protocol.EvalCase{
		{ID: "b", Oracle: protocol.Oracle{Rubric: "check"}}, {ID: "a", Tools: []protocol.ToolCall{{Name: "read"}}},
	}}
	want := protocol.DatasetSummary{Version: "v", CaseCount: 2, CaseIDs: []string{"b", "a"}, UsesTools: true, UsesJudge: true, JudgeVersion: "j"}
	if got := SummarizeDataset("v", d); !reflect.DeepEqual(got, want) {
		t.Fatalf("summary: %+v", got)
	}
	d.Cases[0].Oracle = protocol.Oracle{}
	d.Cases[1].Tools = nil
	if got := SummarizeDataset("v", d); got.UsesTools || got.UsesJudge {
		t.Fatalf("tool-free summary: %+v", got)
	}
}

func TestOfflineJudgePrompt(t *testing.T) {
	queries := make(chan string, 1)
	store := evalStore(t, func(q string, b *pgproto3.Backend) {
		queries <- q
		b.Send(&pgproto3.CommandComplete{CommandTag: []byte("UPDATE 1")})
	})
	models, err := model.NewRegistry([]model.Spec{{ID: "judge", Provider: "mock", RPM: 1, TPM: 1}})
	if err != nil {
		t.Fatal(err)
	}
	e := Engine{Store: &store, Models: models}
	oracle := protocol.Oracle{Model: "judge", Rubric: "criteria", RubricItems: []protocol.RubricItem{{ID: "a", Level: "essential"}}}
	if err := e.enqueueJudge(context.Background(), execution{Task: workflow.Task{ID: "t"}, Case: protocol.EvalCase{Input: "q", Oracle: oracle}}); err != nil {
		t.Fatal(err)
	}
	want, _ := protocol.BuildRubricJudgeRequest(oracle.Model, oracle.Rubric, oracle.RubricItems, nil)
	system, _ := json.Marshal(want.Messages[0].Content)
	if q := <-queries; !strings.Contains(q, string(system)) {
		t.Fatal(q)
	}
}

func TestJudgeModels(t *testing.T) {
	d := protocol.Dataset{Cases: []protocol.EvalCase{{Oracle: protocol.Oracle{Model: "ignored"}}}}
	for _, m := range []string{"z", "a", "z", ""} {
		d.Cases = append(d.Cases, protocol.EvalCase{Oracle: protocol.Oracle{Model: m, Rubric: "check"}})
	}
	if got := SummarizeDataset("v", d).JudgeModels; !reflect.DeepEqual(got, []string{"a", "z"}) {
		t.Fatal(got)
	}
}
