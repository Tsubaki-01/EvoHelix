package eval

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/workflow"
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
	reply.Output = `{"score":0}`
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
		got.result(task, 1, false, true, "").CostMicros != 44 {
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

func TestSummarizeDataset(t *testing.T) {
	d := protocol.Dataset{JudgeVersion: "j", Cases: []protocol.EvalCase{
		{ID: "b"}, {ID: "a", Tools: []protocol.ToolCall{{Name: "read"}}},
	}}
	want := protocol.DatasetSummary{Version: "v", CaseCount: 2, CaseIDs: []string{"b", "a"}, UsesTools: true, JudgeVersion: "j"}
	if got := SummarizeDataset("v", d); !reflect.DeepEqual(got, want) {
		t.Fatalf("summary: %+v", got)
	}
	d.Cases[1].Tools = nil
	if got := SummarizeDataset("v", d); got.UsesTools {
		t.Fatalf("tool-free summary: %+v", got)
	}
}
