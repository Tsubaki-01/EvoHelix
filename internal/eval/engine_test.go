package eval

import (
	"encoding/json"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

func TestRulesPass(t *testing.T) {
	schema := protocol.Oracle{Schema: json.RawMessage(`{"type":"object","required":["ok"],"properties":{"ok":{"type":"boolean"}}}`)}
	pattern := protocol.Oracle{Pattern: `^item-[0-9]+$`}
	exact := protocol.Oracle{Expected: "yes"}
	for _, tc := range []struct {
		name                string
		oracle              protocol.Oracle
		output              string
		code, pass, wantErr bool
	}{
		{"regex match", pattern, "item-12", false, true, false},
		{"regex mismatch", pattern, "item-abc", false, false, false},
		{"invalid regex", protocol.Oracle{Pattern: "["}, "x", false, false, true},
		{"schema match", schema, `{"ok":true}`, false, true, false},
		{"schema mismatch", schema, `{"ok":"true"}`, false, false, false},
		{"invalid output JSON", schema, `{"ok":`, false, false, false},
		{"invalid schema", protocol.Oracle{Schema: json.RawMessage(`{`)}, "{}", false, false, true},
		{"exact match", exact, "yes", false, true, false},
		{"exact mismatch", exact, "Yes", false, false, false},
		{"code only", protocol.Oracle{}, "", true, true, false},
		{"no rule", protocol.Oracle{}, "", false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := RulesPass(tc.oracle, tc.output, tc.code)
			if got != tc.pass || (err != nil) != tc.wantErr {
				t.Fatalf("RulesPass = %t, %v", got, err)
			}
		})
	}
}

func TestResolveStep(t *testing.T) {
	code := &protocol.CodeSpec{Command: []string{"run"}}
	for _, tc := range []struct {
		name  string
		tools int
		code  *protocol.CodeSpec
		steps []stepKind
	}{
		{"plain", 0, nil, []stepKind{stepPlanLLM, stepFinalLLM, stepEvaluate}},
		{"code", 0, code, []stepKind{stepPlanLLM, stepFinalLLM, stepCodeSandbox, stepEvaluate}},
		{"tools", 2, nil, []stepKind{stepPlanLLM, stepToolCall, stepToolCall, stepFinalLLM, stepEvaluate}},
		{"tools and code", 2, code, []stepKind{stepPlanLLM, stepToolCall, stepToolCall, stepFinalLLM, stepCodeSandbox, stepEvaluate}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := execution{Case: protocol.EvalCase{Tools: make([]protocol.ToolCall, tc.tools), Code: tc.code}}
			for i, want := range tc.steps {
				task.Step = i
				kind, tool := resolveStep(task)
				wantTool := -1
				if want == stepToolCall {
					wantTool = i - 1
				}
				if kind != want || tool != wantTool {
					t.Fatalf("step %d: got (%d,%d) want (%d,%d)", i, kind, tool, want, wantTool)
				}
			}
		})
	}
}
