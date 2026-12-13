package eval

import (
	"strings"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

func TestValidateDataset(t *testing.T) {
	valid := protocol.EvalCase{ID: "a", Input: "hi", Oracle: protocol.Oracle{Expected: "hello"}}
	rubric := func(threshold float64) protocol.EvalCase {
		return protocol.EvalCase{ID: "a", Input: "hi", Oracle: protocol.Oracle{Rubric: "grade", Threshold: &threshold}}
	}
	tools := []protocol.ToolCall{{Name: "read"}}
	for _, tc := range []struct {
		name   string
		cases  []protocol.EvalCase
		reason string
	}{
		{"empty", nil, "no cases"},
		{"duplicate", []protocol.EvalCase{valid, valid}, "duplicate case_id"},
		{"missing input", []protocol.EvalCase{{ID: "a", Oracle: valid.Oracle}}, "input or input_ref"},
		{"object input", []protocol.EvalCase{{ID: "a", InputRef: "object/key", Oracle: valid.Oracle}}, ""},
		{"missing recording", []protocol.EvalCase{{ID: "a", Input: "hi", Tools: tools, Oracle: valid.Oracle}}, "recording_set_id"},
		{"recorded tools", []protocol.EvalCase{{ID: "a", Input: "hi", Tools: tools, RecordingSetID: "set", Oracle: valid.Oracle}}, ""},
		{"no oracle or code", []protocol.EvalCase{{ID: "a", Input: "hi"}}, "scoring oracle or code"},
		{"negative threshold", []protocol.EvalCase{rubric(-0.1)}, "threshold"},
		{"above one", []protocol.EvalCase{rubric(1.1)}, "threshold"},
		{"zero threshold", []protocol.EvalCase{rubric(0)}, ""},
		{"code only", []protocol.EvalCase{{ID: "a", Input: "hi", Code: &protocol.CodeSpec{Command: []string{"run"}}}}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateDataset(protocol.Dataset{Cases: tc.cases})
			if tc.reason == "" && err != nil || tc.reason != "" && (err == nil || !strings.Contains(err.Error(), tc.reason)) {
				t.Fatalf("ValidateDataset = %v, expected reason %q", err, tc.reason)
			}
		})
	}
}
