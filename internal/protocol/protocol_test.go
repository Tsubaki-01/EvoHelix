package protocol

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
)

func TestInferenceTaskMeta(t *testing.T) {
	req := InferenceRequest{Lane: LaneEval}
	req.SetTaskMeta("task-1", 1<<40, 3, "judge")
	want := map[string]string{"task_id": "task-1", "attempt_id": "1099511627776", "step": "3", "kind": "judge"}
	if !reflect.DeepEqual(req.Metadata, want) {
		t.Fatalf("metadata = %v", req.Metadata)
	}
	req.Metadata["trace"] = "keep"
	req.SetTaskMeta("task-2", 1<<40+1, 4, "agent")
	if req.TaskID() != "task-2" || req.AttemptID() != 1<<40+1 || req.Step() != 4 || req.Kind() != "agent" || req.Metadata["trace"] != "keep" {
		t.Fatalf("updated metadata = %v", req.Metadata)
	}
}

func TestAgentConfig(t *testing.T) {
	temperature := 0.0
	payload := AgentConfigPayload{
		System: "instructions",
		FewShot: []model.Message{
			{Role: "user", Content: "example"},
			{Role: "assistant", Content: "answer"},
		},
		Temperature: &temperature, MaxTokens: 128, MaxTurns: 4,
		ToolPolicyVersion: "v1", LoopDetectEnabled: true,
	}
	env, err := EncodeAgentConfig("gpt4o", payload, map[string]string{"owner": "eval"})
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeAgentConfig(env)
	if err != nil || env.Model != "gpt4o" || env.Meta["owner"] != "eval" || !reflect.DeepEqual(got, payload) {
		t.Fatalf("decoded config = %+v, envelope = %+v, err = %v", got, env, err)
	}
	if _, err := DecodeAgentConfig(ConfigEnvelope{Payload: json.RawMessage(`{`)}); err == nil {
		t.Fatal("expected malformed payload to fail decoding")
	}

	history := []model.Message{{Role: "assistant", Content: "previous"}}
	want := []model.Message{
		{Role: "system", Content: "instructions"},
		{Role: "user", Content: "example"},
		{Role: "assistant", Content: "answer"},
		{Role: "assistant", Content: "previous"},
		{Role: "user", Content: "question"},
	}
	if msgs := BuildMessages(got, "question", history); !reflect.DeepEqual(msgs, want) {
		t.Fatalf("messages = %v", msgs)
	}
	if msgs := BuildMessages(AgentConfigPayload{}, "question", nil); !reflect.DeepEqual(msgs, want[4:]) {
		t.Fatalf("messages without configuration = %v", msgs)
	}
}

func TestJudgeThreshold(t *testing.T) {
	var o Oracle
	if o.JudgeThreshold() != 1 {
		t.Fatal("missing threshold should default to 1")
	}
	zero := 0.0
	o.Threshold = &zero
	if o.JudgeThreshold() != 0 {
		t.Fatal("explicit zero threshold was lost")
	}
}

func TestContractJSON(t *testing.T) {
	for _, tc := range []struct {
		name string
		dto  any
		wire string
	}{
		{"inference", &InferenceReply{}, `{
			"request_id":"r","lane":"online","model_id":"m","provider":"p","reply_target":"gateway",
			"session_key":"session","input":{"model":"m","messages":[]},"deadline":"2026-12-13T00:00:00Z",
			"traceparent":"trace","metadata":{"kind":"agent"},"output":"hi",
			"usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3}
		}`},
		{"gateway", &GatewayReport{}, `{"instance":"gw","incarnation":"a","revision":7,"rows":[
			{"release_id":"r","config_version":"v","cohort":"candidate","stage":5,"unix":42,"completed":50,"failed":0}
		]}`},
		{"sandbox spec", &SandboxExecSpec{}, `{"execution_id":"e","profile":"python","lease_tags":{"task":"a"},
			"files":{"a":"print(1)"},"overlay_files":{"b":"test"},"command":["python","a"],"timeout_seconds":10}`},
		{"sandbox result", &SandboxExecResult{}, `{"passed":true,"cas_conflicts":0,"exit_code":0,"output":"1",
			"timed_out":false,"started_unix_ms":10,"duration_ms":2,"pod_uid":"u","startup_ms":3,"pool_wait":false,"mode":"warm"}`},
		{"envelope", &ConfigEnvelope{}, `{"payload":{"custom":true},"meta":{"owner":"eval"}}`},
		{"agent", &AgentConfigPayload{}, `{"system":"s","few_shot":[{"role":"user","content":"hi"}],"temperature":0,
			"max_tokens":128,"max_turns":2,"tool_policy_version":"v1","loop_detect_enabled":true}`},
		{"route", &RouteConfig{}, `{"generation":1,"release_id":"r","stable_version":"a","candidate_version":"b","canary_ratio":5}`},
		{"dataset", &Dataset{}, `{"cases":[{"case_id":"c","source_trace_id":"t","input":"x","recording_set_id":"s",
			"tools":[{"name":"read","args":{"id":"42"}}],"oracle":{"schema":{"type":"string"},"threshold":0},
			"code":{"files":{},"overlay_files":{"test":"x"},"command":["run"],"timeout_seconds":1}}],"judge_version":"j"}`},
		{"dataset summary", &DatasetSummary{}, `{"version":"v","case_count":1,"case_ids":["c"],"uses_tools":true,"judge_version":"j"}`},
		{"job summary", &JobSummary{}, `{"completed":2,"passed":1,"execution_failed":0,"pass_rate":0.5}`},
		{"eval result", &EvalResult{}, `{"job_id":"j","case_id":"c","trial_idx":2,"attempt_id":4,"passed":false,
			"tool_call_count":1,"tool_error_count":0,"latency_ms":9,"token_usage":23,"judge_required":true,
			"judge_score":0,"judge_tokens":5,"cost_micros":7,"artifacts_ref":"file","execution_error":"timeout","sources":{"L1":1}}`},
		{"gate", &GateResult{}, `{"status":"READY_FOR_CANARY","reason":"",
			"baseline":{"cases":2,"passed":1,"calls":1,"errors":0,"tokens":5,"p99":3,"sources":{"L1":1}},
			"candidate":{"cases":2,"passed":2,"calls":1,"errors":0,"tokens":4,"p99":2,"sources":{"L1":1}},
			"checks":{"pass_rate":true}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := json.Unmarshal([]byte(tc.wire), tc.dto); err != nil {
				t.Fatal(err)
			}
			raw, err := json.Marshal(tc.dto)
			if err != nil {
				t.Fatal(err)
			}
			var got, want any
			json.Unmarshal(raw, &got)
			json.Unmarshal([]byte(tc.wire), &want)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("got %s, want %s", raw, tc.wire)
			}
		})
	}
}
