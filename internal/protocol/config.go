package protocol

import (
	"encoding/json"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
)

type ConfigEnvelope struct {
	Model   string            `json:"model,omitempty"`
	Payload json.RawMessage   `json:"payload"`
	Meta    map[string]string `json:"meta,omitempty"`
}

type RouteConfig struct {
	Generation int64  `json:"generation"`
	Release    string `json:"release_id"`
	Stable     string `json:"stable_version"`
	Candidate  string `json:"candidate_version,omitempty"`
	Ratio      int    `json:"canary_ratio"`
}

type AgentConfigPayload struct {
	System            string          `json:"system,omitempty"`
	FewShot           []model.Message `json:"few_shot,omitempty"`
	Temperature       *float64        `json:"temperature,omitempty"`
	MaxTokens         int             `json:"max_tokens,omitempty"`
	MaxTurns          int             `json:"max_turns,omitempty"`
	ToolPolicyVersion string          `json:"tool_policy_version,omitempty"`
	LoopDetectEnabled bool            `json:"loop_detect_enabled,omitempty"`
}

func EncodeAgentConfig(modelID string, payload AgentConfigPayload, meta map[string]string) (ConfigEnvelope, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return ConfigEnvelope{}, err
	}
	return ConfigEnvelope{Model: modelID, Payload: raw, Meta: meta}, nil
}

func DecodeAgentConfig(env ConfigEnvelope) (AgentConfigPayload, error) {
	var payload AgentConfigPayload
	err := json.Unmarshal(env.Payload, &payload)
	return payload, err
}

func BuildMessages(payload AgentConfigPayload, input string, history []model.Message) []model.Message {
	msgs := make([]model.Message, 0, 2+len(payload.FewShot)+len(history))
	if payload.System != "" {
		msgs = append(msgs, model.Message{Role: "system", Content: payload.System})
	}
	msgs = append(msgs, payload.FewShot...)
	msgs = append(msgs, history...)
	return append(msgs, model.Message{Role: "user", Content: input})
}
