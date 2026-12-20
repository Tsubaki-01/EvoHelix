package protocol

import "encoding/json"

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
	System      string   `json:"system,omitempty"`
	Temperature *float64 `json:"temperature,omitempty"`
	MaxTokens   int      `json:"max_tokens,omitempty"`
}

func DecodeAgentConfig(env ConfigEnvelope) (AgentConfigPayload, error) {
	var payload AgentConfigPayload
	err := json.Unmarshal(env.Payload, &payload)
	return payload, err
}
