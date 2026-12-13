package model

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
)

// Limits specifies RPM/TPM rate limits and mock latency timings for one model.
type Limits struct {
	RPM        int           `json:"rpm"`
	TPM        int           `json:"tpm"`
	FirstDelay time.Duration `json:"first_delay,omitempty"`
	ChunkDelay time.Duration `json:"chunk_delay,omitempty"`
}

// Spec declares a model's provider endpoint, admission quotas, and token prices.
type Spec struct {
	ID         string        `json:"id"`
	Provider   string        `json:"provider"`
	BaseURL    string        `json:"base_url,omitempty"`
	APIKey     string        `json:"api_key,omitempty"`
	RPM        int           `json:"rpm"`
	TPM        int           `json:"tpm"`
	FirstDelay time.Duration `json:"first_delay,omitempty"`
	ChunkDelay time.Duration `json:"chunk_delay,omitempty"`

	InputPricePerMillionMicros  int64 `json:"input_price_per_million_micros,omitempty"`
	OutputPricePerMillionMicros int64 `json:"output_price_per_million_micros,omitempty"`
}

// CostMicros rounds the combined input and output cost to the nearest micro-dollar.
func (s Spec) CostMicros(u Usage) int64 {
	cost := int64(u.PromptTokens)*s.InputPricePerMillionMicros + int64(u.CompletionTokens)*s.OutputPricePerMillionMicros
	if cost <= 0 {
		return 0
	}
	return (cost + 500_000) / 1_000_000
}

func (s Spec) Limits() Limits {
	return Limits{
		RPM:        s.RPM,
		TPM:        s.TPM,
		FirstDelay: s.FirstDelay,
		ChunkDelay: s.ChunkDelay,
	}
}

// Registry maps model IDs to their provider configuration and rate limits.
type Registry struct {
	models map[string]Spec
	order  []string
}

// NewRegistry constructs a Registry from a list of model specs.
func NewRegistry(specs []Spec) (*Registry, error) {
	if len(specs) == 0 {
		return nil, fmt.Errorf("model registry requires at least one model")
	}
	models := make(map[string]Spec, len(specs))
	order := make([]string, 0, len(specs))
	for _, s := range specs {
		if s.ID == "" {
			return nil, fmt.Errorf("model spec missing id")
		}
		if s.RPM < 1 || s.TPM < 1 {
			return nil, fmt.Errorf("model %q: RPM and TPM must be positive", s.ID)
		}
		if s.Provider == "" {
			s.Provider = "mock"
		}
		if _, dup := models[s.ID]; !dup {
			order = append(order, s.ID)
		}
		models[s.ID] = s
	}
	slices.Sort(order)
	return &Registry{models: models, order: order}, nil
}

// LoadRegistryFromEnv loads models from MODELS_CONFIG (JSON array) or falls back
// to the default local models (gpt4o, vllm-qwen) with MOCK_* quota overrides.
func LoadRegistryFromEnv() (*Registry, error) {
	defaultBaseURL := platform.Env("MODEL_BASE_URL", "http://localhost:18080/v1")
	if raw := strings.TrimSpace(os.Getenv("MODELS_CONFIG")); raw != "" {
		var specs []Spec
		if err := json.Unmarshal([]byte(raw), &specs); err != nil {
			return nil, fmt.Errorf("parse MODELS_CONFIG: %w", err)
		}
		for i := range specs {
			if specs[i].BaseURL == "" {
				specs[i].BaseURL = defaultBaseURL
			}
		}
		return NewRegistry(specs)
	}

	defaults := []struct {
		id                      string
		prefix                  string
		inputPrice, outputPrice int64
	}{
		{"gpt4o", "MOCK_GPT4O_", 2_500_000, 10_000_000},
		{"vllm-qwen", "MOCK_VLLM_QWEN_", 200_000, 600_000},
	}

	specs := make([]Spec, 0, len(defaults))
	for _, d := range defaults {
		spec := Spec{
			ID:         d.id,
			Provider:   "mock",
			BaseURL:    defaultBaseURL,
			RPM:        6000,
			TPM:        600000,
			FirstDelay: 20 * time.Millisecond,
			ChunkDelay: 10 * time.Millisecond,

			InputPricePerMillionMicros:  d.inputPrice,
			OutputPricePerMillionMicros: d.outputPrice,
		}
		if err := applyQuotaOverrides(&spec, d.prefix); err != nil {
			return nil, err
		}
		specs = append(specs, spec)
	}
	return NewRegistry(specs)
}

func applyQuotaOverrides(spec *Spec, prefix string) error {
	for suffix, target := range map[string]*int{"RPM": &spec.RPM, "TPM": &spec.TPM} {
		key := prefix + suffix
		if value := strings.TrimSpace(os.Getenv(key)); value != "" {
			n, err := strconv.Atoi(value)
			if err != nil || n < 1 {
				return fmt.Errorf("%s must be a positive integer", key)
			}
			*target = n
		}
	}
	for suffix, target := range map[string]*time.Duration{"FIRST_DELAY": &spec.FirstDelay, "CHUNK_DELAY": &spec.ChunkDelay} {
		key := prefix + suffix
		if value := strings.TrimSpace(os.Getenv(key)); value != "" {
			d, err := time.ParseDuration(value)
			if err != nil || d < 0 {
				return fmt.Errorf("%s must be a non-negative duration", key)
			}
			*target = d
		}
	}
	return nil
}

func (r *Registry) Get(id string) (Spec, bool) {
	s, ok := r.models[id]
	return s, ok
}

func (r *Registry) List() []Spec {
	out := make([]Spec, 0, len(r.order))
	for _, id := range r.order {
		out = append(out, r.models[id])
	}
	return out
}

func (r *Registry) Limits() map[string]Limits {
	out := make(map[string]Limits, len(r.models))
	for id, spec := range r.models {
		out[id] = spec.Limits()
	}
	return out
}

// ClientFor builds an OpenAI-compatible HTTP client targeting the model's provider endpoint.
func (r *Registry) ClientFor(id string, httpClient *http.Client) (Client, bool) {
	spec, ok := r.models[id]
	if !ok {
		return Client{}, false
	}
	return Client{
		BaseURL: spec.BaseURL,
		APIKey:  spec.APIKey,
		HTTP:    httpClient,
	}, true
}
