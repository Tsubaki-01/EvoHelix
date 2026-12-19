package model

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Limits specifies RPM/TPM rate limits and mock latency timings for one model.
type Limits struct {
	RPM        int           `json:"rpm"`
	TPM        int           `json:"tpm"`
	FirstDelay time.Duration `json:"first_delay,omitempty"`
	ChunkDelay time.Duration `json:"chunk_delay,omitempty"`
}

type Duration time.Duration

func (d *Duration) UnmarshalJSON(data []byte) error {
	var value time.Duration
	if data[0] == '"' {
		var raw string
		if err := json.Unmarshal(data, &raw); err != nil {
			return err
		}
		parsed, err := time.ParseDuration(raw)
		if err != nil {
			return err
		}
		value = parsed
	} else {
		ns, err := strconv.ParseInt(string(data), 10, 64)
		if err != nil {
			return err
		}
		value = time.Duration(ns)
	}
	if value < 0 {
		return errors.New("duration must be non-negative")
	}
	*d = Duration(value)
	return nil
}

func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// Spec declares a model's provider endpoint, admission quotas, and token prices.
type Spec struct {
	UpstreamModel string   `json:"upstream_model,omitempty"`
	APIKeyEnv     string   `json:"api_key_env,omitempty"`
	ID            string   `json:"id"`
	Provider      string   `json:"provider"`
	BaseURL       string   `json:"base_url,omitempty"`
	APIKey        string   `json:"api_key,omitempty"`
	RPM           int      `json:"rpm"`
	TPM           int      `json:"tpm"`
	FirstDelay    Duration `json:"first_delay,omitempty"`
	ChunkDelay    Duration `json:"chunk_delay,omitempty"`

	InputPricePerMillionMicros  int64 `json:"input_price_per_million_micros,omitempty"`
	OutputPricePerMillionMicros int64 `json:"output_price_per_million_micros,omitempty"`
}

func (s Spec) UpstreamModelName() string { return cmp.Or(s.UpstreamModel, s.ID) }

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
		FirstDelay: time.Duration(s.FirstDelay),
		ChunkDelay: time.Duration(s.ChunkDelay),
	}
}

// Registry maps model IDs to their provider configuration and rate limits.
type Registry struct {
	models map[string]Spec
	order  []string
}

var validModelID = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

// NewRegistry constructs a Registry from a list of model specs.
func NewRegistry(specs []Spec) (*Registry, error) {
	if len(specs) == 0 {
		return nil, fmt.Errorf("model registry requires at least one model")
	}
	models := make(map[string]Spec, len(specs))
	order := make([]string, 0, len(specs))
	for _, s := range specs {
		if !validModelID.MatchString(s.ID) {
			return nil, fmt.Errorf("invalid model id %q", s.ID)
		}
		if s.RPM < 1 || s.TPM < 1 {
			return nil, fmt.Errorf("model %q: RPM and TPM must be positive", s.ID)
		}
		if s.FirstDelay < 0 || s.ChunkDelay < 0 {
			return nil, fmt.Errorf("model %q: delays must be non-negative", s.ID)
		}
		if s.InputPricePerMillionMicros < 0 || s.OutputPricePerMillionMicros < 0 {
			return nil, fmt.Errorf("model %q: prices must be non-negative", s.ID)
		}
		if _, dup := models[s.ID]; dup {
			return nil, fmt.Errorf("duplicate model id %q", s.ID)
		}
		s.Provider = cmp.Or(s.Provider, "openai")
		order = append(order, s.ID)
		models[s.ID] = s
	}
	slices.Sort(order)
	return &Registry{models: models, order: order}, nil
}

// LoadRegistryFromEnv prefers inline JSON over a registry file.
func LoadRegistryFromEnv() (*Registry, error) {
	raw := []byte(strings.TrimSpace(os.Getenv("MODELS_CONFIG")))
	source := "MODELS_CONFIG"
	if len(raw) == 0 {
		source = strings.TrimSpace(os.Getenv("MODELS_CONFIG_FILE"))
		if source == "" {
			return nil, errors.New("model registry not configured: set MODELS_CONFIG_FILE or MODELS_CONFIG")
		}
		var err error
		raw, err = os.ReadFile(source)
		if err != nil {
			return nil, err
		}
	}
	var specs []Spec
	if err := json.Unmarshal(raw, &specs); err != nil {
		return nil, fmt.Errorf("parse %s: %w", source, err)
	}
	baseURL := strings.TrimSpace(os.Getenv("MODEL_BASE_URL"))
	for i := range specs {
		spec := &specs[i]
		spec.BaseURL = cmp.Or(spec.BaseURL, baseURL)
		if spec.BaseURL == "" {
			return nil, fmt.Errorf("model %q: base_url or MODEL_BASE_URL required", spec.ID)
		}
		if spec.APIKey == "" && spec.APIKeyEnv != "" {
			spec.APIKey = strings.TrimSpace(os.Getenv(spec.APIKeyEnv))
			if spec.APIKey == "" && spec.Provider != "mock" {
				return nil, fmt.Errorf("model %q: api_key_env %q is empty", spec.ID, spec.APIKeyEnv)
			}
		}
	}
	return NewRegistry(specs)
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
		UpstreamModel: spec.UpstreamModelName(),
		BaseURL:       spec.BaseURL,
		APIKey:        spec.APIKey,
		HTTP:          httpClient,
	}, true
}
