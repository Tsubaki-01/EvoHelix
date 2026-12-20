package model

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestRegistryEnv(t *testing.T) {
	t.Setenv("MODELS_CONFIG", "")
	t.Setenv("MODELS_CONFIG_FILE", "")
	if _, err := LoadRegistryFromEnv(); err == nil {
		t.Fatal("accepted missing config")
	}
	t.Setenv("MODELS_CONFIG_FILE", "../../deploy/config/models.local.json")
	reg, err := LoadRegistryFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if s, ok := reg.Get("gpt4o"); !ok || s.Limits().FirstDelay != 20*time.Millisecond {
		t.Fatal(s)
	}
	t.Setenv("MODELS_CONFIG_FILE", "../../deploy/config/models.example.json")
	for _, k := range []string{"OPENAI_API_KEY", "OPENROUTER_API_KEY", "DEEPSEEK_API_KEY"} {
		t.Setenv(k, " dummy ")
	}
	reg, err = LoadRegistryFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if s, _ := reg.Get("claude-sonnet"); s.APIKey != "dummy" || s.UpstreamModelName() != "anthropic/claude-3.5-sonnet" {
		t.Fatal(s)
	}
	t.Setenv("OPENAI_API_KEY", " ")
	if _, err := LoadRegistryFromEnv(); err == nil {
		t.Fatal("accepted missing key")
	}
	t.Setenv("MODELS_CONFIG", `[{"id":"inline","rpm":1,"tpm":2}]`)
	t.Setenv("MODEL_BASE_URL", "")
	if _, err := LoadRegistryFromEnv(); err == nil {
		t.Fatal("accepted missing URL")
	}
	t.Setenv("MODEL_BASE_URL", " http://example.test ")
	reg, err = LoadRegistryFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if s, _ := reg.Get("inline"); s.Provider != "openai" || s.BaseURL != "http://example.test" || s.UpstreamModelName() != "inline" {
		t.Fatal(s)
	}
}

func TestInvalidRegistry(t *testing.T) {
	s := Spec{ID: "alias", RPM: 1, TPM: 1}
	for _, list := range [][]Spec{
		{s, s},
		{{ID: "openai/gpt-4o", RPM: 1, TPM: 1}},
		{{ID: "a b", RPM: 1, TPM: 1}},
		{{ID: "a", TPM: 1}},
		{{ID: "a", RPM: 1}},
		{{ID: "a", RPM: 1, TPM: 1, FirstDelay: -1}},
		{{ID: "a", RPM: 1, TPM: 1, OutputPricePerMillionMicros: -1}},
	} {
		if _, err := NewRegistry(list); err == nil {
			t.Errorf("accepted %+v", list)
		}
	}
}

func TestDurationJSON(t *testing.T) {
	for _, raw := range []string{`"20ms"`, "20000000"} {
		var d Duration
		if err := json.Unmarshal([]byte(raw), &d); err != nil || time.Duration(d) != 20*time.Millisecond {
			t.Fatal(d, err)
		}
		if b, err := json.Marshal(d); err != nil || string(b) != "20000000" {
			t.Fatal(string(b), err)
		}
	}
	for _, raw := range []string{`"-1ms"`, "-1", "null", "1.2", `"bad"`} {
		if json.Unmarshal([]byte(raw), new(Duration)) == nil {
			t.Error(raw)
		}
	}
}

func TestUpstreamModel(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Model string }
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Model != "org/model" {
			t.Error(req, err)
		}
		w.Write([]byte(`{"choices":[{"message":{"content":"ok"}}],"data":[{"index":0,"embedding":[1]}]}`))
	}))
	defer srv.Close()
	reg, err := NewRegistry([]Spec{{ID: "alias", UpstreamModel: "org/model", RPM: 1, TPM: 1, BaseURL: srv.URL}})
	if err != nil {
		t.Fatal(err)
	}
	c, _ := reg.ClientFor("alias", srv.Client())
	if _, err := c.Complete(context.Background(), Request{Model: "alias"}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Embed(context.Background(), EmbeddingRequest{Model: "alias", Input: []string{"a"}}); err != nil {
		t.Fatal(err)
	}
}
