package main

import (
	"os"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
)

func TestLoadBootstrapConfig(t *testing.T) {
	r, err := model.NewRegistry([]model.Spec{{ID: "gpt4o", RPM: 1, TPM: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := loadBootstrapConfig(" ", r); err != nil || ok {
		t.Fatal(ok, err)
	}
	if cfg, ok, err := loadBootstrapConfig("../../deploy/config/bootstrap-agent.local.json", r); err != nil || !ok || cfg.Model != "gpt4o" {
		t.Fatal(cfg, ok, err)
	}
	p := t.TempDir() + "/cfg.json"
	for _, raw := range []string{`{"model":"unknown","payload":{}}`, `{"model":"gpt4o"}`, "{"} {
		if err := os.WriteFile(p, []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
		if _, _, err := loadBootstrapConfig(p, r); err == nil {
			t.Error(raw)
		}
	}
}
