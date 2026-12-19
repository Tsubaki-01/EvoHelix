package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestOnlineConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rubric.json")
	t.Setenv("ONLINE_EVAL_SAMPLE_RATE", "0.25")
	t.Setenv("ONLINE_EVAL_JUDGE_MODEL", "judge")
	t.Setenv("ONLINE_EVAL_RUBRIC_FILE", path)
	write := func(body string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(`[{"id":"r","level":"essential","description":"matches order"}]`)
	cfg, err := onlineConfig(900)
	if err != nil || cfg.SampleRate != 0.25 || cfg.JudgeModel != "judge" || cfg.MaxLatencyMS != 900 || len(cfg.RubricItems) != 1 || cfg.RubricItems[0].ID != "r" {
		t.Fatal(cfg, err)
	}
	for _, body := range []string{"[]", `[{"id":"r","level":"unknown"}]`} {
		write(body)
		if _, err := onlineConfig(900); err == nil {
			t.Errorf("accepted %s", body)
		}
	}
	t.Setenv("ONLINE_EVAL_RUBRIC_FILE", "")
	t.Setenv("ONLINE_EVAL_SAMPLE_RATE", "2")
	if _, err := onlineConfig(900); err == nil {
		t.Error("accepted invalid sample rate")
	}
}

func TestCandidateRate(t *testing.T) {
	t.Setenv("ONLINE_EVAL_RUBRIC_FILE", "")
	t.Setenv("ONLINE_EVAL_CANDIDATE_SAMPLE_RATE", "")
	cfg, err := onlineConfig(1)
	if err != nil || cfg.CandidateSampleRate != .2 {
		t.Fatal(cfg, err)
	}
	t.Setenv("ONLINE_EVAL_CANDIDATE_SAMPLE_RATE", "1.01")
	if _, err := onlineConfig(1); err == nil {
		t.Fatal("accepted invalid rate")
	}
}

func TestOnlineJudgeConfig(t *testing.T) {
	t.Setenv("ONLINE_EVAL_JUDGE_MODEL", " ")
	t.Setenv("ONLINE_EVAL_RUBRIC_FILE", "")
	if cfg, err := onlineConfig(1); err != nil || cfg.JudgeModel != "" {
		t.Fatal(cfg, err)
	}
	t.Setenv("ONLINE_EVAL_RUBRIC_FILE", "../../deploy/config/online-rubric.example.json")
	if _, err := onlineConfig(1); err == nil {
		t.Fatal("accepted rubric without judge")
	}
	t.Setenv("ONLINE_EVAL_JUDGE_MODEL", " judge ")
	if cfg, err := onlineConfig(1); err != nil || cfg.JudgeModel != "judge" {
		t.Fatal(cfg, err)
	}
}
