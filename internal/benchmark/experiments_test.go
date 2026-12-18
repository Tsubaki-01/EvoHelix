package benchmark

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/google/uuid"
)

func TestRecordExperiment(t *testing.T) {
	objects := memoryObjects{}
	s := &Service{Objects: objects}
	h := s.Handler()
	const path = "/v2/experiments"
	for _, bad := range []string{
		`{"dataset_version":"d"}`,
		`{"config_version":"v"}`,
		`{"config_version":"v","dataset_version":"d","status":"running"}`,
		`{"config_version":"v","dataset_version":"d","experiment_id":"a/b"}`,
		`{"config_version":"v","dataset_version":"d","experiment_id":"a..b"}`,
	} {
		call(t, h, "POST", path, bad, 400)
	}
	if len(objects) != 0 {
		t.Fatal("invalid records persisted")
	}
	call(t, h, "GET", path+"/a%2Fb", "", 400)
	call(t, h, "GET", path+"/unknown", "", 404)
	body := call(t, h, "POST", path, `{"config_version":"v2","dataset_version":"d","parent_version":"v1","parent_id":"p","job_id":"j","release_id":"r","hypothesis":"h","mutation_summary":"m","tags":{"team":"x"},"metrics":{"pass_at_k":0.8,"tool_error_rate":0.1}}`, 200)
	var rec protocol.ExperimentRecord
	if err := json.Unmarshal([]byte(body), &rec); err != nil {
		t.Fatal(err)
	}
	if _, err := uuid.Parse(rec.ExperimentID); err != nil || rec.Status != "recorded" || rec.CreatedAt.IsZero() || rec.CreatedAt.Location() != time.UTC {
		t.Fatal(body)
	}
	key := "benchmark/experiments/" + rec.ExperimentID + ".json"
	if objects[key] == nil || rec.ParentID != "p" || rec.ParentVersion != "v1" || rec.JobID != "j" || rec.ReleaseID != "r" || rec.Hypothesis != "h" || rec.MutationSummary != "m" || rec.Tags["team"] != "x" || rec.Metrics.PassAtK != .8 || rec.Metrics.ToolErrorRate != .1 {
		t.Fatal(body)
	}
	rec.ConfigVersion = "changed"
	if _, err := s.RecordExperiment(context.Background(), rec); !errors.Is(err, storage.ErrExists) {
		t.Fatal(err)
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	call(t, h, "POST", path, string(raw), 409)
	if got := call(t, h, "GET", path+"/"+rec.ExperimentID, "", 200); got != body {
		t.Fatalf("stored record changed: %s", got)
	}
}

func experimentIDs(records []protocol.ExperimentRecord) []string {
	ids := make([]string, len(records))
	for i, r := range records {
		ids[i] = r.ExperimentID
	}
	return ids
}

func TestListAndParetoExperiments(t *testing.T) {
	s := &Service{Objects: memoryObjects{}}
	h := s.Handler()
	stamp := time.Unix(100, 0).UTC()
	for _, r := range []protocol.ExperimentRecord{
		{ExperimentID: "b", DatasetVersion: "d", CreatedAt: stamp, Status: "promoted", Metrics: protocol.ExperimentMetrics{PassRate: .9, CostMicros: 100}},
		{ExperimentID: "a", DatasetVersion: "d", CreatedAt: stamp, Status: "rejected_gate", Metrics: protocol.ExperimentMetrics{PassRate: .89, CostMicros: 50}},
		{ExperimentID: "c", DatasetVersion: "d", CreatedAt: stamp.Add(time.Second), Status: "rejected_overfit", Metrics: protocol.ExperimentMetrics{PassRate: .8, CostMicros: 100}},
		{ExperimentID: "veto", DatasetVersion: "d", CreatedAt: stamp, Status: "rejected_safety", Metrics: protocol.ExperimentMetrics{PassRate: 1}},
		{ExperimentID: "other", DatasetVersion: "other", CreatedAt: stamp.Add(-time.Second), Status: "recorded", Metrics: protocol.ExperimentMetrics{PassRate: 1}},
	} {
		r.ConfigVersion = "v-" + r.ExperimentID
		if _, err := s.RecordExperiment(context.Background(), r); err != nil {
			t.Fatal(err)
		}
	}
	for path, want := range map[string][]string{
		"":                                {"c", "a", "b", "veto", "other"},
		"?dataset_version=d":              {"c", "a", "b", "veto"},
		"/pareto":                         {"b", "other"},
		"/pareto?dataset_version=d":       {"b"},
		"/pareto?dataset_version=unknown": {},
	} {
		body := call(t, h, "GET", "/v2/experiments"+path, "", 200)
		var got []protocol.ExperimentRecord
		if err := json.Unmarshal([]byte(body), &got); err != nil || got == nil || !slices.Equal(experimentIDs(got), want) {
			t.Fatalf("%s: want %v, got %s", path, want, body)
		}
	}
}

func TestParetoFrontier(t *testing.T) {
	records := []protocol.ExperimentRecord{
		{ExperimentID: "veto", Metrics: protocol.ExperimentMetrics{PassRate: 1, PassPowK: 1, SafetyVetos: 1}},
		{ExperimentID: "rejected", Status: "rejected_safety", Metrics: protocol.ExperimentMetrics{PassRate: 1, PassPowK: 1}},
		{ExperimentID: "cheap", Metrics: protocol.ExperimentMetrics{PassRate: .89, PassPowK: .8, CostMicros: 40, P99LatencyMS: 80}},
		{ExperimentID: "tie-z", Metrics: protocol.ExperimentMetrics{PassRate: .9, PassPowK: .8, CostMicros: 50, P99LatencyMS: 80}},
		{ExperimentID: "tie-a", Metrics: protocol.ExperimentMetrics{PassRate: .9, PassPowK: .8, CostMicros: 50, P99LatencyMS: 80, PassAtK: 1, ToolErrorRate: .1}},
		{ExperimentID: "fast", Metrics: protocol.ExperimentMetrics{PassRate: .9, PassPowK: .8, CostMicros: 60, P99LatencyMS: 70}},
		{ExperimentID: "reliable", Metrics: protocol.ExperimentMetrics{PassRate: .9, PassPowK: .85, CostMicros: 60, P99LatencyMS: 80}},
		{ExperimentID: "less-accurate", Metrics: protocol.ExperimentMetrics{PassRate: .88, PassPowK: .8, CostMicros: 40, P99LatencyMS: 80}},
		{ExperimentID: "less-reliable", Metrics: protocol.ExperimentMetrics{PassRate: .9, PassPowK: .75, CostMicros: 50, P99LatencyMS: 80}},
		{ExperimentID: "expensive", Metrics: protocol.ExperimentMetrics{PassRate: .9, PassPowK: .8, CostMicros: 51, P99LatencyMS: 80}},
		{ExperimentID: "slow", Metrics: protocol.ExperimentMetrics{PassRate: .9, PassPowK: .8, CostMicros: 50, P99LatencyMS: 81}},
	}
	want := []string{"reliable", "tie-a", "tie-z", "fast", "cheap"}
	for range 2 {
		before := experimentIDs(records)
		got := experimentIDs(protocol.ParetoFrontier(records))
		if !slices.Equal(got, want) || !slices.Equal(before, experimentIDs(records)) {
			t.Fatalf("frontier %v, input %v", got, experimentIDs(records))
		}
		slices.Reverse(records)
	}
}

func TestExperimentPatch(t *testing.T) {
	s := Service{Objects: memoryObjects{}}
	h := s.Handler()
	call(t, h, "POST", "/v2/experiments", `{"experiment_id":"x","config_version":"v","dataset_version":"d"}`, 200)
	const path = "/v2/experiments/x"
	call(t, h, "PATCH", path, `{"status":"bad"}`, 400)
	call(t, h, "PATCH", path, `{"status":"promoted","release_id":"r"}`, 200)
	for _, status := range []string{"rejected_gate", "rejected_overfit"} {
		call(t, h, "PATCH", path, `{"status":"`+status+`"}`, 200)
		r, err := s.GetExperiment(context.Background(), "x")
		if err != nil || r.ReleaseID != "r" || r.Status != status || len(protocol.ParetoFrontier([]protocol.ExperimentRecord{r})) != 0 {
			t.Fatal(r, err)
		}
	}
}
