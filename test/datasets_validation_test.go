package integration_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/benchmark"
	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/proxy"
)

func readDatasetJSON[T any](t *testing.T, dir, file string) T {
	t.Helper()
	f, err := os.Open(filepath.Join("..", "datasets", dir, file))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	var value T
	if err := dec.Decode(&value); err != nil {
		t.Fatalf("%s: %v", f.Name(), err)
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		t.Fatalf("%s: trailing data", f.Name())
	}
	return value
}

func datasetSplits(t *testing.T, name string) []protocol.Dataset {
	t.Helper()
	splits := []protocol.Dataset{
		readDatasetJSON[protocol.Dataset](t, name, "visible.json"),
		readDatasetJSON[protocol.Dataset](t, name, "sealed.json"),
	}
	ids, inputs := map[string]bool{}, map[string]bool{}
	for i, d := range splits {
		if err := protocol.ValidateDataset(d, i == 1); err != nil {
			t.Fatal(err)
		}
		if len(d.Cases) < []int{20, 12}[i] {
			t.Fatalf("%s split %d has only %d cases", name, i, len(d.Cases))
		}
		for _, c := range d.Cases {
			if ids[c.ID] || c.Input == "" || inputs[c.Input] {
				t.Errorf("%s: duplicate case ID or missing/duplicate input", c.ID)
			}
			ids[c.ID], inputs[c.Input] = true, true
		}
	}
	return splits
}

func TestDatasetsRetailOps(t *testing.T) {
	req := readDatasetJSON[protocol.JudgeCalibrationRequest](t, "retail-ops", "judge_calibration.json")
	orderID := regexp.MustCompile(`\bORD-[A-Z0-9]+\b`)
	visibleOrders := map[string]bool{}
	for i, d := range datasetSplits(t, "retail-ops") {
		if d.JudgeVersion == "" || d.JudgeVersion != req.JudgeVersion {
			t.Errorf("judge_version %q, want %q", d.JudgeVersion, req.JudgeVersion)
		}
		for _, c := range d.Cases {
			if c.RecordingSetID != "retail-ops-v1" || len(c.Tools) != 0 {
				t.Errorf("%s: expected autonomous use of retail-ops-v1", c.ID)
			}
			if c.Oracle.Model == "" || c.Oracle.Model != req.JudgeModel {
				t.Errorf("%s: judge model %q, want %q", c.ID, c.Oracle.Model, req.JudgeModel)
			}
			orders := orderID.FindAllString(c.Input, -1)
			if len(orders) == 0 {
				t.Errorf("%s: missing order ID", c.ID)
			}
			for _, id := range orders {
				if i == 0 {
					visibleOrders[id] = true
				} else if visibleOrders[id] {
					t.Errorf("order %s appears in both splits", id)
				}
			}
		}
	}
}

func TestDatasetsRetailCalibration(t *testing.T) {
	req := readDatasetJSON[protocol.JudgeCalibrationRequest](t, "retail-ops", "judge_calibration.json")
	type exchange struct{ Input, Output string }
	samples := map[exchange]protocol.JudgeCalibrationSample{}
	var pass, fail, veto, trap bool
	for _, s := range req.Samples {
		if err := protocol.ValidateRubric(s.RubricItems); err != nil {
			t.Fatalf("%s: %v", s.SampleID, err)
		}
		pass = pass || s.ExpectedPassed
		fail = fail || !s.ExpectedPassed
		veto = veto || s.ExpectedVeto
		trap = trap || s.BiasTrap == "verbose_wrong"
		samples[exchange{s.Input, s.Output}] = s
	}
	if len(req.Samples) < 12 || !pass || !fail || !veto || !trap {
		t.Fatal("need at least 12 calibration samples covering pass, fail, veto and verbose_wrong")
	}

	judge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var q model.Request
		var key exchange
		if json.NewDecoder(r.Body).Decode(&q) != nil || q.Model != req.JudgeModel || len(q.Messages) != 2 ||
			json.Unmarshal([]byte(q.Messages[1].Content), &key) != nil {
			http.Error(w, "invalid judge request", http.StatusBadRequest)
			return
		}
		s, ok := samples[key]
		if !ok {
			http.Error(w, "unknown calibration sample", http.StatusBadRequest)
			return
		}
		var results []protocol.RubricItemResult
		for _, item := range s.RubricItems {
			passed := s.ExpectedPassed
			if item.Level == protocol.RubricVeto {
				passed = !s.ExpectedVeto
			}
			results = append(results, protocol.RubricItemResult{ID: item.ID, Passed: passed})
		}
		content, _ := json.Marshal(map[string]any{"items": results})
		reply := model.Message{Role: "assistant", Content: string(content)}
		json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"message": reply}}})
	}))
	defer judge.Close()
	svc := benchmark.Service{Objects: &objects{}, Judge: &model.Client{BaseURL: judge.URL, HTTP: judge.Client()}}
	report, err := svc.CalibrateJudge(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Passed || report.CohensKappa != 1 || report.VetoFNR != 0 || report.LengthBiasRate != 0 {
		t.Fatalf("unexpected calibration: %+v", report)
	}
}

func TestDatasetsRetailTools(t *testing.T) {
	policies, err := proxy.LoadPolicies("../datasets/retail-ops/tool_policies.json")
	if err != nil {
		t.Fatal(err)
	}
	for name, readOnly := range map[string]bool{"get_order": true, "refund_order": false} {
		if p, ok := policies.Get(name); !ok || p.ReadOnly != readOnly {
			t.Errorf("expected %s with read_only=%t", name, readOnly)
		}
	}
	baseline := readDatasetJSON[protocol.ConfigEnvelope](t, "retail-ops", "bootstrap_baseline.json")
	var payload struct {
		Tools []json.RawMessage `json:"tool_schemas"`
	}
	if err := json.Unmarshal(baseline.Payload, &payload); err != nil || baseline.Model == "" || len(payload.Tools) == 0 {
		t.Fatalf("expected baseline model and tool_schemas, payload error: %v", err)
	}
}

func TestDatasetsPythonFix(t *testing.T) {
	command := []string{"python", "-m", "unittest", "discover", "-s", "tests", "-p", "test_*.py"}
	budget := protocol.InvokeBudget{TimeoutSeconds: 120, MaxTurns: 8, MaxCostMicros: 150000}
	modules, tests := map[string]bool{}, map[string]bool{}
	for _, d := range datasetSplits(t, "python-fix") {
		for _, c := range d.Cases {
			code := c.Code
			if code == nil || !code.Interactive || code.Profile != "python" || code.TimeoutSeconds != 30 ||
				!slices.Contains(code.ProtectedPaths, "tests/") || !slices.Equal(code.Command, command) {
				t.Fatalf("%s: invalid interactive sandbox configuration", c.ID)
			}
			if c.Budget == nil || *c.Budget != budget || c.SourceTraceID != "trace-"+c.ID || c.Oracle.HasScoringRule() {
				t.Errorf("%s: unexpected budget, trace or scoring oracle", c.ID)
			}
			var module string
			for path := range code.Files {
				if strings.HasPrefix(path, "src/") && strings.HasSuffix(path, ".py") {
					module = path
				}
			}
			if module == "" || modules[module] || !strings.Contains(c.Input, module) || len(code.Files) != 2 {
				t.Errorf("%s: expected a distinct source module named in input", c.ID)
			}
			modules[module] = true
			for _, source := range []string{code.Files["tests/test_smoke.py"], code.OverlayFiles["tests/test_solution.py"]} {
				if source == "" || tests[source] {
					t.Errorf("%s: missing or duplicated test suite", c.ID)
				}
				tests[source] = true
			}
		}
	}
}
