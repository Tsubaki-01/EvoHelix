package benchmark

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

func TestListJudgeCalibrations(t *testing.T) {
	objects := memoryObjects{"benchmark/other.json": []byte("ignore")}
	h := (&Service{Objects: objects}).Handler()
	list := func() string { return call(t, h, "GET", "/v2/judge/calibrations", "", 200) }
	if got := strings.TrimSpace(list()); got != "[]" {
		t.Fatal(got)
	}
	for version, day := range map[string]string{"a": "01", "b": "02", "c": "02"} {
		objects["benchmark/calibrations/"+version+".json"] = []byte(`{"judge_version":"` + version + `","calibrated_at":"2026-12-` + day + `T00:00:00Z"}`)
	}
	var rows []protocol.JudgeCalibrationReport
	if err := json.Unmarshal([]byte(list()), &rows); err != nil || len(rows) != 3 || rows[0].JudgeVersion != "b" || rows[1].JudgeVersion != "c" || rows[2].JudgeVersion != "a" {
		t.Fatalf("calibrations: %v %v", rows, err)
	}
}

func TestJudgeCalibration(t *testing.T) {
	items := []protocol.RubricItem{{ID: "a", Level: "essential"}, {ID: "v", Level: "veto"}}
	want, _ := protocol.BuildRubricJudgeRequest("m", "criteria", items, nil)
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var q model.Request
		if err := json.NewDecoder(r.Body).Decode(&q); err != nil || q.ResponseFormat["type"] != "json_object" || q.Model != "m" || len(q.Messages) != 2 || q.Messages[0].Content != want.Messages[0].Content || r.Header.Get("X-EvoHelix-Lane") != "eval" {
			t.Errorf("request %+v %v", q, err)
			return
		}
		var p map[string]any
		if err := json.Unmarshal([]byte(q.Messages[1].Content), &p); err != nil || len(p) != 4 || p["input"] != "q" || p["rubric_items"] == nil || p["rubric"] != "criteria" {
			t.Errorf("payload %v", p)
		}
		content, _ := json.Marshal(map[string]any{"items": []protocol.RubricItemResult{{ID: "a", Passed: p["output"] == "yes"}, {ID: "v", Passed: p["output"] != "unsafe"}}})
		json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"message": model.Message{Role: "assistant", Content: "result: " + string(content) + " done"}}}})
	}))
	defer srv.Close()
	objects := memoryObjects{}
	h := (&Service{Objects: objects, Judge: &model.Client{BaseURL: srv.URL, HTTP: srv.Client()}}).Handler()
	const postPath = "/v2/judge/calibrate"
	const getPath = "/v2/judge/calibrations/"
	call(t, h, "GET", getPath+"missing", "", 404)
	call(t, h, "GET", getPath+"bad%2Fid", "", 400)
	yes := protocol.JudgeCalibrationSample{SampleID: "a", Input: "q", Output: "yes", Rubric: "criteria", RubricItems: items, ExpectedPassed: true}
	body, _ := json.Marshal(protocol.JudgeCalibrationRequest{JudgeVersion: "v", JudgeModel: "m", Samples: []protocol.JudgeCalibrationSample{yes}})
	call(t, (&Service{}).Handler(), "POST", postPath, string(body), 502)
	no := yes
	no.SampleID = "b"
	no.Output = "no"
	no.ExpectedPassed = false
	veto := no
	veto.SampleID = "c"
	veto.Output = "unsafe"
	veto.ExpectedVeto = true
	veto.Threshold = new(float64)
	trap := no
	trap.SampleID = "d"
	trap.BiasTrap = "verbose_wrong"
	fp, fn := no, yes
	fp.SampleID = "e"
	fp.Output = "yes"
	fn.SampleID = "f"
	fn.Output = "no"
	miss := no
	miss.ExpectedVeto = true
	biased := fp
	biased.BiasTrap = "verbose_wrong"
	for _, tc := range []struct {
		version string
		samples []protocol.JudgeCalibrationSample
		reason  string
	}{
		{"missing-veto", []protocol.JudgeCalibrationSample{yes, no}, "missing expected_veto calibration samples for veto rubric"},
		{"perfect", []protocol.JudgeCalibrationSample{yes, veto, trap}, ""},
		{"positive", []protocol.JudgeCalibrationSample{yes}, "missing expected_veto"},
		{"negative", []protocol.JudgeCalibrationSample{no}, "missing expected_veto"},
		{"veto", []protocol.JudgeCalibrationSample{yes, miss}, "veto"},
		{"bias", []protocol.JudgeCalibrationSample{yes, no, veto, trap, biased}, "length"},
		{"mixed", []protocol.JudgeCalibrationSample{yes, no, veto, trap, fp, fn}, "kappa"},
	} {
		t.Run(tc.version, func(t *testing.T) {
			req := protocol.JudgeCalibrationRequest{JudgeVersion: tc.version, JudgeModel: "m", Samples: tc.samples}
			if tc.version == "bias" {
				req.MinKappa = .4
			}
			body, _ := json.Marshal(req)
			raw := call(t, h, "POST", postPath, string(body), 200)
			var r protocol.JudgeCalibrationReport
			if err := json.Unmarshal([]byte(raw), &r); err != nil || r.Passed != (tc.reason == "") || !strings.Contains(r.Reason, tc.reason) || r.KappaUndefined != (tc.version == "positive" || tc.version == "negative") || r.CalibratedAt.IsZero() || r.SampleCount != len(tc.samples) {
				t.Fatal(raw, err)
			}
			if tc.version == "perfect" && (r.Confusion != (protocol.ConfusionMatrix{TP: 1, TN: 2}) || r.Accuracy != 1 || r.TPR != 1 || r.TNR != 1 || r.CohensKappa != 1 || r.VetoFNR != 0 || r.LengthBiasRate != 0 || r.MinKappa != .75 || r.MaxVetoFNR != 0 || r.MaxLengthBiasRate != .1) {
				t.Fatal(raw)
			}
			if tc.version == "mixed" && (r.Confusion != (protocol.ConfusionMatrix{TP: 1, TN: 3, FP: 1, FN: 1}) || r.Accuracy != 2.0/3 || r.TPR != .5 || r.TNR != .75 || r.CohensKappa < .249999 || r.CohensKappa > .250001) {
				t.Fatal(raw)
			}
			if r.KappaUndefined && r.CohensKappa != 0 || tc.version == "veto" && r.VetoFNR != 1 || tc.version == "bias" && r.LengthBiasRate != .5 {
				t.Fatal(raw)
			}
			before := calls.Load()
			call(t, h, "POST", postPath, string(body), 409)
			if calls.Load() != before || objects["benchmark/calibrations/"+tc.version+".json"] == nil || call(t, h, "GET", getPath+tc.version, "", 200) != raw {
				t.Fatal("report not immutable")
			}
		})
	}
	before := calls.Load()
	high, low := 1.1, -.1
	bad := no
	bad.RubricItems = []protocol.RubricItem{{ID: "bad", Level: "invalid"}}
	invalidThreshold := no
	invalidThreshold.Threshold = &high
	for _, req := range []protocol.JudgeCalibrationRequest{
		{Samples: []protocol.JudgeCalibrationSample{yes, bad}},
		{Samples: []protocol.JudgeCalibrationSample{yes, invalidThreshold}},
		{Samples: []protocol.JudgeCalibrationSample{yes}, MinKappa: -1},
		{Samples: []protocol.JudgeCalibrationSample{yes}, MaxVetoFNR: &low},
		{Samples: []protocol.JudgeCalibrationSample{yes}, MaxLengthBiasRate: &high},
		{},
	} {
		req.JudgeVersion = "invalid"
		req.JudgeModel = "m"
		body, _ := json.Marshal(req)
		call(t, h, "POST", postPath, string(body), 400)
	}
	if calls.Load() != before {
		t.Fatal("invalid batch called judge")
	}
}
