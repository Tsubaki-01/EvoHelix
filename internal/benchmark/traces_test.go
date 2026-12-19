package benchmark

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/storage"
)

func TestTraceExplorer(t *testing.T) {
	s := &Service{}
	h := s.Handler()
	call(t, h, "GET", "/v2/traces", "", 503)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		q := string(body)
		for _, part := range []string{"FROM traces", "GROUP BY trace_id", "request_finished", "feedback", "LEFT JOIN", "FROM trace_evaluations", "argMax", "evaluated_at", "FORMAT JSONEachRow"} {
			if !strings.Contains(q, part) {
				t.Errorf("missing %s in %s", part, q)
			}
		}
		if strings.Contains(q, "INTERVAL 86400 SECOND") {
			if !strings.Contains(q, "LIMIT 50") || strings.Contains(q, "semantic_fail = 1") {
				t.Error(q)
			}
			return
		}
		for _, part := range []string{`'a\\b''c'`, "'r''1'", "'candidate'", "'v''2'", "LIMIT 200", "INTERVAL 2592000 SECOND", "semantic_fail = 1", "signal_value <= 0", "loop_detected = 1", "latency_ms >= 1200"} {
			if !strings.Contains(q, part) {
				t.Errorf("missing %s in %s", part, q)
			}
		}
		io.WriteString(w, `{"trace_id":"t","input":"a@test.com","input_ref":"in","output":"13800138000 `+strings.Repeat("字", 3000)+`","output_ref":"out","correction_text":"Bearer abc","semantic_fail":1}`)
	}))
	defer srv.Close()
	s.ClickHouse = storage.NewClickHouse(storage.ClickHouseConfig{URL: srv.URL}, srv.Client())
	s.SlowThresholdMS = 1200
	for _, query := range []string{"limit=x", "window_seconds=x", "cohort=other"} {
		call(t, h, "GET", "/v2/traces?"+query, "", 400)
	}
	if got := strings.TrimSpace(call(t, h, "GET", "/v2/traces", "", 200)); got != "[]" {
		t.Fatal(got)
	}
	for _, flag := range []string{"1", "true"} {
		got := call(t, h, "GET", "/v2/traces?trace_id=a%5Cb%27c&release_id=r%271&cohort=candidate&config_version=v%272&window_seconds=9999999&limit=400&only_bad="+flag, "", 200)
		var rows []map[string]any
		if err := json.Unmarshal([]byte(got), &rows); err != nil || len(rows) != 1 {
			t.Fatal(err, got)
		}
		row := rows[0]
		if row["input"] != "[email]" || row["output"] != "[phone] "+strings.Repeat("字", 2040) || row["correction_text"] != "Bearer [redacted]" || row["input_ref"] != "in" || row["output_ref"] != "out" || row["semantic_fail"] != float64(1) {
			t.Error(row)
		}
	}
}
