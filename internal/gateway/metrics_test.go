package gateway

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func TestTTFTOnlyStreamingFirstChunk(t *testing.T) {
	for _, tc := range []struct {
		name   string
		stream bool
		body   string
		count  uint64
	}{
		{"stream", true, strings.Repeat("x", 64<<10), 1},
		{"sse-header", false, "data: hello\n\n", 1},
		{"nonstream", false, "response", 0},
		{"empty", true, "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.name == "sse-header" {
					w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
				}
				_, _ = w.Write([]byte(tc.body))
			}))
			defer upstream.Close()
			reg := prometheus.NewRegistry()
			g := Gateway{UpstreamURL: upstream.URL, Registry: reg}
			body := fmt.Sprintf(`{"input":"hello","session_id":"s","stream":%t}`, tc.stream)
			w := httptest.NewRecorder()
			g.Handler().ServeHTTP(w, httptest.NewRequest("POST", "/v1/agent", strings.NewReader(body)))
			if w.Code != 200 || w.Body.String() != tc.body {
				t.Fatalf("response = %d %q", w.Code, w.Body)
			}
			families, err := reg.Gather()
			if err != nil {
				t.Fatal(err)
			}
			var count uint64
			for _, f := range families {
				if f.GetName() == "evohelix_gateway_ttft_ms" {
					for _, m := range f.Metric {
						count += m.GetHistogram().GetSampleCount()
						labels := map[string]string{}
						for _, l := range m.Label {
							labels[l.GetName()] = l.GetValue()
						}
						if labels["release"] != "" || labels["stage"] != "0" || labels["version"] != "stable" || labels["cohort"] != "control" {
							t.Fatalf("labels=%v", labels)
						}
					}
				}
			}
			if count != tc.count {
				t.Fatalf("count=%d want %d", count, tc.count)
			}
		})
	}
}
