package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func consoleForTest(t *testing.T, upstream http.HandlerFunc, token string, readOnly bool) http.Handler {
	t.Helper()
	server := httptest.NewServer(upstream)
	t.Cleanup(server.Close)
	for _, key := range []string{"SCHEDULER_URL", "RELEASE_CONTROLLER_URL", "BENCHMARK_SERVICE_URL", "GATEWAY_URL", "REPLAY_PROXY_URL", "INFERENCE_PROXY_URL", "PROMETHEUS_URL"} {
		t.Setenv(key, server.URL)
	}
	t.Setenv("CONSOLE_API_TOKEN", token)
	t.Setenv("CONSOLE_READ_ONLY", fmt.Sprint(readOnly))
	h, err := newConsole()
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func request(h http.Handler, method, path, auth string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, nil)
	if auth != "" {
		r.Header.Set("Authorization", auth)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestConsoleAllowlist(t *testing.T) {
	h := consoleForTest(t, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, r.Method+" "+r.URL.RequestURI())
	}, "", false)
	for _, route := range []string{
		"GET scheduler/v2/jobs?limit=3", "POST scheduler/v2/jobs/ab-compare", "GET scheduler/v2/jobs/j/artifacts?case_id=c",
		"GET scheduler/v2/datasets", "PUT scheduler/v2/datasets/d", "GET scheduler/v2/configs", "PUT scheduler/v2/configs/c",
		"GET release/route", "POST release/releases", "GET release/releases", "GET release/releases/r", "POST release/releases/r/rollback", "POST release/releases/r/promote",
		"GET benchmark/v2/traces", "POST benchmark/v2/judge/calibrate", "PATCH benchmark/v2/experiments/e",
		"POST gateway/v1/agent", "POST gateway/v1/feedback", "GET replay/v2/executions/x/events", "POST replay/recordings/r/seal",
		"GET inference/internal/executions/e", "GET prom/api/v1/query?query=up%7B%7D", "GET prom/api/v1/query_range", "GET prom/api/v1/targets",
	} {
		method, path, _ := strings.Cut(route, " ")
		_, suffix, _ := strings.Cut(path, "/")
		w := request(h, method, "/api/"+path, "")
		if w.Code != 200 || w.Body.String() != method+" /"+suffix {
			t.Errorf("%s: %d %s", route, w.Code, w.Body)
		}
	}
	for _, route := range []string{
		"POST release/gateway-seconds", "PUT release/v2/sealed-datasets/holdout", "GET release/v2/sealed-datasets/x",
		"GET release/releases/r/rollback", "POST release/releases/r", "POST release/releases/r/x/promote", "GET release/metrics",
		"GET scheduler/v2/jobsXYZ", "POST scheduler/v2/configs", "PUT scheduler/v2/jobs", "GET scheduler/v2/sealed-datasets/d",
		"DELETE benchmark/v2/traces", "GET benchmark/metrics", "GET gateway/v1/agent", "GET replay/recordings/x/seal",
		"POST replay/recordings/x/delete", "GET inference/internal/config", "GET prom/api/v1/labels", "POST prom/api/v1/query", "GET unknown/path",
	} {
		method, path, _ := strings.Cut(route, " ")
		if w := request(h, method, "/api/"+path, ""); w.Code != 404 {
			t.Errorf("%s: %d %s", route, w.Code, w.Body)
		}
	}
}

func TestConsoleAccess(t *testing.T) {
	h := consoleForTest(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Error("console token forwarded")
		}
		w.WriteHeader(204)
	}, "secret", true)
	for _, tc := range []struct {
		method, auth string
		code         int
	}{
		{"GET", "", 401}, {"GET", "secret", 401}, {"GET", "Bearer wrong", 401}, {"GET", "Bearer secret", 204},
		{"POST", "Bearer secret", 403}, {"PUT", "Bearer secret", 403}, {"PATCH", "Bearer secret", 403}, {"DELETE", "Bearer secret", 403},
	} {
		w := request(h, tc.method, "/api/scheduler/v2/jobs", tc.auth)
		if w.Code != tc.code {
			t.Errorf("%s %q: %d", tc.method, tc.auth, w.Code)
		}
	}
}

func TestConsoleStatus(t *testing.T) {
	t.Setenv("GRAFANA_URL", "https://charts.example")
	var calls atomic.Int32
	allStarted := make(chan struct{})
	h := consoleForTest(t, func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if n == 7 {
			close(allStarted)
		}
		select {
		case <-allStarted:
		case <-r.Context().Done():
			return
		}
		switch r.URL.Path {
		case "/-/ready":
			if n <= 7 {
				w.WriteHeader(503)
			}
		case "/readyz":
		default:
			t.Error(r.URL)
		}
	}, "token", true)
	for _, want := range []string{"degraded", "ok"} {
		w := request(h, "GET", "/api/console/status", "")
		var result struct {
			Status   string
			ReadOnly bool   `json:"read_only"`
			Auth     bool   `json:"auth_required"`
			Grafana  string `json:"grafana_url"`
			Services map[string]struct {
				Healthy bool
				Code    int    `json:"status_code"`
				Latency *int64 `json:"latency_ms"`
			}
		}
		if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil || w.Code != 200 || result.Status != want || !result.ReadOnly || !result.Auth || result.Grafana != "https://charts.example" || len(result.Services) != 7 {
			t.Fatal(w.Code, w.Body, err)
		}
		for name, probe := range result.Services {
			code := 200
			if name == "prom" && want == "degraded" {
				code = 503
			}
			if probe.Code != code || probe.Healthy != (code == 200) || probe.Latency == nil {
				t.Error(name, probe)
			}
		}
	}
}

func TestGatewayStream(t *testing.T) {
	finish := make(chan struct{})
	h := consoleForTest(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: first\n\n")
		w.(http.Flusher).Flush()
		select {
		case <-finish:
			io.WriteString(w, "data: last\n\n")
		case <-r.Context().Done():
		}
	}, "", false)
	srv := httptest.NewServer(h)
	defer srv.Close()
	defer close(finish)
	client := &http.Client{Timeout: 3 * time.Second}
	res, err := client.Post(srv.URL+"/api/gateway/v1/agent", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	line, err := bufio.NewReader(res.Body).ReadString('\n')
	if err != nil || line != "data: first\n" || res.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatal(line, err)
	}
}

func TestConsoleSPA(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("CONSOLE_STATIC_DIR", dir)
	for name, body := range map[string]string{"index.html": "dashboard", "app.js": "script", "manifest": "plain"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	h, err := newConsole()
	if err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]string{"/": "dashboard", "/jobs/j": "dashboard", "/app.js": "script", "/manifest": "plain", "/missing.js": "", "/api/not-found": "", "/api": "", "/api/": ""} {
		w := request(h, "GET", path, "")
		if want == "" && w.Code != 404 || want != "" && (w.Code != 200 || w.Body.String() != want) {
			t.Errorf("%s: %d %s", path, w.Code, w.Body)
		}
	}
}
