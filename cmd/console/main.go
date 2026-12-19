package main

import (
	"crypto/subtle"
	"fmt"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
)

func main() {
	ctx, cancel := platform.Signal()
	defer cancel()
	h, err := newConsole()
	if err != nil {
		log.Fatal(err)
	}
	if err := platform.ServeContext(ctx, platform.Env("LISTEN_ADDR", ":8095"), h); err != nil {
		log.Fatal(err)
	}
}

type console struct {
	token, grafana string
	readOnly       bool
	api            *http.ServeMux
	probes         map[string]string
	static         http.Handler
}

func newConsole() (*console, error) {
	c := &console{
		token:    platform.Env("CONSOLE_API_TOKEN", ""),
		readOnly: platform.EnvBool("CONSOLE_READ_ONLY", false),
		grafana:  platform.Env("GRAFANA_URL", "http://localhost:3000"),
		api:      http.NewServeMux(),
		probes:   make(map[string]string),
		static:   spa(platform.Env("CONSOLE_STATIC_DIR", "./web/dist")),
	}
	for _, service := range []struct {
		name, env, fallback string
		routes              []string
	}{
		{"scheduler", "SCHEDULER_URL", "http://localhost:8081", []string{
			"GET /v2/datasets", "GET /v2/datasets/", "PUT /v2/datasets", "PUT /v2/datasets/",
			"GET /v2/configs", "GET /v2/configs/", "PUT /v2/configs", "PUT /v2/configs/",
			"GET /v2/jobs", "GET /v2/jobs/", "POST /v2/jobs", "POST /v2/jobs/",
		}},
		{"release", "RELEASE_CONTROLLER_URL", "http://localhost:8088", []string{
			"GET /route", "GET /releases", "POST /releases", "GET /releases/{id}",
			"POST /releases/{id}/promote", "POST /releases/{id}/rollback",
		}},
		{"benchmark", "BENCHMARK_SERVICE_URL", "http://localhost:8086", []string{
			"GET /v2/", "POST /v2/", "PATCH /v2/",
		}},
		{"gateway", "GATEWAY_URL", "http://localhost:8080", []string{
			"POST /v1/agent", "POST /v1/feedback",
		}},
		{"replay", "REPLAY_PROXY_URL", "http://localhost:8084", []string{
			"GET /v2/executions/", "POST /recordings/{id}/seal",
		}},
		{"inference", "INFERENCE_PROXY_URL", "http://localhost:8089", []string{
			"GET /internal/executions/",
		}},
		{"prom", "PROMETHEUS_URL", "http://localhost:9090", []string{
			"GET /api/v1/query", "GET /api/v1/query_range", "GET /api/v1/targets",
		}},
	} {
		target, err := url.Parse(platform.Env(service.env, service.fallback))
		if err != nil || target.Host == "" || (target.Scheme != "http" && target.Scheme != "https") {
			return nil, fmt.Errorf("invalid %s", service.env)
		}
		ready := "readyz"
		if service.name == "prom" {
			ready = "-/ready"
		}
		c.probes[service.name] = target.JoinPath(ready).String()
		proxy := &httputil.ReverseProxy{
			Rewrite: func(p *httputil.ProxyRequest) {
				p.SetURL(target)
				p.Out.Header.Del("Authorization")
			},
			Transport: platform.Client(0).Transport,
		}
		if service.name == "gateway" {
			proxy.FlushInterval = -1
		}
		prefix := "/api/" + service.name
		h := http.StripPrefix(prefix, proxy)
		for _, route := range service.routes {
			method, suffix, _ := strings.Cut(route, " ")
			c.api.Handle(method+" "+prefix+suffix, h)
		}
	}
	return c, nil
}

func (c *console) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/api" && !strings.HasPrefix(r.URL.Path, "/api/") {
		c.static.ServeHTTP(w, r)
		return
	}
	if r.Method == "GET" && r.URL.Path == "/api/console/status" {
		c.status(w, r)
		return
	}
	if c.token != "" && subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+c.token)) != 1 {
		platform.WriteError(w, http.StatusUnauthorized, "invalid console token")
		return
	}
	if c.readOnly && r.Method != "GET" && r.Method != "HEAD" {
		platform.WriteError(w, http.StatusForbidden, "console is read-only")
		return
	}
	h, pattern := c.api.Handler(r)
	if !strings.HasPrefix(pattern, r.Method+" ") {
		http.NotFound(w, r)
		return
	}
	h.ServeHTTP(w, r)
}

type probeResult struct {
	Healthy bool   `json:"healthy"`
	Code    int    `json:"status_code"`
	Latency int64  `json:"latency_ms"`
	Error   string `json:"error,omitempty"`
}

func (c *console) status(w http.ResponseWriter, r *http.Request) {
	client := platform.Client(time.Second)
	results := make(map[string]*probeResult, len(c.probes))
	var wg sync.WaitGroup
	for name, endpoint := range c.probes {
		result := &probeResult{}
		results[name] = result
		wg.Add(1)
		go func() {
			defer wg.Done()
			start := time.Now()
			req, _ := http.NewRequestWithContext(r.Context(), "GET", endpoint, nil)
			resp, err := client.Do(req)
			result.Latency = time.Since(start).Milliseconds()
			if err != nil {
				result.Error = err.Error()
				return
			}
			resp.Body.Close()
			result.Code = resp.StatusCode
			result.Healthy = resp.StatusCode >= 200 && resp.StatusCode < 300
		}()
	}
	wg.Wait()
	status := "ok"
	for _, result := range results {
		if !result.Healthy {
			status = "degraded"
			break
		}
	}
	platform.WriteJSON(w, http.StatusOK, map[string]any{
		"status": status, "read_only": c.readOnly, "auth_required": c.token != "",
		"grafana_url": c.grafana, "services": results,
	})
}

func spa(dir string) http.Handler {
	root := http.Dir(dir)
	files := http.FileServer(root)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" && path.Ext(r.URL.Path) == "" {
			f, err := root.Open(r.URL.Path)
			if os.IsNotExist(err) {
				r.URL.Path = "/"
			} else if err == nil {
				f.Close()
			}
		}
		files.ServeHTTP(w, r)
	})
}
