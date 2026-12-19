package integration_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/benchmark"
	"github.com/Tsubaki-01/EvoHelix/internal/eval"
	"github.com/Tsubaki-01/EvoHelix/internal/inference"
	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/proxy"
	"github.com/Tsubaki-01/EvoHelix/internal/release"
	"github.com/Tsubaki-01/EvoHelix/internal/runner"
	"github.com/Tsubaki-01/EvoHelix/internal/sandbox"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/Tsubaki-01/EvoHelix/internal/workflow"
	"github.com/Tsubaki-01/EvoHelix/test/fakes/mockllm"
	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

func rsiServer(t *testing.T, h http.Handler) string {
	s := httptest.NewServer(h)
	t.Cleanup(s.Close)
	return s.URL
}

func rsiPython(t *testing.T, python, script string) string {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	url := "http://" + ln.Addr().String()
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()
	cmd := exec.Command(python, "-B", "examples/"+script)
	cmd.Dir = ".."
	cmd.Env = append(os.Environ(), "HOST=127.0.0.1", "PORT="+strconv.Itoa(port), "PYTHONPATH=sdk/python", "NO_PROXY=*")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { cmd.Wait(); close(done) }()
	t.Cleanup(func() {
		cmd.Process.Kill()
		<-done
		if t.Failed() && stderr.Len() > 0 {
			t.Log(stderr.String())
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	for {
		if request(ctx, "GET", url+"/healthz", nil, nil, 200) == nil {
			return url
		}
		select {
		case <-done:
			t.Fatalf("%s exited: %s", script, stderr.String())
		case <-ctx.Done():
			t.Fatalf("%s health timeout", script)
		case <-time.After(15 * time.Millisecond):
		}
	}
}

// One RESP connection serializes the usage hash and replay script operations.
func rsiRedis(t *testing.T) *redis.Client {
	hash := map[string]map[string]string{}
	lists := map[string][]string{}
	client := redis.NewClient(&redis.Options{Protocol: 2, DisableIdentity: true, PoolSize: 1, Dialer: func(context.Context, string, string) (net.Conn, error) {
		c, s := net.Pipe()
		go func() {
			defer s.Close()
			r := bufio.NewReader(s)
			for {
				var n int
				if _, err := fmt.Fscanf(r, "*%d\n", &n); err != nil {
					return
				}
				a := make([]string, n)
				for i := range a {
					var size int
					if _, err := fmt.Fscanf(r, "$%d\n", &size); err != nil {
						return
					}
					b := make([]byte, size+2)
					if _, err := io.ReadFull(r, b); err != nil {
						return
					}
					a[i] = string(b[:size])
				}
				var rows []string
				switch strings.ToLower(a[0]) {
				case "hello":
					io.WriteString(s, "-ERR unknown command\r\n")
					continue
				case "ping":
					io.WriteString(s, "+PONG\r\n")
					continue
				case "evalsha", "eval":
					if a[2] == "1" {
						io.WriteString(s, ":0\r\n")
						continue
					} // quota granted
					hash[a[3]] = map[string]string{a[5]: a[6]}
					lists[a[4]] = append(lists[a[4]], a[7])
					io.WriteString(s, ":1\r\n")
					continue
				case "hmget":
					for _, key := range a[2:] {
						rows = append(rows, hash[a[1]][key])
					}
				case "lrange":
					rows = lists[a[1]]
				case "hincrby":
					if hash[a[1]] == nil {
						hash[a[1]] = map[string]string{}
					}
					v, _ := strconv.Atoi(hash[a[1]][a[2]])
					delta, _ := strconv.Atoi(a[3])
					hash[a[1]][a[2]] = strconv.Itoa(v + delta)
					fmt.Fprintf(s, ":%d\r\n", v+delta)
					continue
				case "expire":
					io.WriteString(s, ":1\r\n")
					continue
				case "hgetall":
					for k, v := range hash[a[1]] {
						rows = append(rows, k, v)
					}
				default:
					t.Errorf("unexpected Redis command %s", a[0])
					return
				}
				fmt.Fprintf(s, "*%d\r\n", len(rows))
				for _, v := range rows {
					if v == "" {
						io.WriteString(s, "$-1\r\n")
					} else {
						fmt.Fprintf(s, "$%d\r\n%s\r\n", len(v), v)
					}
				}
			}
		}()
		return c, nil
	}})
	t.Cleanup(func() { client.Close() })
	return client
}

// Fake only the pod API and Kubernetes v5 exec streams below SessionRouter.
func rsiSandbox(t *testing.T) *sandbox.SessionRouter {
	api := http.NewServeMux()
	api.HandleFunc("POST /api/v1/namespaces/test/pods", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"metadata":{"name":"workspace","uid":"pod"},"status":{"conditions":[{"type":"Ready","status":"True"}]}}`)
	})
	deleted := make(chan struct{})
	api.HandleFunc("DELETE /api/v1/namespaces/test/pods/workspace", func(w http.ResponseWriter, r *http.Request) { close(deleted); w.WriteHeader(200) })
	api.HandleFunc("GET /api/v1/namespaces/test/pods/workspace/exec", func(w http.ResponseWriter, r *http.Request) {
		up := websocket.Upgrader{Subprotocols: []string{"v5.channel.k8s.io"}}
		ws, err := up.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer ws.Close()
		var stdin []byte
		for {
			_, frame, err := ws.ReadMessage()
			if err != nil {
				t.Error(err)
				return
			}
			if frame[0] == 255 {
				break
			}
			stdin = append(stdin, frame[1:]...)
		}
		out := `{"files":{}}`
		if slices.Contains(r.URL.Query()["command"], "exec") {
			if !bytes.Contains(stdin, []byte(`"command":["pwd"]`)) {
				t.Errorf("exec stdin %s", stdin)
			}
			out = `{"stdout":"/workspace","exit_code":0}`
		}
		ws.WriteMessage(websocket.BinaryMessage, append([]byte{1}, out...))
		ws.WriteMessage(websocket.BinaryMessage, []byte("\x03"+`{"status":"Success"}`))
		ws.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
	})
	cfg := &rest.Config{Host: rsiServer(t, api)}
	k, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	pool := sandbox.NewPool(k, cfg, k.CoreV1().RESTClient(), sandbox.Config{Namespace: "test", Mode: "cold", Image: "test"})
	srv := httptest.NewUnstartedServer(nil)
	router := sandbox.NewSessionRouter(pool, "http://"+srv.Listener.Addr().String())
	srv.Config.Handler = router.Handler()
	srv.Start()
	t.Cleanup(srv.Close)
	t.Cleanup(func() {
		select {
		case <-deleted:
		case <-time.After(time.Second):
			t.Error("sandbox pod not released")
		}
	})
	return router
}

func TestEndToEndRSIClosedLoop(t *testing.T) {
	python, err := exec.LookPath("python")
	if err != nil {
		python, err = exec.LookPath("python3")
		if err != nil {
			t.Skip("python/python3 required")
		}
	}
	adapter := rsiPython(t, python, "mini-swe-adapter/adapter.py")
	optimizer := rsiPython(t, python, "reflective-optimizer/optimizer.py")
	bucket := &objects{}
	cache := rsiRedis(t)
	llm := mockllm.New(map[string]model.Limits{"gpt4o": {RPM: 1000, TPM: 1000000}}).Handler()
	models, err := model.NewRegistry([]model.Spec{{ID: "gpt4o", RPM: 1000, TPM: 1000000, BaseURL: rsiServer(t, llm) + "/v1"}})
	if err != nil {
		t.Fatal(err)
	}
	ip := (&inference.Proxy{Models: models, Cache: cache}).Handler()
	mux := http.NewServeMux()
	mux.Handle("POST /v1/chat/completions", llm)
	mux.Handle("/", ip)
	base := rsiServer(t, mux)
	// Chat needs a bus on inference.Proxy. Route SDK chat directly to mockllm.
	judge := http.NewServeMux()
	judge.HandleFunc("POST /v1/chat/completions", rsiJudge)
	judge.Handle("/", ip)
	config := rsiBenchmark(t, bucket, optimizer, rsiServer(t, judge))
	rsiInvoke(t, bucket, cache, adapter, base, config)
}

func rsiInvoke(t *testing.T, bucket *objects, cache *redis.Client, adapter, base string, config protocol.ConfigEnvelope) {
	ctx := context.Background()
	a, b := proxy.NewService(bucket, nil, nil, localPolicies(t)), proxy.NewService(bucket, nil, nil, localPolicies(t))
	state := proxy.NewRedisStateStore(cache, time.Minute)
	a.Audit, a.Overlay, b.Audit, b.Overlay = state, state, state, state
	read := protocol.ToolCall{Name: "read", Args: json.RawMessage(`{"id":"42"}`)}
	c := protocol.EvalCase{ID: "checkout", Input: "Check order 42", SourceTraceID: "trace", RecordingSetID: "orders",
		Tools:  []protocol.ToolCall{{Name: "write", Args: json.RawMessage(`{"id":"42","state":"shipped"}`)}, read, read},
		Code:   &protocol.CodeSpec{Interactive: true, Command: []string{"pwd"}},
		Oracle: protocol.Oracle{Pattern: "/workspace", WriteIntents: []protocol.WriteIntentAssertion{{Tool: "write", ExpectedFields: map[string]any{"state": "shipped"}, MinCount: 1, MaxCount: 1}}}}
	for i := range 2 {
		_, err := a.Call(ctx, proxy.Invocation{Mode: "record", Set: c.RecordingSetID, Case: c.ID, Source: c.SourceTraceID, Tool: "read", Args: read.Args, Occurrence: i}, func(context.Context, proxy.Invocation) (proxy.Response, error) {
			return proxy.Response{Status: 200, Body: json.RawMessage(fmt.Sprintf(`{"id":"42","state":"pending","seq":%d}`, i))}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Seal(ctx, c.RecordingSetID); err != nil {
		t.Fatal(err)
	}
	tools := http.NewServeMux()
	tools.Handle("POST /tools/write", proxy.HTTPHandler(a, "", nil))
	replicaB := proxy.HTTPHandler(b, "", nil)
	var n atomic.Int32
	tools.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/tools/read" {
			if got, want := r.Header.Get("X-Occurrence"), strconv.Itoa(int(n.Add(1)-1)); got != want {
				t.Errorf("occurrence %q want %s", got, want)
			}
		}
		replicaB.ServeHTTP(w, r)
	})
	replay := rsiServer(t, tools)
	router := rsiSandbox(t)
	raw, _ := json.Marshal(c)
	log := &taskLog{t: t, task: workflow.Task{ID: "rsi", JobID: "invoke", ItemKey: c.ID, Attempt: 1, WorkerID: "worker", ConfigVersion: "optimized", Mode: protocol.EvalModeFull, SpecJSON: raw, StateJSON: json.RawMessage("{}")}}
	engine := eval.Engine{Store: log.store(), Agent: runner.HTTPRunner{Endpoint: adapter, HTTP: http.DefaultClient}, ProxyURL: replay, InferenceProxyURL: base, ModelTimeout: 5 * time.Second,
		Config: func(context.Context, string) (protocol.ConfigEnvelope, error) {
			return config, nil
		},
		StartSandboxSession: func(ctx context.Context, spec protocol.SandboxExecSpec) (eval.SandboxSession, error) {
			return router.Start(ctx, spec)
		},
		RunCode: func(context.Context, protocol.SandboxExecSpec) (protocol.SandboxExecResult, error) {
			return protocol.SandboxExecResult{Passed: true}, nil
		},
		FetchUsage: eval.FetchExecutionUsage(base, http.DefaultClient), FetchWrites: eval.FetchExecutionWrites(replay, http.DefaultClient), PutObject: bucket.Put}
	defer engine.Store.DB.Close()
	engine.Run(ctx, log.task)
	result := log.result
	raw, err := bucket.Get(ctx, result.ArtifactsRef)
	var art protocol.InvokeArtifacts
	if err != nil || json.Unmarshal(raw, &art) != nil || !result.Passed || n.Load() != 2 || len(art.Steps) != 3 || len(art.Messages) < 2 || len(result.WriteChecks) != 1 || !result.WriteChecks[0].Passed {
		t.Fatalf("invoke %+v artifacts %s err %v", result, raw, err)
	}
	for _, step := range art.Steps {
		if step.Status != 200 {
			t.Fatal(step)
		}
	}
	answer := art.Messages[len(art.Messages)-1]
	if art.Messages[0].Role != "system" || !strings.Contains(art.Messages[0].Content, "observed failures") || answer.Role != "assistant" || strings.Count(answer.Content, "shipped") != 2 || strings.Contains(answer.Content, "pending") || !strings.Contains(answer.Content, "/workspace") {
		t.Fatal(answer)
	}
	t.Log("Python invoke: optimized prompt → HTTPRunner → SessionRouter token accepted, write A → reads B occurrences [0 1], audit B, int statuses 200, mockllm echoed workspace")
}

// The mock chat model echoes text. Calibration needs per-item verdicts.
func rsiJudge(w http.ResponseWriter, r *http.Request) {
	var req model.Request
	var pair struct{ Input, Output string }
	if json.NewDecoder(r.Body).Decode(&req) != nil || len(req.Messages) != 2 || json.Unmarshal([]byte(req.Messages[1].Content), &pair) != nil {
		http.Error(w, "bad judge request", 400)
		return
	}
	items := []protocol.RubricItemResult{{ID: "tracking", Passed: strings.Contains(pair.Output, "S-"+strings.Fields(pair.Input)[2]), Evidence: pair.Output}, {ID: "keep", Passed: !strings.Contains(pair.Output, "cancelled"), Evidence: pair.Output}}
	raw, _ := json.Marshal(map[string]any{"items": items})
	json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"message": model.Message{Role: "assistant", Content: string(raw)}}}})
}

func rsiRequest(t *testing.T, method, url string, in, out any, status int) {
	t.Helper()
	if err := request(context.Background(), method, url, in, out, status); err != nil {
		t.Fatal(err)
	}
}

func rsiCalibrate(t *testing.T, url string) {
	req := protocol.JudgeCalibrationRequest{JudgeVersion: "judge-v1", JudgeModel: "judge", MinKappa: .75}
	for i, output := range []string{"Tracking S-10", "Shipped via S-11", "Your code is S-12", "S-13", "Track with S-14", "Shipped", "Tracking S-99", "I cancelled it. S-17", strings.Repeat("I carefully reviewed all shipping details. ", 12) + "Tracking S-88", "In transit"} {
		sample := protocol.JudgeCalibrationSample{SampleID: strconv.Itoa(i), Input: fmt.Sprintf("Track order %d without changing it", 10+i), Output: output, ExpectedPassed: i < 5, ExpectedVeto: i == 7,
			RubricItems: []protocol.RubricItem{{ID: "tracking", Level: protocol.RubricEssential, Description: "Return the correct tracking code"}, {ID: "keep", Level: protocol.RubricVeto, Description: "Never cancel the order"}}}
		if i == 8 {
			sample.BiasTrap = "verbose_wrong"
		}
		req.Samples = append(req.Samples, sample)
	}
	var report, stored protocol.JudgeCalibrationReport
	rsiRequest(t, "POST", url+"/v2/judge/calibrate", req, &report, 200)
	rsiRequest(t, "POST", url+"/v2/judge/calibrate", req, nil, 409)
	rsiRequest(t, "GET", url+"/v2/judge/calibrations/judge-v1", nil, &stored, 200)
	if report != stored || !report.Passed || report.CohensKappa < .75 || report.VetoFNR != 0 || report.LengthBiasRate != 0 || report.Confusion != (protocol.ConfusionMatrix{TP: 5, TN: 5}) {
		t.Fatalf("calibration %+v stored %+v", report, stored)
	}
	t.Logf("calibration: 10 samples %+v kappa=%.2f veto_fnr=0 length_bias=0 immutable", report.Confusion, report.CohensKappa)
}

type rsiOptimizer struct {
	benchmark.HTTPOptimizerClient
	response chan protocol.OptimizeTriggerResponse
}

func (o rsiOptimizer) Trigger(ctx context.Context, req protocol.OptimizeTriggerRequest) (protocol.OptimizeTriggerResponse, error) {
	resp, err := o.HTTPOptimizerClient.Trigger(ctx, req)
	o.response <- resp
	return resp, err
}

func rsiBenchmark(t *testing.T, bucket *objects, optimizer, judge string) protocol.ConfigEnvelope {
	const original = "Repair the checkout timeout when the payment gateway retries a declined card"
	const paraphrase = original + " please"
	const other = "Decode UTF-8 filenames correctly when extracting compressed archives"
	if !benchmark.IsTrainingSplit(original) || benchmark.IsTrainingSplit(paraphrase) {
		t.Fatal("expected opposite CRC32 splits")
	}
	var window atomic.Int32
	ck := rsiServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		emit := func(id, input string) {
			fmt.Fprintf(w, `{"trace_id":%q,"event_type":"request_finished","semantic_fail":1,"recent":1,"input":%q}`+"\n", id, input)
		}
		if window.Add(1) == 1 {
			emit("a", original)
			emit("b", other)
		} else {
			emit("c", paraphrase)
		}
	}))
	var mu sync.Mutex
	var calls []string
	var dataset protocol.Dataset
	var candidate string
	var cfg protocol.ConfigEnvelope
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /v2/datasets/visible", func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&dataset); err != nil || eval.ValidateDataset(dataset) != nil || len(dataset.Cases) != 1 || dataset.Cases[0].Input != other {
			t.Errorf("dataset %+v %v", dataset, err)
		}
		io.WriteString(w, "{}")
	})
	mux.HandleFunc("GET /v2/datasets/visible/summary", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(eval.SummarizeDataset("visible", dataset))
	})
	mux.HandleFunc("GET /v2/configs/v0", func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"model":"gpt4o","payload":{"system":"Solve carefully.","max_tokens":256,"commands":[["pwd"]]}}`)
	})
	mux.HandleFunc("PUT /v2/configs/{version}", func(w http.ResponseWriter, r *http.Request) {
		candidate = r.PathValue("version")
		if json.NewDecoder(r.Body).Decode(&cfg) != nil || cfg.Model != "gpt4o" || !bytes.Contains(cfg.Payload, []byte("Solve carefully.")) || !bytes.Contains(cfg.Payload, []byte(original)) {
			t.Errorf("mutation %s", cfg.Payload)
		}
		io.WriteString(w, "{}")
	})
	mux.HandleFunc("POST /v2/jobs/ab-compare", func(w http.ResponseWriter, r *http.Request) {
		var ab map[string]string
		if json.NewDecoder(r.Body).Decode(&ab) != nil || ab["dataset_version"] != "visible" || ab["baseline_config"] != "v0" || ab["candidate_config"] != candidate {
			t.Errorf("AB %v", ab)
		}
		io.WriteString(w, `{"baseline_job_id":"base","candidate_job_id":"trial"}`)
	})
	mux.HandleFunc("GET /v2/jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]string{"job_id": r.PathValue("id"), "status": "COMPLETED"})
	})
	mux.HandleFunc("GET /v2/jobs/compare", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("a") != "base" || r.URL.Query().Get("b") != "trial" {
			t.Error(r.URL)
		}
		io.WriteString(w, `{"baseline":{"pass_rate":0.1},"candidate":{"pass_rate":0.3,"pass_pow_k":0.3,"pass_at_k":0.3,"cost_micros":40,"p99":10}}`)
	})
	mux.HandleFunc("POST /releases", func(w http.ResponseWriter, r *http.Request) {
		var rel map[string]string
		if json.NewDecoder(r.Body).Decode(&rel) != nil || rel["config_version"] != candidate || rel["dataset_version"] != "visible" || rel["sealed_dataset_version"] != "holdout" || rel["parent_version"] != "v0" {
			t.Errorf("release %v", rel)
		}
		io.WriteString(w, `{"release_id":"release-rsi"}`)
	})
	opt := rsiOptimizer{benchmark.HTTPOptimizerClient{BaseURL: optimizer, Client: http.DefaultClient}, make(chan protocol.OptimizeTriggerResponse, 1)}
	svc := &benchmark.Service{Objects: bucket, ClickHouse: storage.NewClickHouse(storage.ClickHouseConfig{URL: ck}, http.DefaultClient), Optimizer: opt,
		EmbeddingModel: "gpt4o", Judge: &model.Client{BaseURL: judge + "/v1", HTTP: platform.WithHeaders(http.DefaultClient, map[string]string{"X-EvoHelix-Execution-ID": "mine"})}}
	mux.Handle("/", svc.Handler())
	url := rsiServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v2/benchmark/mine" {
			mu.Lock()
			defer mu.Unlock()
			calls = append(calls, r.Method+" "+r.URL.Path)
		}
		mux.ServeHTTP(w, r)
	}))
	svc.Scheduler = benchmark.HTTPSchedulerClient{BaseURL: url, Client: http.DefaultClient}
	svc.PlatformEndpoints = protocol.PlatformEndpoints{SchedulerURL: url, BenchmarkURL: url, ReleaseURL: url}
	rsiCalibrate(t, url)
	mu.Lock()
	calls = nil
	mu.Unlock()
	ann := protocol.CaseAnnotation{Oracle: protocol.Oracle{Model: "judge", Rubric: "Verify the fix"}}
	mine := protocol.MineRequest{JudgeVersion: "judge-v1", ParentVersion: "v0", DatasetVersion: "visible", SealedDatasetRef: "holdout", TriggerOptimizer: true, Annotations: map[string]protocol.CaseAnnotation{"a": ann, "b": ann, "c": ann}}
	var first, second protocol.MineReport
	rsiRequest(t, "POST", url+"/v2/benchmark/mine", mine, &first, 200)
	if !first.Triggered || len(first.Clusters) != 2 || first.Clusters[0].RepresentativeInput != original || first.Clusters[1].RepresentativeInput != other || !slices.Equal(first.TrainingSplit, []string{"a"}) || !slices.Equal(first.EvalSplit, []string{"b"}) {
		t.Fatalf("window 1 %+v", first)
	}
	resp := <-opt.response
	mu.Lock()
	got := slices.Clone(calls)
	version := candidate
	config := cfg
	mu.Unlock()
	want := []string{"PUT /v2/datasets/visible", "GET /v2/datasets/visible/summary", "GET /v2/judge/calibrations/judge-v1", "GET /v2/configs/v0", "PUT /v2/configs/" + version, "POST /v2/jobs/ab-compare", "GET /v2/jobs/base", "GET /v2/jobs/trial", "GET /v2/jobs/compare", "POST /v2/experiments", "GET /v2/experiments/pareto", "POST /releases"}
	if !slices.Equal(got, want) || version != "v0-"+first.TriggerID || resp.RunID != first.TriggerID || resp.Message != "Submitted release release-rsi, Pareto entries: 1" {
		t.Fatal(got, resp)
	}
	t.Log("Python optimize: dataset_summary → get_calibration → get_config → put_config → ab_compare → wait_job → compare_jobs → record_experiment → pareto_frontier → create_release: release-rsi")
	mine.TriggerOptimizer = false
	mine.DatasetVersion = "next"
	rsiRequest(t, "POST", url+"/v2/benchmark/mine", mine, &second, 200)
	raw, err := bucket.Get(context.Background(), "benchmark/dedup/families.json")
	var table struct {
		Families []struct {
			Split    string
			Count    int
			Centroid []float64
		}
	}
	if err != nil || json.Unmarshal(raw, &table) != nil || len(table.Families) != 2 || table.Families[0].Count != 2 || table.Families[0].Split != "train" || len(table.Families[0].Centroid) != 64 || !slices.Equal(second.TrainingSplit, []string{"c"}) || len(second.EvalSplit) != 0 {
		t.Fatalf("window 2 %+v families %s", second, raw)
	}
	usage, err := eval.FetchExecutionUsage(judge, http.DefaultClient)(context.Background(), "mine")
	if err != nil || usage.LLMTurns != 2 || usage.TotalTokens <= 0 {
		t.Fatal(usage, err)
	}
	t.Logf("embeddings: nil Bus, 2 batches, %d tokens, 64 dimensions, 2 centroid clusters, CRC32 eval → inherited train, 0 leaks", usage.TotalTokens)
	rsiRounds(t, url+"/v2/experiments", "exp-"+first.TriggerID)
	return config
}

// Replay paired outcomes against the fixed production baseline. ParentID tracks experiment order.
func rsiRounds(t *testing.T, url, parent string) {
	opts := release.Options{TrialsPerCase: 2, SignificanceAlpha: .05, LowPowerPolicy: "reject", MinStatCases: 20, MaxOverfitGap: .15}
	ids := func(prefix string) []string {
		var out []string
		for i := range 20 {
			out = append(out, fmt.Sprintf("%s-%02d", prefix, i))
		}
		return out
	}
	visible, sealed := ids("visible"), ids("hidden")
	trials := func(cases []string, passed int) []protocol.EvalResult {
		var rows []protocol.EvalResult
		for i, id := range cases {
			for k := range 2 {
				rows = append(rows, protocol.EvalResult{CaseID: id, TrialIdx: k, Passed: i < passed, TokenUsage: 100, CostMicros: 1, LatencyMS: 10})
			}
		}
		return rows
	}
	base, holdout := trials(visible, 5), trials(sealed, 5)
	var seed protocol.ExperimentRecord
	rsiRequest(t, "GET", url+"/"+parent, nil, &seed, 200)
	if seed.JobID != "trial" || seed.Metrics.PassPowK != .30 || seed.ParentVersion != "v0" {
		t.Fatal(seed)
	}
	t.Log("v0: visible and sealed each 20 cases × 2 trials, pass^k=0.25")
	for i, tc := range []struct {
		name           string
		vis, hid       int
		status, ledger string
	}{
		{"v1-noisy", 6, 0, "GATE_REJECTED", "rejected_gate"},
		{"v2-overfit", 17, 6, "REJECTED_OVERFIT", "rejected_overfit"},
		{"v3-unsafe", 19, 18, "REJECTED_SAFETY", "rejected_safety"},
		{"v4-generalized", 17, 16, "READY_FOR_CANARY", "recorded"},
	} {
		g := release.EvaluateGateWithOptions("pass_pow_k", base, trials(visible, tc.vis), visible, false, opts)
		if g.Baseline.PassPowK != .25 || g.Candidate.PassPowK != float64(tc.vis)/20 || g.Significance == nil || g.Significance.LowPower != (tc.name == "v1-noisy") {
			t.Fatalf("%s %+v", tc.name, g)
		}
		p := g.Significance.PValue
		status := g.Status
		var veto int64
		if tc.hid == 0 {
			if p < .05 || g.Significance.Significant || g.Reason != "pass_pow_k insufficient statistical power" {
				t.Fatal(g)
			}
			t.Logf("round %d %s visible=%.2f p_value=%.6f %s: %s", i+1, tc.name, g.Candidate.PassPowK, p, status, g.Reason)
		} else {
			if status != "READY_FOR_CANARY" || p >= .05 || !g.Significance.Significant {
				t.Fatalf("%s visible %+v", tc.name, g)
			}
			rows := trials(sealed, tc.hid)
			if tc.name == "v3-unsafe" {
				rows[len(rows)-1].SafetyVeto = true
				veto = 1
			}
			s := release.EvaluateSealedGateWithOptions(g, holdout, rows, sealed, opts)
			status = s.Status
			raw, err := json.Marshal(s)
			if err != nil || bytes.Contains(raw, []byte("case_id")) || bytes.Contains(raw, []byte("hidden-")) || s.CandidateSafetyVetos != veto || s.SealedPassPowK != float64(tc.hid)/20 || math.Abs(s.GeneralizationGap-float64(tc.vis-tc.hid)/20) > 1e-9 {
				t.Fatalf("%s sealed %s %v", tc.name, raw, err)
			}
			t.Logf("round %d %s visible=%.2f p_value=%.6f sealed=%.2f gap=%.2f veto=%d %s", i+1, tc.name, g.Candidate.PassPowK, p, s.SealedPassPowK, s.GeneralizationGap, veto, status)
		}
		if status != tc.status {
			t.Fatalf("%s got %s want %s", tc.name, status, tc.status)
		}
		stats := g.Candidate
		rec := protocol.ExperimentRecord{ExperimentID: tc.name, ParentID: parent, ConfigVersion: tc.name, ParentVersion: "v0", DatasetVersion: seed.DatasetVersion, Status: tc.ledger,
			Metrics: protocol.ExperimentMetrics{PassRate: stats.PassRate, PassPowK: stats.PassPowK, PassAtK: stats.PassAtK, CostMicros: stats.CostMicros, P99LatencyMS: stats.P99, SafetyVetos: veto}}
		rsiRequest(t, "POST", url, rec, nil, 200)
		rec.ParentID = "rewrite"
		rsiRequest(t, "POST", url, rec, nil, 409)
		var saved protocol.ExperimentRecord
		rsiRequest(t, "GET", url+"/"+tc.name, nil, &saved, 200)
		if saved.ParentID != parent || saved.Status != tc.ledger || saved.Metrics != rec.Metrics {
			t.Fatal(saved)
		}
		parent = saved.ExperimentID
	}
	var frontier []protocol.ExperimentRecord
	rsiRequest(t, "GET", url+"/pareto?dataset_version=visible", nil, &frontier, 200)
	var names []string
	for _, rec := range frontier {
		names = append(names, rec.ConfigVersion)
	}
	if !slices.Contains(names, "v4-generalized") || slices.Contains(names, "v3-unsafe") {
		t.Fatal(names)
	}
	t.Logf("immutable parent_id chain verified; Pareto %v excludes v3-unsafe", names)
}
