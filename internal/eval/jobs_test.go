package eval

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/configcenter"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/jackc/pgx/v5/pgproto3"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestValidateDataset(t *testing.T) {
	valid := protocol.EvalCase{ID: "a", Input: "hi", Oracle: protocol.Oracle{Expected: "hello"}}
	rubric := func(threshold float64) protocol.EvalCase {
		return protocol.EvalCase{ID: "a", Input: "hi", Oracle: protocol.Oracle{Rubric: "grade", Threshold: &threshold}}
	}
	tools := []protocol.ToolCall{{Name: "read"}}
	for _, tc := range []struct {
		name   string
		cases  []protocol.EvalCase
		reason string
	}{
		{"empty", nil, "no cases"},
		{"duplicate", []protocol.EvalCase{valid, valid}, "duplicate case_id"},
		{"missing input", []protocol.EvalCase{{ID: "a", Oracle: valid.Oracle}}, "input or input_ref"},
		{"object input", []protocol.EvalCase{{ID: "a", InputRef: "traces/key", Oracle: valid.Oracle}}, ""},
		{"missing recording", []protocol.EvalCase{{ID: "a", Input: "hi", Tools: tools, Oracle: valid.Oracle}}, "recording_set_id"},
		{"recorded tools", []protocol.EvalCase{{ID: "a", Input: "hi", Tools: tools, RecordingSetID: "set", Oracle: valid.Oracle}}, ""},
		{"no oracle or code", []protocol.EvalCase{{ID: "a", Input: "hi"}}, "scoring oracle or code"},
		{"negative threshold", []protocol.EvalCase{rubric(-0.1)}, "threshold"},
		{"above one", []protocol.EvalCase{rubric(1.1)}, "threshold"},
		{"zero threshold", []protocol.EvalCase{rubric(0)}, ""},
		{"bad pattern", []protocol.EvalCase{{ID: "a", Input: "hi", Oracle: protocol.Oracle{Pattern: "["}}}, "pattern"},
		{"bad schema", []protocol.EvalCase{{ID: "a", Input: "hi", Oracle: protocol.Oracle{Schema: json.RawMessage(`{"type":"wrong"}`)}}}, "schema"},
		{"no command", []protocol.EvalCase{{ID: "a", Input: "hi", Code: &protocol.CodeSpec{}}}, "command"},
		{"code only", []protocol.EvalCase{{ID: "a", Input: "hi", Code: &protocol.CodeSpec{Command: []string{"run"}}}}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateDataset(protocol.Dataset{Cases: tc.cases})
			if tc.reason == "" && err != nil || tc.reason != "" && (err == nil || !strings.Contains(err.Error(), tc.reason)) {
				t.Fatalf("ValidateDataset = %v, expected reason %q", err, tc.reason)
			}
		})
	}
}

func TestRejectInvalidDatasetVersion(t *testing.T) {
	h := (Jobs{Objects: datasetObjects(t)}).Handler()
	for _, tc := range []struct{ method, path, body string }{
		{"PUT", "/datasets/a%2Fb", `{"cases":[{"case_id":"a","input":"hi","oracle":{"expected":"yes"}}]}`},
		{"POST", "/jobs", `{"dataset_version":"../experiments/evil"}`},
		{"GET", "/datasets/a%20b", ""},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
		if w.Code != 400 {
			t.Errorf("%s %s: %d", tc.method, tc.path, w.Code)
		}
	}
}

func TestDatasetOraclesAndKeys(t *testing.T) {
	visible, err := DatasetKey("v")
	sealed, sealedErr := SealedDatasetKey("v")
	if err != nil || sealedErr != nil || visible != "datasets/visible/v.json" || sealed != "datasets/sealed/v.json" {
		t.Fatal("dataset prefixes")
	}
	item := protocol.RubricItem{ID: "a", Level: "veto"}
	for _, tc := range []struct {
		oracle protocol.Oracle
		valid  bool
	}{
		{protocol.Oracle{RubricItems: []protocol.RubricItem{item}}, true},
		{protocol.Oracle{WriteIntents: []protocol.WriteIntentAssertion{{Tool: "write"}}}, true},
		{protocol.Oracle{RubricItems: []protocol.RubricItem{item, item}}, false},
		{protocol.Oracle{RubricItems: []protocol.RubricItem{{ID: "a", Level: "wrong"}}}, false},
	} {
		err := ValidateDataset(protocol.Dataset{Cases: []protocol.EvalCase{{ID: "c", Input: "question", Oracle: tc.oracle}}})
		if (err == nil) != tc.valid {
			t.Errorf("oracle %+v: %v", tc.oracle, err)
		}
	}
}

func TestShouldEarlyAbort(t *testing.T) {
	policy := protocol.EarlyAbortPolicy{MinCompleted: 4, MinPassRate: .5, MaxSafetyVetos: 2}
	for _, tc := range []struct {
		completed, passed, vetos int
		want                     bool
	}{
		{0, 0, 0, false}, {3, 0, 1, false}, {4, 2, 0, false}, {4, 1, 0, true}, {2, 2, 2, true},
	} {
		if got := ShouldEarlyAbort(policy, tc.completed, tc.passed, tc.vetos); got != tc.want {
			t.Errorf("%+v: got %t", tc, got)
		}
	}
	if ShouldEarlyAbort(protocol.EarlyAbortPolicy{}, 10, 0, 1) {
		t.Fatal("empty policy triggered")
	}
}

func TestReconcileContinuesAfterJobErrors(t *testing.T) {
	updated := make(chan string, 3)
	store := evalStore(t, func(q string, b *pgproto3.Backend) {
		q = strings.Join(strings.Fields(q), " ")
		switch {
		case strings.HasPrefix(q, "SELECT job_id, dataset_version"):
			sendEvalRows(b, []uint32{25, 25, 20, 16}, []string{"bad", "broken", "1", "f"}, []string{"expand", "v", "1", "f"})
		case strings.Contains(q, "early_abort"):
			const policy = `{"max_safety_vetos":1}`
			sendEvalRows(b, []uint32{25, 3802, 20, 20, 20}, []string{"bad", policy, "1", "0", "1"}, []string{"reap", policy, "1", "0", "1"})
		case strings.Contains(q, "NOT EXISTS"):
			sendEvalRows(b, []uint32{25, 20, 20}, []string{"bad", "1", "0"}, []string{"finish", "1", "0"})
		case strings.Contains(q, "'bad'"):
			b.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "XX000", Message: "broken job"})
		case strings.HasPrefix(q, "SELECT to_jsonb(r)"):
			sendEvalRows(b, []uint32{3802})
		default:
			if strings.HasPrefix(q, "UPDATE") {
				updated <- q
			}
			b.Send(&pgproto3.CommandComplete{CommandTag: []byte(strings.ToUpper(strings.Fields(q)[0]))})
		}
	})
	err := (Jobs{Store: store, Objects: datasetObjects(t)}).ReconcileJobs(context.Background())
	if err == nil || strings.Count(err.Error(), "broken job") != 2 || !strings.Contains(err.Error(), "invalid character") {
		t.Fatalf("joined job errors: %v", err)
	}
	for _, id := range []string{"expand", "reap", "finish"} {
		if len(updated) == 0 || !strings.Contains(<-updated, "'"+id+"'") {
			t.Fatalf("missing update for %s", id)
		}
	}
}

func TestReconcileJobs(t *testing.T) {
	updates := make(chan string, 3)
	store := evalStore(t, func(q string, b *pgproto3.Backend) {
		q = strings.Join(strings.Fields(q), " ")
		switch {
		case strings.HasPrefix(q, "SELECT job_id, dataset_version"):
			sendEvalRows(b, []uint32{25, 25, 20, 16})
		case strings.Contains(q, "early_abort"):
			sendEvalRows(b, []uint32{25, 3802, 20, 20, 20}, []string{"partial", `{"min_completed":2,"min_pass_rate":0.7}`, "2", "1", "1"})
		case strings.Contains(q, "NOT EXISTS"):
			if !strings.Contains(q, "'PENDING', 'RUNNING', 'WAITING_LLM'") || !strings.Contains(q, "'ABORTED'") {
				t.Errorf("active tasks: %s", q)
			}
			sendEvalRows(b, []uint32{25, 20, 20}, []string{"partial", "2", "4"}, []string{"done", "2", "0"})
		case strings.HasPrefix(q, "SELECT to_jsonb(r)"):
			sendEvalRows(b, []uint32{3802}, []string{`{"case_id":"c","passed":true,"cost_micros":5}`},
				[]string{`{"case_id":"c","trial_idx":1,"safety_veto":true,"cost_micros":9}`})
		case strings.HasPrefix(q, "UPDATE"):
			updates <- q
			b.Send(&pgproto3.CommandComplete{CommandTag: []byte("UPDATE 1")})
		default:
			t.Errorf("unexpected query: %s", q)
			b.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 0")})
		}
	})
	if err := (Jobs{Store: store}).ReconcileJobs(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(updates) != 3 {
		t.Fatalf("updates: %d", len(updates))
	}
	for _, wants := range [][]string{
		{"UPDATE eval_tasks", "'partial'", "status = 'PENDING'"},
		{"'partial'", "'ABORTED'", `"aborted_tasks":4`, `"trials_per_case":2`, `"pass_at_k":1`, `"pass_pow_k":0`, `"total_cost_micros":14`, `"safety_vetos":1`},
		{"'done'", "'COMPLETED'", `"aborted_tasks":0`, `"pass_rate":0.5`},
	} {
		q := <-updates
		for _, want := range wants {
			if !strings.Contains(q, want) {
				t.Errorf("missing %q in %s", want, q)
			}
		}
	}
}

func TestExpandTrials(t *testing.T) {
	inserts := make(chan string, 4)
	store := evalStore(t, func(q string, b *pgproto3.Backend) {
		if strings.HasPrefix(q, "SELECT job_id, dataset_version") {
			sendEvalRows(b, []uint32{25, 25, 20, 16}, []string{"base", "v", "2", "f"}, []string{"hidden", "v", "2", "t"})
			return
		}
		for _, stmt := range strings.Split(q, ";") {
			if strings.TrimSpace(stmt) == "" {
				continue
			}
			if strings.Contains(stmt, "INSERT INTO eval_tasks") {
				inserts <- strings.Join(strings.Fields(stmt), " ")
			}
			b.Send(&pgproto3.CommandComplete{CommandTag: []byte(strings.ToUpper(strings.Fields(stmt)[0]))})
		}
	})
	j := Jobs{Store: store, Objects: datasetObjects(t)}
	if err := j.expandPending(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(inserts) != 4 {
		t.Fatalf("inserts=%d", len(inserts))
	}
	for _, id := range []string{"open", "secret"} {
		for _, idx := range []string{"'0'", "'1'"} {
			q := <-inserts
			if !strings.Contains(q, id) || !strings.Contains(q, idx) || !strings.Contains(q, "ON CONFLICT (job_id, case_id, trial_idx) DO NOTHING") {
				t.Errorf("%s/%s: %s", id, idx, q)
			}
		}
	}
}

func TestJobHTTPStatus(t *testing.T) {
	store := evalStore(t, func(_ string, b *pgproto3.Backend) {
		b.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "XX000", Message: "database unavailable"})
	})
	h := (Jobs{Store: store}).Handler()
	for _, tc := range []struct {
		method, path, body string
		want               int
	}{
		{"GET", "/jobs/broken", "", 500}, {"POST", "/jobs/ab-compare", "{", 400},
		{"POST", "/v2/jobs/ab-compare", "{", 400}, {"PUT", "/configs/test", "{}", 400},
		{"POST", "/jobs", strings.Repeat(" ", (4<<20)+1), 413},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
		if w.Code != tc.want {
			t.Errorf("%s: %d want %d", tc.path, w.Code, tc.want)
		}
	}
}

func TestJobReadsAndCompare(t *testing.T) {
	store := evalStore(t, func(q string, b *pgproto3.Backend) {
		switch {
		case strings.HasPrefix(q, "SELECT is_sealed"):
			if strings.Contains(q, "'missing'") {
				sendEvalRows(b, []uint32{16, 20})
				return
			}
			sealed := "f"
			if strings.Contains(q, "'secret'") {
				sealed = "t"
			}
			sendEvalRows(b, []uint32{16, 20}, []string{sealed, "1"})
		case strings.Contains(q, "'secret'"):
			t.Errorf("read sealed results: %s", q)
			b.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 0")})
		case strings.Contains(q, "to_jsonb(j)"):
			if !strings.Contains(q, "USING (job_id, case_id, trial_idx)") || !strings.Contains(q, "ORDER BY r.case_id, r.trial_idx") || !strings.Contains(q, "t.step_context_json->'code_result'") {
				t.Errorf("job join: %s", q)
			}
			sendEvalRows(b, []uint32{3802}, []string{`{"job_id":"base"}`})
		case strings.HasPrefix(q, "SELECT to_jsonb(r)"):
			result := `{"case_id":"c","passed":false}`
			if strings.Contains(q, "'cand'") {
				result = `{"case_id":"c","passed":true}`
			}
			sendEvalRows(b, []uint32{3802}, []string{result})
		default:
			t.Errorf("unexpected query: %s", q)
			b.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 0")})
		}
	})
	h := Jobs{Store: store}.Handler()
	for _, path := range []string{"/jobs/secret", "/v2/jobs/secret", "/jobs/secret/artifacts?case_id=c", "/v2/jobs/secret/artifacts", "/v2/jobs/compare?a=base&b=secret", "/v2/jobs/compare?a=secret&b=cand", "/v2/jobs/compare?a=missing&b=secret"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != 403 {
			t.Errorf("%s: %d %s", path, w.Code, w.Body)
		}
	}
	for _, path := range []string{"/jobs/base", "/v2/jobs/base", "/jobs/compare?a=base&b=cand", "/v2/jobs/compare?a=base&b=cand"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != 200 || !strings.Contains(w.Body.String(), "base") {
			t.Errorf("%s: %d %s", path, w.Code, w.Body)
		}
		if strings.Contains(path, "compare") {
			var comparison protocol.RunComparison
			if err := json.Unmarshal(w.Body.Bytes(), &comparison); err != nil || comparison.Wins != 1 || comparison.PassPowKDelta != 1 {
				t.Fatalf("compare: %s %v", w.Body, err)
			}
		}
	}
}

type configKV struct{ clientv3.KV }

func (configKV) Get(_ context.Context, key string, _ ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	return &clientv3.GetResponse{Kvs: []*mvccpb.KeyValue{{Key: []byte(key), Value: []byte(`{"model":"test","payload":{}}`)}}}, nil
}

func datasetObjects(t *testing.T) *storage.Objects {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Query().Has("location"):
			io.WriteString(w, `<LocationConstraint>us-east-1</LocationConstraint>`)
		case r.URL.Query().Has("list-type"):
			if r.URL.Query().Get("prefix") != "datasets/visible/" {
				t.Errorf("unexpected prefix: %s", r.URL)
			}
			io.WriteString(w, `<ListBucketResult><Contents><Key>datasets/visible/z.json</Key></Contents>
				<Contents><Key>datasets/visible/note</Key></Contents>
				<Contents><Key>datasets/visible/a.json</Key></Contents></ListBucketResult>`)
		case r.URL.Path == "/datasets/artifacts/result.json":
			w.Header().Set("Last-Modified", "Mon, 14 Dec 2026 00:00:00 GMT")
			io.WriteString(w, `{ "result": 1 }`)
		case strings.HasPrefix(r.URL.Path, "/datasets/datasets/"):
			w.Header().Set("Last-Modified", "Mon, 14 Dec 2026 00:00:00 GMT")
			switch r.URL.Path {
			case "/datasets/datasets/visible/broken.json":
				io.WriteString(w, "broken")
			case "/datasets/datasets/visible/v.json":
				io.WriteString(w, `{"cases":[{"case_id":"open","input":"hi","oracle":{"expected":"ok"}}]}`)
			case "/datasets/datasets/sealed/v.json":
				io.WriteString(w, `{"cases":[{"case_id":"secret","input":"hi","oracle":{"expected":"ok"}}]}`)
			default:
				t.Errorf("unexpected dataset: %s", r.URL)
			}
		}
	}))
	t.Cleanup(server.Close)
	objects, err := storage.OpenObjects(storage.MinIOConfig{Addr: strings.TrimPrefix(server.URL, "http://"), User: "user", Password: "password", Bucket: "datasets"})
	if err != nil {
		t.Fatal(err)
	}
	return objects
}

type versionsKV struct {
	clientv3.KV
	t    *testing.T
	rows []*mvccpb.KeyValue
}

func (v *versionsKV) Get(_ context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	if key != configcenter.VersionsPrefix || string(clientv3.OpGet(key, opts...).RangeBytes()) != clientv3.GetPrefixRangeEnd(key) {
		v.t.Errorf("expected config prefix scan: %s", key)
	}
	return &clientv3.GetResponse{Kvs: v.rows}, nil
}

func TestConsoleVersions(t *testing.T) {
	kv := &versionsKV{t: t}
	h := Jobs{Objects: datasetObjects(t), Etcd: &clientv3.Client{KV: kv}}.Handler()
	check := func(path, want string, code int) {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != code || code == 200 && strings.TrimSpace(w.Body.String()) != want {
			t.Errorf("%s: %d %s", path, w.Code, w.Body)
		}
	}
	check("/datasets", `[{"version":"a"},{"version":"z"}]`, 200)
	check("/v2/configs", "[]", 200)
	for i, name := range []string{"c", "b", "a"} {
		kv.rows = append(kv.rows, &mvccpb.KeyValue{Key: []byte(configcenter.VersionsPrefix + name), Value: []byte(`{"model":"m","payload":{"x":1}}`), CreateRevision: int64(min(i+1, 2)), ModRevision: 5})
	}
	check("/configs", `[{"version":"a","model":"m","create_revision":2,"mod_revision":5},{"version":"b","model":"m","create_revision":2,"mod_revision":5},{"version":"c","model":"m","create_revision":1,"mod_revision":5}]`, 200)
	kv.rows[0].Value = []byte("{")
	check("/configs", "", 500)
}

func TestListJobs(t *testing.T) {
	store := evalStore(t, func(q string, b *pgproto3.Backend) {
		q = strings.Join(strings.Fields(q), " ")
		for _, part := range []string{"WHERE NOT j.is_sealed", "ORDER BY j.created_at DESC", "to_jsonb(j)", "eval_tasks", "'progress'", "'total'", "'pending'", "'running'", "'waiting_llm'", "'succeeded'", "'failed'", "'aborted'", "'[]'::jsonb"} {
			if !strings.Contains(q, part) {
				t.Errorf("missing %s in %s", part, q)
			}
		}
		if strings.Contains(q, "'RUNNING_JOB'") {
			if !strings.Contains(q, "'v1'") || !strings.Contains(q, "'cfg'") || !strings.Contains(q, "LIMIT '200'") {
				t.Error(q)
			}
			sendEvalRows(b, []uint32{3802}, []string{`[{"job_id":"j","progress":{"total":1}}]`})
			return
		}
		if !strings.Contains(q, "LIMIT '50'") {
			t.Error(q)
		}
		sendEvalRows(b, []uint32{3802}, []string{"[]"})
	})
	h := Jobs{Store: store}.Handler()
	for _, tc := range []struct {
		path string
		code int
		body string
	}{
		{"/jobs", 200, "[]"},
		{"/v2/jobs?limit=999&status=RUNNING_JOB&dataset_version=v1&config_version=cfg", 200, `[{"job_id":"j","progress":{"total":1}}]`},
		{"/jobs?limit=abc", 400, ""},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", tc.path, nil))
		if w.Code != tc.code || tc.code == 200 && strings.TrimSpace(w.Body.String()) != tc.body {
			t.Errorf("%s: %d %s", tc.path, w.Code, w.Body)
		}
	}
}

func TestGetJobArtifact(t *testing.T) {
	store := evalStore(t, func(q string, b *pgproto3.Backend) {
		switch {
		case strings.Contains(q, "'unknown'"):
			sendEvalRows(b, []uint32{16, 20})
		case strings.HasPrefix(q, "SELECT is_sealed"):
			sendEvalRows(b, []uint32{16, 20}, []string{"f", "2"})
		case strings.Contains(q, "'none'"):
			sendEvalRows(b, []uint32{25})
		case strings.Contains(q, "'empty'"):
			sendEvalRows(b, []uint32{25}, []string{""})
		case strings.Contains(q, "'outside'"):
			sendEvalRows(b, []uint32{25}, []string{"datasets/sealed/v.json"})
		case strings.Contains(q, "'dots'"):
			sendEvalRows(b, []uint32{25}, []string{"artifacts/../v.json"})
		default:
			if !strings.Contains(q, "artifacts_ref") || !strings.Contains(q, "'c'") || !strings.Contains(q, "'1'") {
				t.Error(q)
			}
			sendEvalRows(b, []uint32{25}, []string{"artifacts/result.json"})
		}
	})
	h := Jobs{Store: store, Objects: datasetObjects(t)}.Handler()
	for path, code := range map[string]int{
		"/jobs/unknown/artifacts?case_id=c": 404, "/jobs/j/artifacts": 400,
		"/jobs/j/artifacts?case_id=c&trial_idx=-1": 400, "/jobs/j/artifacts?case_id=c&trial_idx=no": 400,
		"/jobs/j/artifacts?case_id=none": 404, "/jobs/j/artifacts?case_id=empty": 404,
		"/jobs/j/artifacts?case_id=outside": 404, "/jobs/j/artifacts?case_id=dots": 404,
		"/v2/jobs/j/artifacts?case_id=c&trial_idx=1": 200,
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != code || code == 200 && (w.Header().Get("Content-Type") != "application/json" || w.Body.String() != `{ "result": 1 }`) {
			t.Errorf("%s: %d %s", path, w.Code, w.Body)
		}
	}
}

func TestSubmitJobsAndAB(t *testing.T) {
	inserts := make(chan string, 6)
	store := evalStore(t, func(q string, b *pgproto3.Backend) {
		for _, stmt := range strings.Split(q, ";") {
			if strings.TrimSpace(stmt) == "" {
				continue
			}
			if !strings.Contains(stmt, "INSERT INTO eval_jobs") {
				t.Errorf("unexpected statement: %s", stmt)
			}
			inserts <- strings.Join(strings.Fields(stmt), " ")
			b.Send(&pgproto3.CommandComplete{CommandTag: []byte("INSERT 0 1")})
		}
	})
	etcd := clientv3.NewCtxClient(context.Background())
	etcd.KV = configKV{}
	j := Jobs{Store: store, Objects: datasetObjects(t), Etcd: etcd}
	h := j.Handler()
	for _, prefix := range []string{"", "/v2"} {
		for _, path := range []string{"/datasets/v", "/datasets/v/summary", "/configs/stable"} {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("GET", prefix+path, nil))
			if w.Code != 200 || strings.Contains(path, "datasets") && !strings.Contains(w.Body.String(), "open") {
				t.Fatalf("%s: %d %s", path, w.Code, w.Body)
			}
		}
		for _, body := range []string{`{"trials_per_case":-1}`, `{"mode":"invalid"}`, `{"early_abort":{"min_pass_rate":1.1}}`} {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("POST", prefix+"/jobs", strings.NewReader(body)))
			if w.Code != 400 {
				t.Errorf("invalid options %s: %d", body, w.Code)
			}
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", prefix+"/jobs", strings.NewReader(`{"dataset_version":"v","config_version":"stable","is_sealed":true}`)))
		if w.Code != 200 || len(inserts) != 1 {
			t.Fatalf("submit: %d %s", w.Code, w.Body)
		}
		if q := <-inserts; !strings.Contains(q, "'1' , 'full' , '{}' , 'f'") {
			t.Errorf("defaults: %s", q)
		}
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("POST", "/v2/jobs/ab-compare", strings.NewReader(`{"dataset_version":"v","baseline_config":"base","candidate_config":"cand","trials_per_case":2,"mode":"prefix_fork","early_abort":{"min_completed":5}}`)))
	var ids map[string]string
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &ids) != nil || len(inserts) != 2 {
		t.Fatalf("ab-compare: %d %s", w.Code, w.Body)
	}
	for _, name := range []string{"baseline", "candidate"} {
		id := ids[name+"_job_id"]
		if q := <-inserts; id == "" || !strings.Contains(q, id) || !strings.Contains(q, `'2' , 'prefix_fork' , '{"min_completed":5}' , 'f'`) {
			t.Errorf("id=%s insert: %s", id, q)
		}
	}
	if _, err := j.SubmitWithOptions(context.Background(), "v", "stable", SubmitOptions{IsSealed: true}); err != nil {
		t.Fatal(err)
	}
	if q := <-inserts; !strings.Contains(q, "'full' , '{}' , 't'") {
		t.Errorf("internal submit: %s", q)
	}
}
