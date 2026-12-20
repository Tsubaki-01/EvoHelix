package release

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestNextStage(t *testing.T) {
	for _, tc := range []struct{ current, want int }{{0, 5}, {5, 25}, {25, 50}, {50, 100}} {
		if got := nextStage(tc.current); got != tc.want {
			t.Errorf("nextStage(%d)=%d, want %d", tc.current, got, tc.want)
		}
	}
}

func TestInstances(t *testing.T) {
	for _, tc := range []struct {
		csv  string
		want []string
	}{
		{" , ,", nil},
		{" gw-b, gw-a, ,gw-b,gw-a ,gw-c ", []string{"gw-b", "gw-a", "gw-c"}},
	} {
		if got := Instances(tc.csv); !slices.Equal(got, tc.want) {
			t.Errorf("Instances(%q) = %q, want %q", tc.csv, got, tc.want)
		}
	}
}

type testRow func([]uint32, ...string)

// Serve release queries over an in-memory PostgreSQL connection.
func queryPool(t *testing.T, handle func(string, testRow) string) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig("postgres://test@localhost/test?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	cfg.AfterConnect = func(_ context.Context, conn *pgx.Conn) error {
		conn.TypeMap().RegisterDefaultPgType(protocol.RouteConfig{}, "jsonb")
		conn.TypeMap().RegisterDefaultPgType(Observation{}, "jsonb")
		conn.TypeMap().RegisterDefaultPgType(Options{}, "jsonb")
		conn.TypeMap().RegisterDefaultPgType(&protocol.EarlyAbortPolicy{}, "jsonb")
		conn.TypeMap().RegisterDefaultPgType(protocol.GateResult{}, "jsonb")
		conn.TypeMap().RegisterDefaultPgType(protocol.SealedGateResult{}, "jsonb")
		return nil
	}
	cfg.ConnConfig.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		go func() {
			defer server.Close()
			b := pgproto3.NewBackend(server, server)
			if _, err := b.ReceiveStartupMessage(); err != nil {
				t.Error(err)
				return
			}
			b.Send(&pgproto3.AuthenticationOk{})
			b.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
			b.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
			var sentFields bool
			row := func(types []uint32, values ...string) {
				fields := make([]pgproto3.FieldDescription, len(types))
				data := make([][]byte, len(types))
				for i, oid := range types {
					fields[i] = pgproto3.FieldDescription{Name: []byte("col"), DataTypeOID: oid, DataTypeSize: -1}
					data[i] = []byte(values[i])
				}
				if !sentFields {
					b.Send(&pgproto3.RowDescription{Fields: fields})
					sentFields = true
				}
				b.Send(&pgproto3.DataRow{Values: data})
			}
			for {
				b.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
				if err := b.Flush(); err != nil {
					return
				}
				msg, err := b.Receive()
				if err != nil {
					return
				}
				query, ok := msg.(*pgproto3.Query)
				if !ok {
					return
				}
				sentFields = false
				tag := handle(strings.TrimSpace(query.String), row)
				if message, failed := strings.CutPrefix(tag, "ERROR "); failed {
					b.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "XX000", Message: message})
				} else {
					b.Send(&pgproto3.CommandComplete{CommandTag: []byte(tag)})
				}
			}
		}()
		return client, nil
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

const sealedBody = `{"cases":[{"case_id":"private-id","input":"private-input","oracle":{"rubric_items":[{"id":"r","level":"veto"}]}}]}`

type sealedObjects struct {
	key    string
	data   []byte
	reads  int
	onRead func()
	err    error
}

func (s *sealedObjects) Get(_ context.Context, key string) ([]byte, error) {
	s.reads++
	if s.onRead != nil {
		s.onRead()
	}
	if s.err != nil {
		return nil, s.err
	}
	if key != s.key {
		return nil, storage.ErrNotFound
	}
	return s.data, nil
}

func (s *sealedObjects) Create(_ context.Context, key string, data []byte) error {
	if s.err != nil {
		return s.err
	}
	if key == s.key {
		return storage.ErrExists
	}
	s.key, s.data = key, data
	return nil
}

func TestInvalidSealedDatasetID(t *testing.T) {
	objects := &sealedObjects{}
	ctrl := Controller{Objects: objects}
	mux := http.NewServeMux()
	ctrl.Handle(mux)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("PUT", "/v2/sealed-datasets/..%2Fexperiments%2Fevil", strings.NewReader(sealedBody)))
	if w.Code != 400 || objects.key != "" {
		t.Fatalf("status=%d key=%q", w.Code, objects.key)
	}
	if _, err := ctrl.CreateWithSealed(context.Background(), "visible", "../experiments/evil", "old", "new", "", "", "", Defaults()); err == nil || objects.reads != 0 {
		t.Fatalf("invalid sealed dataset read: %d, %v", objects.reads, err)
	}
}

func TestReleaseHTTPStatus(t *testing.T) {
	c := Controller{DB: queryPool(t, func(q string, row testRow) string {
		switch {
		case strings.Contains(q, "'missing'"):
			return "SELECT 0"
		case strings.Contains(q, "'broken'"):
			return "ERROR database unavailable"
		}
		status := "CANARY"
		if strings.Contains(q, "'old'") {
			status = "ACTIVE"
		}
		row([]uint32{25, 25, 25, 25, 25, 25, 25, 25, 20, 20, 20, 1184, 1184, 20, 3802, 1009, 25, 25, 25},
			"id", "old", "new", "data", "pass_rate", status, "base", "cand", "5", "0", "1", "2026-12-01 00:00:00+00", "2026-12-01 00:00:00+00", "0", "{}", "{}", "", "", "")
		return "SELECT 1"
	})}
	mux := http.NewServeMux()
	c.Handle(mux)
	for _, tc := range []struct {
		method, path, body string
		want               int
	}{
		{"GET", "/releases/missing", "", 404}, {"GET", "/releases/broken", "", 500},
		{"POST", "/releases/id/promote", `{"expected_stage":25}`, 409},
		{"POST", "/releases/id/rollback", `{"expected_stage":25}`, 409},
		{"POST", "/releases/old/rollback", `{"expected_stage":5}`, 409},
		{"POST", "/releases/missing/rollback", "{}", 404},
		{"POST", "/releases/id/rollback", "{", 400},
		{"POST", "/releases/old/promote", `{"expected_stage":5}`, 409},
		{"POST", "/releases/missing/promote", "{}", 404},
		{"POST", "/releases/id/promote", "{", 400},
		{"POST", "/releases", `{"primary_metric":"wrong"}`, 400},
		{"POST", "/gateway-seconds", strings.Repeat(" ", (4<<20)+1), 413},
	} {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
		if w.Code != tc.want {
			t.Errorf("%s: %d want %d: %s", tc.path, w.Code, tc.want, w.Body)
		}
	}
}

func TestReleaseListAndLookup(t *testing.T) {
	mux := http.NewServeMux()
	Controller{DB: queryPool(t, func(q string, row testRow) string {
		q = strings.Join(strings.Fields(q), " ")
		if strings.Contains(q, "SELECT release_id FROM config_releases") {
			row([]uint32{25}, "old")
			return "SELECT 1"
		}
		for _, part := range []string{"to_jsonb(c) - 'sealed_baseline_job_id' - 'sealed_candidate_job_id' #- '{sealed_gate_result,job_pair}'", "'history'", "FROM release_history", "ORDER BY generation", "ORDER BY c.created_at DESC", "'[]'::jsonb"} {
			if !strings.Contains(q, part) {
				t.Errorf("missing %s in %s", part, q)
			}
		}
		if strings.Contains(q, "'CANARY'") {
			if !strings.Contains(q, "LIMIT '1'") {
				t.Error(q)
			}
			row([]uint32{3802}, `[{"release_id":"r","history":[]}]`)
		} else {
			if !strings.Contains(q, "LIMIT '50'") {
				t.Error(q)
			}
			row([]uint32{3802}, "[]")
		}
		return "SELECT 1"
	})}.Handle(mux)
	for _, tc := range []struct {
		query string
		code  int
		body  string
	}{
		{"", 200, "[]"}, {"?status=CANARY&limit=0", 200, `[{"release_id":"r","history":[]}]`},
		{"?limit=no", 400, ""},
		{"?parent_version=p&limit=no", 200, `{"exists":true,"release_id":"old"}`},
		{"?config_version=c", 200, `{"exists":true,"release_id":"old"}`},
		{"?dataset_version=d", 200, `{"exists":true,"release_id":"old"}`},
	} {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", "/releases"+tc.query, nil))
		if w.Code != tc.code || tc.code == 200 && strings.TrimSpace(w.Body.String()) != tc.body {
			t.Errorf("%s: %d %s", tc.query, w.Code, w.Body)
		}
	}
}

type rollbackKV struct {
	stableRoute
	tx rollbackTxn
}

func (k *rollbackKV) Txn(context.Context) clientv3.Txn { return &k.tx }

type rollbackTxn struct {
	clientv3.Txn
	put clientv3.Op
}

func (tx *rollbackTxn) If(...clientv3.Cmp) clientv3.Txn      { return tx }
func (tx *rollbackTxn) Then(ops ...clientv3.Op) clientv3.Txn { tx.put = ops[0]; return tx }
func (tx *rollbackTxn) Commit() (*clientv3.TxnResponse, error) {
	return &clientv3.TxnResponse{Succeeded: true, Header: &etcdserverpb.ResponseHeader{Revision: 42}}, nil
}

func TestManualRollback(t *testing.T) {
	for _, tc := range []struct {
		reason        string
		busy, changed bool
	}{
		{reason: "manual rollback"}, {reason: "latency"},
		{reason: "manual rollback", busy: true}, {reason: "manual rollback", changed: true},
	} {
		kv := &rollbackKV{}
		var inserted, applied atomic.Bool
		db := queryPool(t, func(q string, row testRow) string {
			switch {
			case strings.Contains(q, "FROM config_releases WHERE release_id"):
				row([]uint32{25, 25, 25, 25, 25, 25, 25, 25, 20, 20, 20, 1184, 1184, 20, 3802, 1009, 25, 25, 25},
					"id", "stable", "new", "data", "pass_rate", "CANARY", "base", "cand", "5", "1", "1", "2026-12-01 00:00:00+00", "2026-12-01 00:00:00+00", "0", "{}", "{}", "", "", "")
			case strings.HasPrefix(q, "SELECT EXISTS"):
				row([]uint32{16}, strconv.FormatBool(tc.busy))
			case strings.Contains(q, "nextval"):
				row([]uint32{20}, "2")
			case strings.HasPrefix(q, "UPDATE config_releases") && strings.Contains(q, "rollback_reason"):
				if !strings.Contains(q, "'ROLLING_BACK'") || !strings.Contains(q, tc.reason) {
					t.Error(q)
				}
				if tc.changed {
					return "UPDATE 0"
				}
				return "UPDATE 1"
			case strings.HasPrefix(q, "INSERT INTO release_history"):
				inserted.Store(strings.Contains(q, tc.reason) && strings.Contains(q, `"canary_ratio":0`))
				return "INSERT 0 1"
			case strings.HasPrefix(q, "SELECT target"):
				row([]uint32{3802}, `{"generation":2,"stable_version":"stable","release_id":"id","canary_ratio":0}`)
			case strings.HasPrefix(q, "UPDATE release_history"):
				applied.Store(strings.Contains(q, "42"))
				return "UPDATE 1"
			default:
				return strings.ToUpper(strings.Fields(q)[0]) + " 1"
			}
			return "SELECT 1"
		})
		mux := http.NewServeMux()
		Controller{DB: db, Etcd: &clientv3.Client{KV: kv}}.Handle(mux)
		body := `{"expected_stage":5,"reason":"  "}`
		if tc.reason == "latency" {
			body = `{"expected_stage":5,"reason":"latency"}`
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("POST", "/releases/id/rollback", strings.NewReader(body)))
		if tc.busy || tc.changed {
			if w.Code != 409 || inserted.Load() || applied.Load() {
				t.Errorf("%+v: %d %s", tc, w.Code, w.Body)
			}
			continue
		}
		if w.Code != 200 || strings.TrimSpace(w.Body.String()) != `{"rolled_back":true}` || !inserted.Load() || !applied.Load() || !strings.Contains(string(kv.tx.put.ValueBytes()), `"generation":2`) {
			t.Fatalf("%d %s history=%v applied=%v put=%s", w.Code, w.Body, inserted.Load(), applied.Load(), kv.tx.put.ValueBytes())
		}
	}
}

func TestSealedDatasetWriteOnly(t *testing.T) {
	objects := &sealedObjects{}
	mux := http.NewServeMux()
	Controller{Objects: objects}.Handle(mux)
	request := func(h http.Handler, method, body string, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(method, "/v2/sealed-datasets/holdout", strings.NewReader(body)))
		if w.Code != want || strings.Contains(w.Body.String(), "private-") {
			t.Fatalf("%s: %d %s", method, w.Code, w.Body)
		}
	}
	for _, body := range []string{
		`{}`, `{"cases":[{"case_id":"x","input":"q"}]}`,
		`{"cases":[{"case_id":"private-id","oracle":{"expected":"ok"}}]}`,
		`{"cases":[{"case_id":"a","input":"q","oracle":{"expected":"ok"}},{"case_id":"a","input":"q","oracle":{"expected":"ok"}}]}`,
		strings.Replace(sealedBody, "veto", "invalid", 1),
		`{"cases":[{"case_id":"private-id","input":"q","oracle":{"pattern":"[private-pattern"}}]}`,
		`{"cases":[{"case_id":"private-id","input":"q","code":{}}]}`,
	} {
		request(mux, "PUT", body, 400)
	}
	request(mux, "PUT", sealedBody, 200)
	if objects.key != "datasets/sealed/holdout.json" || !strings.Contains(string(objects.data), "private-input") {
		t.Fatalf("key=%s body=%s", objects.key, objects.data)
	}
	request(mux, "PUT", sealedBody, 409)
	request(mux, "GET", "", 405)
	if objects.reads != 0 {
		t.Fatal("sealed dataset read over HTTP")
	}
	disabled := http.NewServeMux()
	Controller{}.Handle(disabled)
	request(disabled, "PUT", sealedBody, 503)
}

type visibleSummary struct {
	onRead func()
	judge  string
}

func (s visibleSummary) Summary(context.Context, string) (protocol.DatasetSummary, error) {
	if s.onRead != nil {
		s.onRead()
	}
	return protocol.DatasetSummary{UsesJudge: s.judge != "", JudgeVersion: s.judge, CaseIDs: []string{"visible-id"}, CaseCount: 1}, nil
}

type modelConfigs struct {
	clientv3.KV
	keys []string
}

func (kv *modelConfigs) Get(_ context.Context, key string, _ ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	kv.keys = append(kv.keys, key)
	return &clientv3.GetResponse{Kvs: []*mvccpb.KeyValue{{Key: []byte(key), Value: []byte(`{"model":"` + key + `","payload":{}}`)}}}, nil
}

func TestCreateCrossModelRelease(t *testing.T) {
	configs := &modelConfigs{}
	objects := &sealedObjects{key: "datasets/sealed/holdout.json", data: []byte(sealedBody)}
	var inserts []string
	ctrl := Controller{Etcd: &clientv3.Client{KV: configs}, Datasets: visibleSummary{}, Objects: objects}
	ctrl.DB = queryPool(t, func(q string, row testRow) string {
		switch {
		case strings.HasPrefix(q, "INSERT"):
			inserts = append(inserts, strings.Join(strings.Fields(q), " "))
			return "INSERT 0 1"
		case strings.Contains(q, "to_jsonb(c)"):
			if !strings.Contains(q, "to_jsonb(c) - 'sealed_baseline_job_id' - 'sealed_candidate_job_id'") ||
				!strings.Contains(q, "#- '{sealed_gate_result,job_pair}'") {
				t.Errorf("release read: %s", q)
			}
			row([]uint32{pgtype.JSONBOID}, `{"sealed_gate_result":{"status":"READY_FOR_CANARY"}}`)
			return "SELECT 1"
		}
		return strings.ToUpper(q)
	})
	mux := http.NewServeMux()
	ctrl.Handle(mux)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("POST", "/releases", strings.NewReader(`{"dataset_version":"visible","sealed_dataset_version":"holdout","parent_version":"old","config_version":"new","primary_metric":"cost_micros","options":{"trials_per_case":3,"early_abort":{"min_completed":4}}}`)))
	if w.Code != 200 || len(inserts) != 3 || objects.reads != 1 || len(configs.keys) != 2 || configs.keys[0] == configs.keys[1] {
		t.Fatalf("create: %d %s, inserts=%v configs=%v", w.Code, w.Body, inserts, configs.keys)
	}
	for _, q := range inserts[:2] {
		if !strings.Contains(q, `"min_completed":4`) || !strings.Contains(q, "trials_per_case, is_sealed, early_abort") || !strings.Contains(q, "'3' , 'f'") || !strings.Contains(q, "'visible'") {
			t.Errorf("visible job: %s", q)
		}
	}
	if q := inserts[2]; !strings.Contains(q, "sealed_dataset_version") || !strings.Contains(q, "'holdout'") || !strings.Contains(q, `"max_overfit_gap":0.15`) {
		t.Errorf("release: %s", q)
	}
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("GET", "/releases/id", nil))
	if w.Code != 200 || !strings.Contains(w.Body.String(), "sealed_gate_result") {
		t.Fatalf("release: %d %s", w.Code, w.Body)
	}

	objects.data = []byte(`{"cases":[]}`)
	if _, err := ctrl.CreateWithSealed(context.Background(), "visible", "holdout", "old", "new", "", "", "", Defaults()); err == nil || len(inserts) != 3 {
		t.Fatal("invalid holdout created jobs")
	}
	objects.err = errors.New("MinIO offline")
	if _, err := ctrl.CreateWithSealed(context.Background(), "visible", "holdout", "old", "new", "", "", "", Defaults()); !errors.Is(err, objects.err) || len(inserts) != 3 {
		t.Fatalf("read failure: %v", err)
	}
}

func TestCheckGates(t *testing.T) {
	for _, tc := range []struct {
		name, pending, verdict string
		sealed, pass, veto     bool
		judge                  string
	}{
		{"visible rejected", "GATE_PENDING", "GATE_REJECTED", true, false, false, ""},
		{"visible veto", "GATE_PENDING", "REJECTED_SAFETY", true, false, true, ""},
		{"visible only", "GATE_PENDING", "READY_FOR_CANARY", false, true, false, ""},
		{"start sealed pair", "GATE_PENDING", "SEALED_GATE_PENDING", true, true, false, ""},
		{"failed sealed insert", "GATE_PENDING", "ROLLBACK", true, true, false, ""},
		{"sealed expired", "SEALED_GATE_PENDING", "GATE_REJECTED", true, true, false, "expired"},
		{"sealed passed", "SEALED_GATE_PENDING", "READY_FOR_CANARY", true, true, false, ""},
		{"incomplete sealed pair", "SEALED_GATE_PENDING", "SEALED_GATE_PENDING", true, false, false, ""},
		{"overfit", "SEALED_GATE_PENDING", "REJECTED_OVERFIT", true, false, false, ""},
		{"sealed veto", "SEALED_GATE_PENDING", "REJECTED_SAFETY", true, false, true, ""},
		{"judge missing", "GATE_PENDING", "GATE_REJECTED", false, true, false, "missing"},
		{"judge failed", "GATE_PENDING", "GATE_REJECTED", false, true, false, "failed"},
		{"judge expired", "GATE_PENDING", "GATE_REJECTED", true, true, false, "expired"},
		{"judge fresh", "GATE_PENDING", "READY_FOR_CANARY", false, true, false, "fresh"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objects := &sealedObjects{key: "datasets/sealed/holdout.json", data: []byte(sealedBody)}
			if tc.pending == "SEALED_GATE_PENDING" {
				version := tc.judge
				if version == "" {
					version = "fresh"
				}
				objects.data = []byte(`{"judge_version":"` + version + `",` + sealedBody[1:])
			}
			ctrl := Controller{Objects: objects}
			objects.onRead = func() {
				if ctrl.DB.Stat().AcquiredConns() != 0 {
					t.Error("dataset read held a database connection")
				}
			}
			ctrl.Datasets = visibleSummary{onRead: objects.onRead, judge: tc.judge}
			ctrl.RequireJudgeCalibration = true
			ctrl.Calibrations = calibrationStub{}
			sealed := ""
			if tc.sealed {
				sealed = "holdout"
			}
			var inserts []string
			var update string
			var rolledBack bool
			ctrl.DB = queryPool(t, func(q string, row testRow) string {
				q = strings.Join(strings.Fields(q), " ")
				switch {
				case strings.HasPrefix(q, "SELECT") && strings.Contains(q, "FROM config_releases"):
					if !strings.Contains(q, "'"+tc.pending+"'") {
						return "SELECT 0"
					}
					prefix := ""
					if tc.pending == "SEALED_GATE_PENDING" {
						prefix = "sealed_"
					}
					pair := "jsonb_build_array(" + prefix + "baseline_job_id, " + prefix + "candidate_job_id)"
					guard := prefix + "gate_result->'job_pair' IS DISTINCT FROM " + pair
					if !strings.Contains(q, "'COMPLETED'") || !strings.Contains(q, guard) {
						t.Errorf("pending pair: %s", q)
					}
					if strings.Contains(update, "jsonb_build_object('job_pair', "+pair+")") {
						return "SELECT 0"
					}
					if !strings.Contains(q, "FOR UPDATE SKIP LOCKED") {
						if tc.pending == "SEALED_GATE_PENDING" {
							row([]uint32{25, 25}, "release", "holdout")
						} else {
							row([]uint32{25, 25, 25}, "release", "visible", sealed)
						}
						return "SELECT 1"
					}
					if !strings.Contains(q, "release_id = 'release'") {
						t.Errorf("lock not scoped to candidate: %s", q)
					}
					if tc.pending == "GATE_PENDING" {
						row([]uint32{25, 25, 25, 25, 25, 25, 25, 25, 20, 20, 20, 1184, 1184, 20, 3802, 1009, 25, 25, 25},
							"release", "old", "new", "visible", "pass_rate", tc.pending, "base", "cand", "0", "0", "1", "2026-12-01 00:00:00+00", "2026-12-01 00:00:00+00", "0", `{"trials_per_case":2}`, "{}", sealed, "", "")
					} else {
						if !strings.Contains(q, "c.sealed_baseline_job_id") || !strings.Contains(q, "c.sealed_candidate_job_id") {
							t.Errorf("wrong pair: %s", q)
						}
						row([]uint32{25, 25, 25, 25, 3802, 3802, 25, 25}, "release", "holdout", "sealed-base", "sealed-cand", `{"trials_per_case":2}`, `{"candidate":{"pass_rate":1}}`, "pass_rate", "cand")
					}
					return "SELECT 1"
				case strings.Contains(q, "FROM eval_results"):
					if tc.name == "incomplete sealed pair" {
						return "SELECT 0"
					}
					id, prefix := "visible-id", ""
					if strings.Contains(q, "sealed-") {
						id, prefix = "private-id", "sealed-"
					}
					candidate := strings.Contains(q, "'"+prefix+"cand'")
					if !candidate && !strings.Contains(q, "'"+prefix+"base'") {
						t.Errorf("unexpected job: %s", q)
					}
					if !strings.Contains(q, "trial_idx") || !strings.Contains(q, "cost_micros") || !strings.Contains(q, "safety_veto") {
						t.Errorf("result fields: %s", q)
					}
					for trial := range 2 {
						row([]uint32{25, 16, 25, 20, 20, 20, 20, 3802, 16, 701, 20, 20, 16}, id, strconv.FormatBool(trial == 0 || candidate && tc.pass), "", "10", "0", "0", "15", `{"L1":1}`, "f", "1", strconv.Itoa(trial), "5", strconv.FormatBool(candidate && tc.veto && trial == 1))
					}
					return "SELECT 2"
				case strings.HasPrefix(q, "INSERT INTO eval_jobs"):
					inserts = append(inserts, q)
					if tc.verdict == "ROLLBACK" && len(inserts) == 2 {
						return "ERROR candidate job insert failed"
					}
					return "INSERT 0 1"
				case strings.EqualFold(q, "rollback"):
					rolledBack = true
					return "ROLLBACK"
				case strings.HasPrefix(q, "UPDATE config_releases"):
					update = q
					return "UPDATE 1"
				default:
					return strings.ToUpper(q)
				}
			})
			err := ctrl.CheckGates(context.Background())
			if tc.verdict == "ROLLBACK" {
				if err == nil || !strings.Contains(err.Error(), "candidate job insert failed") || !rolledBack || update != "" {
					t.Fatalf("insert failure: %v rollback=%t update=%q", err, rolledBack, update)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if tc.pending == "GATE_PENDING" && tc.judge != "" && tc.verdict == "GATE_REJECTED" && !strings.Contains(update, `"reason":"uncalibrated_judge"`) {
				t.Fatal(update)
			}
			if !strings.Contains(update, "'"+tc.verdict+"'") {
				t.Fatalf("verdict: %s", update)
			}
			if tc.pending == "GATE_PENDING" && tc.verdict == "SEALED_GATE_PENDING" {
				if len(inserts) != 2 || !strings.Contains(update, "sealed_baseline_job_id") || !strings.Contains(update, "sealed_candidate_job_id") || !strings.Contains(update, "gate_result") {
					t.Fatalf("sealed jobs: %v update: %s", inserts, update)
				}
				for i, config := range []string{"old", "new"} {
					if !strings.Contains(inserts[i], "'holdout' , '"+config+"' , '1' , '2' , 't'") {
						t.Errorf("sealed job: %s", inserts[i])
					}
				}
			} else if len(inserts) != 0 {
				t.Fatalf("unexpected jobs: %v", inserts)
			}
			if tc.pending == "SEALED_GATE_PENDING" {
				if tc.judge == "expired" && !strings.Contains(update, "uncalibrated_judge: calibration expired") {
					t.Fatal(update)
				}
				if !strings.Contains(update, "sealed_gate_result") || strings.Contains(update, "private-id") || strings.Contains(update, "sealed-base") || strings.Contains(update, "sealed-cand") {
					t.Fatalf("sealed update: %s", update)
				}
				_, raw, _ := strings.Cut(update, `'{`)
				var result protocol.SealedGateResult
				if err := json.NewDecoder(strings.NewReader("{" + raw)).Decode(&result); err != nil || result.Status != tc.verdict || result.VisiblePassRate != 1 {
					t.Fatalf("sealed aggregate: %s, %v", update, err)
				}
			}
			if tc.name == "incomplete sealed pair" {
				if err := ctrl.checkSealedGate(context.Background()); err != nil || objects.reads != 1 {
					t.Fatalf("pending pair re-evaluated: reads=%d err=%v", objects.reads, err)
				}
			}
			if (objects.reads > 0) != (tc.sealed && tc.name != "judge expired") {
				t.Fatalf("sealed reads: %d", objects.reads)
			}
		})
	}
}

func releasePool(t *testing.T, samples int, cleanupSQL chan<- string) *pgxpool.Pool {
	started := time.Now().UTC().Add(-5 * time.Second).Format("2006-01-02 15:04:05+00")
	return queryPool(t, func(q string, row testRow) string {
		switch {
		case strings.HasPrefix(q, "DELETE FROM gateway_seconds"):
			cleanupSQL <- q
			return "DELETE 2"
		case strings.HasPrefix(q, "SELECT applied_at"):
			row([]uint32{pgtype.TimestamptzOID, pgtype.Int8OID}, started, "1")
		case strings.HasPrefix(q, "SELECT count(instance)"):
			row([]uint32{pgtype.Int8OID, pgtype.TimestamptzOID}, "1", started)
		case strings.HasPrefix(q, "SELECT count(*) = 3"):
			row([]uint32{pgtype.BoolOID}, "f")
		case strings.HasPrefix(q, "SELECT coalesce(sum(completed)"):
			row([]uint32{pgtype.Int8OID}, strconv.Itoa(samples))
		case strings.HasPrefix(q, "UPDATE"):
			return "UPDATE 1"
		default:
			return strings.ToUpper(q)
		}
		return "SELECT 1"
	})
}

func TestCleanupGatewaySeconds(t *testing.T) {
	queries := make(chan string, 1)
	ctrl := Controller{DB: releasePool(t, 0, queries)}
	for _, retention := range []time.Duration{24 * time.Hour, 2 * time.Hour} {
		before := time.Now().Add(-retention).Unix()
		n, err := ctrl.CleanupGatewaySeconds(context.Background(), retention)
		after := time.Now().Add(-retention).Unix()
		if err != nil || n != 2 {
			t.Fatalf("deleted=%d err=%v", n, err)
		}
		sql := strings.Join(strings.Fields(<-queries), " ")
		cutoff, filter, ok := strings.Cut(strings.TrimPrefix(sql, "DELETE FROM gateway_seconds WHERE unix_second < "), " AND ")
		if !ok || filter != "release_id NOT IN ( SELECT release_id FROM config_releases WHERE status IN ('CANARY', 'ACTIVATING', 'ROLLING_BACK') )" {
			t.Fatalf("expected active-release exclusion, got %s", sql)
		}
		sec, err := strconv.ParseInt(strings.Trim(cutoff, "'"), 10, 64)
		if err != nil || sec < before || sec > after {
			t.Fatalf("expected exclusive cutoff in [%d, %d], got %s", before, after, cutoff)
		}
		t.Logf("retention=%s exclusive_cutoff=%d protected=[CANARY ACTIVATING ROLLING_BACK] rows_affected=%d", retention, sec, n)
	}
}

func TestPromotionWindowAndSamples(t *testing.T) {
	for _, tc := range []struct {
		name             string
		seconds, samples int
		readMetrics      bool
	}{
		{"window still open", 60, 200, false},
		{"one sample short", 1, 199, false},
		{"window and samples met", 1, 200, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var queried atomic.Bool
			prom := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				queried.Store(true)
				io.WriteString(w, `{"status":"success","data":{"result":[]}}`)
			}))
			defer prom.Close()
			c := Controller{DB: releasePool(t, tc.samples, nil), Instances: []string{"gateway"}, Prom: Prom{URL: prom.URL, Client: prom.Client()}}
			rev := int64(1)
			rel := Release{ID: "r", Revision: &rev, Status: "CANARY", Ratio: 5, Participants: []string{"gateway"}, Options: Defaults()}
			rel.Options.ObserveSeconds = tc.seconds
			rel.Options.MinSamples = 200
			if err := c.evaluateStage(context.Background(), rel, false); err != nil {
				t.Fatal(err)
			}
			if queried.Load() != tc.readMetrics {
				t.Fatalf("queried promotion metrics = %t", queried.Load())
			}
		})
	}
}

type calibrationStub struct{}

func (calibrationStub) Get(_ context.Context, version string) (protocol.JudgeCalibrationReport, error) {
	r := protocol.JudgeCalibrationReport{JudgeModel: "m", Passed: true, CalibratedAt: time.Now()}
	switch version {
	case "missing":
		return r, storage.ErrNotFound
	case "remote":
		return r, &platform.HTTPError{StatusCode: 404}
	case "offline":
		return r, &platform.HTTPError{StatusCode: 503}
	case "failed":
		r.Passed = false
	case "expired":
		r.CalibratedAt = time.Now().Add(-721 * time.Hour)
	case "zero":
		r.CalibratedAt = time.Time{}
	}
	return r, nil
}

func TestCreateJudgeCalibration(t *testing.T) {
	ctrl := Controller{RequireJudgeCalibration: true}
	if ok, reason, err := ctrl.checkJudgeCalibration(context.Background(), true, "v", nil); ok || reason != "" || err == nil || err.Error() != "calibration client not configured" {
		t.Fatal(ok, reason, err)
	}
	for _, tc := range []struct {
		visible, sealed string
		disabled        bool
		status          int
		reason          string
	}{
		{"missing", "", true, 200, ""},
		{"", "", false, 200, ""},
		{"fresh", "fresh", false, 200, ""},
		{"missing", "", false, 400, "report not found"},
		{"remote", "", false, 400, "report not found"},
		{"failed", "", false, 400, "calibration failed"},
		{"expired", "", false, 400, "calibration expired"},
		{"zero", "", false, 400, "calibration expired"},
		{"fresh", "failed", false, 400, "calibration failed"},
		{"fresh", "expired", false, 400, "calibration expired"},
		{"fresh", "missing", false, 400, "report not found"},
		{"fresh", "unversioned", false, 400, "missing judge_version"},
		{"offline", "", false, 502, ""},
	} {
		t.Run(tc.visible+"-"+tc.sealed, func(t *testing.T) {
			ctrl := Controller{RequireJudgeCalibration: !tc.disabled, Calibrations: calibrationStub{}, Datasets: visibleSummary{judge: tc.visible}, Etcd: &clientv3.Client{KV: &modelConfigs{}}}
			if tc.status == 200 {
				ctrl.DB = queryPool(t, func(q string, row testRow) string {
					if strings.HasPrefix(q, "INSERT") {
						return "INSERT 0 1"
					}
					return strings.ToUpper(q)
				})
			}
			body := `{"dataset_version":"visible","parent_version":"old","config_version":"new"`
			if tc.sealed != "" {
				data := sealedBody
				if tc.sealed != "unversioned" {
					data = `{"judge_version":"` + tc.sealed + `",` + sealedBody[1:]
				}
				ctrl.Objects = &sealedObjects{key: "datasets/sealed/holdout.json", data: []byte(data)}
				body += `,"sealed_dataset_version":"holdout"`
			}
			mux := http.NewServeMux()
			ctrl.Handle(mux)
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, httptest.NewRequest("POST", "/releases", strings.NewReader(body+"}")))
			if w.Code != tc.status || tc.reason != "" && !strings.Contains(w.Body.String(), "uncalibrated_judge: "+tc.reason) {
				t.Fatal(w.Code, w.Body)
			}
		})
	}
}

func TestCalibrationModelsAndDefaultAlpha(t *testing.T) {
	if Defaults().SignificanceAlpha != protocol.DefaultStatAlpha || (Options{}).withDefaults().SignificanceAlpha != 0 {
		t.Fatal(Defaults())
	}
	c := Controller{RequireJudgeCalibration: true, Calibrations: calibrationStub{}}
	if ok, _, err := c.checkJudgeCalibration(context.Background(), true, "fresh", []string{"m"}); !ok || err != nil {
		t.Fatal(err)
	}
	if ok, reason, err := c.checkJudgeCalibration(context.Background(), true, "fresh", []string{"m", "other"}); ok || reason != "uncalibrated_judge: model mismatch" || err != nil {
		t.Fatal(reason, err)
	}
}

func TestMetricsRouteCache(t *testing.T) {
	c := Controller{RouteCache: new(atomic.Pointer[protocol.RouteConfig])}
	mux := http.NewServeMux()
	c.Handle(mux)
	check := func(want string) {
		t.Helper()
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
		if w.Code != 200 || !strings.Contains(w.Body.String(), want) {
			t.Fatal(w.Body.String())
		}
	}
	check(`evohelix_canary_ratio{release="",stable="stable",candidate=""} 0`)
	c.RouteCache.Store(&protocol.RouteConfig{Release: "r", Stable: "a", Candidate: "b", Ratio: 25})
	check(`evohelix_canary_ratio{release="r",stable="a",candidate="b"} 25`)
}

func TestReleaseReuse(t *testing.T) {
	c := Controller{Etcd: &clientv3.Client{KV: &modelConfigs{}}, Datasets: visibleSummary{}}
	var inserts int
	c.DB = queryPool(t, func(q string, row testRow) string {
		switch {
		case strings.Contains(q, "FROM eval_jobs"):
			for _, part := range []string{"NOT is_sealed", "'PENDING'", "'RUNNING'", "'COMPLETED'", "dataset_version", "trials_per_case", "'visible'", "config_version", "'old'", "'new'", "'base'"} {
				if !strings.Contains(q, part) {
					t.Errorf("missing %s in %s", part, q)
				}
			}
			count := "2"
			if strings.Contains(q, "'wrong'") {
				count = "1"
			}
			row([]uint32{20}, count)
			return "SELECT 1"
		case strings.HasPrefix(q, "INSERT"):
			inserts++
			if !strings.Contains(q, "config_releases") || !strings.Contains(q, "'base'") || !strings.Contains(q, "'cand'") {
				t.Error(q)
			}
			return "INSERT 0 1"
		}
		return strings.ToUpper(q)
	})
	mux := http.NewServeMux()
	c.Handle(mux)
	for id, want := range map[string]int{"": 400, "wrong": 400, "cand": 200} {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("POST", "/releases", strings.NewReader(`{"dataset_version":"visible","parent_version":"old","config_version":"new","baseline_job_id":"base","candidate_job_id":"`+id+`"}`)))
		if w.Code != want {
			t.Errorf("%s: %d %s", id, w.Code, w.Body)
		}
	}
	if inserts != 1 {
		t.Fatal(inserts)
	}
}
