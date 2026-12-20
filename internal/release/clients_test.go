package release

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
)

func TestPromSemanticWindow(t *testing.T) {
	for _, since := range []bool{false, true} {
		at := time.Unix(1000, 0)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query().Get("query")
			for _, m := range []struct{ name, signal string }{
				{"gateway_requests_total", "requests_total"},
				{"online_eval_samples_total", "semantic_samples"},
				{"online_eval_score_sum", "semantic_score_sum"},
				{"online_eval_failures_total", "semantic_failures"},
				{"online_eval_vetos_total", "semantic_vetos"},
			} {
				raw := "evohelix_" + m.name + `{release="rollout",stage="25"}`
				window := "increase(" + raw + "[30s])"
				if since {
					window = "((" + raw + " unless " + raw + " @ 970) or " + window + ")"
				}
				want := `label_replace(sum by (cohort) (` + window + `),"signal","` + m.signal + `","","")`
				if !strings.Contains(q, want) {
					t.Errorf("missing %s in %s", want, q)
				}
			}
			io.WriteString(w, `{"status":"success","data":{"result":[
				{"metric":{"cohort":"candidate","signal":"semantic_samples"},"value":[1000,"25"]},
				{"metric":{"cohort":"candidate","signal":"semantic_score_sum"},"value":[1000,"10"]},
				{"metric":{"cohort":"candidate","signal":"semantic_vetos"},"value":[1000,"1"]},
				{"metric":{"cohort":"candidate","signal":"semantic_failures"},"value":[1000,"12"]},
				{"metric":{"cohort":"control","signal":"semantic_samples"},"value":[1000,"20"]},
				{"metric":{"cohort":"control","signal":"semantic_score_sum"},"value":[1000,"19"]},
				{"metric":{"cohort":"candidate","signal":"requests_total"},"value":[1000,"100"]},
				{"metric":{"cohort":"candidate","signal":"p99"},"value":[1000,"120"]}
			]}}`)
		}))
		p := Prom{URL: srv.URL, Client: srv.Client()}
		var obs Observation
		var err error
		if since {
			obs, err = p.Since(context.Background(), "rollout", 25, at.Add(-30*time.Second), at)
		} else {
			obs, err = p.Read(context.Background(), "rollout", 25, 30*time.Second, at)
		}
		srv.Close()
		c := obs.Candidate
		if err != nil || c.SemanticSamples != 25 || c.SemanticScoreSum != 10 || c.SemanticVetos != 1 || c.SemanticFailures != 12 || c.SemanticAvg() != .4 ||
			obs.Control.SemanticAvg() != .95 || c.Completed != 100 || c.P99 != 120 {
			t.Fatalf("observation=%+v err=%v", obs, err)
		}
	}
}

func TestDatasetSummary(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v2/datasets/{version}/summary", func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("version") != "set/a" {
			t.Errorf("version = %q", r.PathValue("version"))
		}
		io.WriteString(w, `{"version":"set/a","case_count":1,"case_ids":["c"],"uses_tools":true,"judge_version":"j"}`)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	client := HTTPDatasetClient{BaseURL: srv.URL + "/", Client: srv.Client()}
	got, err := client.Summary(context.Background(), "set/a")
	if err != nil || got.Version != "set/a" || got.CaseCount != 1 || len(got.CaseIDs) != 1 || got.CaseIDs[0] != "c" || !got.UsesTools || got.JudgeVersion != "j" {
		t.Fatalf("summary = %+v, err = %v", got, err)
	}
}

func TestPromQueryRejectsNonStringSample(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/query" {
			t.Error(r.URL.Path)
		}
		io.WriteString(w, `{"status":"success","data":{"result":[{"value":[123,1]}]}}`)
	}))
	defer srv.Close()
	_, err := (Prom{URL: srv.URL + "/"}).query(context.Background(), "x", time.Now())
	if err == nil || !strings.Contains(err.Error(), "Prometheus sample") {
		t.Fatal(err)
	}
}

func TestDatasetClientDefaultAndErrorLimit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(503)
		io.WriteString(w, strings.Repeat("x", 8192))
	}))
	defer srv.Close()
	_, err := (HTTPDatasetClient{BaseURL: srv.URL}).Summary(context.Background(), "v")
	var failure *platform.HTTPError
	if !errors.As(err, &failure) || len(failure.Body) != 4096 {
		t.Fatalf("error: %v", err)
	}
}

func TestCreatePropagatesDatasetError(t *testing.T) {
	const body = `{"error":"dataset unavailable"}`
	for _, code := range []int{http.StatusNotFound, http.StatusInternalServerError, http.StatusServiceUnavailable, http.StatusTemporaryRedirect} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/elsewhere" {
				io.WriteString(w, "not a dataset")
				return
			}
			w.Header().Set("Location", "/elsewhere")
			w.WriteHeader(code)
			io.WriteString(w, body)
		}))
		c := Controller{Datasets: HTTPDatasetClient{BaseURL: srv.URL, Client: srv.Client()}}
		mux := http.NewServeMux()
		c.Handle(mux)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("POST", "/releases", strings.NewReader(`{"dataset_version":"missing","parent_version":"stable","config_version":"candidate"}`)))
		if w.Code != 502 {
			t.Errorf("upstream %d: status %d", code, w.Code)
		}
		_, err := c.Create(context.Background(), "missing", "stable", "candidate", "", Defaults())
		srv.Close()
		var failure *platform.HTTPError
		if !errors.As(err, &failure) || failure.StatusCode != code || failure.Body != body {
			t.Fatalf("dataset error = %v", err)
		}
	}
}

func TestHTTPCalibrationClient(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.EscapedPath() != "/v2/judge/calibrations/a%2Fb" {
			t.Error(r.Method, r.URL)
		}
		io.WriteString(w, `{"judge_version":"a/b","passed":true}`)
	}))
	defer srv.Close()
	c := HTTPCalibrationClient{BaseURL: srv.URL + "/", Client: srv.Client()}
	report, err := c.Get(context.Background(), "a/b")
	if err != nil || report.JudgeVersion != "a/b" || !report.Passed {
		t.Fatal(report, err)
	}
}
