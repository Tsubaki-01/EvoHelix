package release

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestDatasetSummary(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /datasets/{version}/summary", func(w http.ResponseWriter, r *http.Request) {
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
		_, err := c.Create(context.Background(), "missing", "stable", "candidate", "", Defaults())
		srv.Close()
		var failure *HTTPError
		if !errors.As(err, &failure) || failure.StatusCode != code || failure.Body != body {
			t.Fatalf("dataset error = %v", err)
		}
	}
}
