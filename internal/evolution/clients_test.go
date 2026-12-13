package evolution

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

func TestSchedulerClient(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /configs/{version}", func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("version") != "base/a" {
			t.Errorf("version = %q", r.PathValue("version"))
		}
		io.WriteString(w, `{"model":"m","payload":{"system":"base"},"meta":{"owner":"test"}}`)
	})
	mux.HandleFunc("PUT /configs/next", func(w http.ResponseWriter, r *http.Request) {
		var cfg protocol.ConfigEnvelope
		if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil || cfg.Model != "m" || string(cfg.Payload) != `{"system":"base"}` || cfg.Meta["owner"] != "test" {
			t.Errorf("config = %+v, err = %v", cfg, err)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("PUT /datasets/set", func(w http.ResponseWriter, r *http.Request) {
		var d protocol.Dataset
		if err := json.NewDecoder(r.Body).Decode(&d); err != nil || len(d.Cases) != 1 || d.Cases[0].ID != "c" {
			t.Errorf("dataset = %+v, err = %v", d, err)
		}
		io.WriteString(w, `{"cases":[]}`)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	client := HTTPSchedulerClient{BaseURL: srv.URL + "/", Client: srv.Client()}
	ctx := context.Background()
	cfg, err := client.GetConfig(ctx, "base/a")
	if err != nil {
		t.Fatal(err)
	}
	if err := client.PutConfig(ctx, "next", cfg); err != nil {
		t.Fatal(err)
	}
	if err := client.PutDataset(ctx, "set", protocol.Dataset{Cases: []protocol.EvalCase{{ID: "c"}}}); err != nil {
		t.Fatal(err)
	}
}

func TestReleaseClient(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /releases", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("dataset_version") != "set&1" || q.Get("parent_version") != "a+b" || q.Get("config_version") != "v 2" {
			t.Errorf("query = %v", q)
		}
		io.WriteString(w, `{"exists":false,"release_id":""}`)
	})
	mux.HandleFunc("POST /releases", func(w http.ResponseWriter, r *http.Request) {
		var args map[string]string
		if err := json.NewDecoder(r.Body).Decode(&args); err != nil || args["dataset_version"] != "set&1" || args["parent_version"] != "a+b" || args["config_version"] != "v 2" || args["primary_metric"] != "pass_rate" {
			t.Errorf("request = %v, err = %v", args, err)
		}
		io.WriteString(w, `{"release_id":"r"}`)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	client := HTTPReleaseClient{BaseURL: srv.URL, Client: srv.Client()}
	ctx := context.Background()
	exists, err := client.HasRelease(ctx, "set&1", "a+b", "v 2")
	if err != nil || exists {
		t.Fatalf("exists = %t, err = %v", exists, err)
	}
	id, err := client.SubmitRelease(ctx, "set&1", "a+b", "v 2", "pass_rate")
	if err != nil || id != "r" {
		t.Fatalf("id = %q, err = %v", id, err)
	}
}

func TestScheduledReleaseLookup(t *testing.T) {
	plan := filepath.Join(t.TempDir(), "plan.json")
	if err := os.WriteFile(plan, []byte(`{"submit_release":true,"dataset_version":"d","parent_version":"p","candidate_version":"c"}`), 0600); err != nil {
		t.Fatal(err)
	}
	for _, code := range []int{200, 503, 307} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != "GET" || r.URL.Path != "/releases" {
				t.Errorf("unexpected request: %s %s", r.Method, r.URL)
				return
			}
			w.Header().Set("Location", "/elsewhere")
			w.WriteHeader(code)
			if code == 200 {
				io.WriteString(w, `{"exists":true,"release_id":"r"}`)
			} else {
				io.WriteString(w, "unavailable")
			}
		}))
		s := Service{Releases: HTTPReleaseClient{BaseURL: srv.URL, Client: srv.Client()}}
		err := s.runOnce(context.Background(), time.Minute, plan)
		srv.Close()
		if code == 200 {
			if err != nil {
				t.Fatal(err)
			}
		} else {
			var failure *HTTPError
			if !errors.As(err, &failure) || failure.StatusCode != code || failure.Body != "unavailable" {
				t.Fatalf("lookup error = %v", err)
			}
		}
	}
}
