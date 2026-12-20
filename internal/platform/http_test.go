package platform

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSharedTransportAndIsolatedHeaders(t *testing.T) {
	first, second := Client(time.Second), Client(2*time.Second)
	if first.Transport != second.Transport || first.Timeout == second.Timeout {
		t.Fatal("expected one transport and separate client timeouts")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		WriteJSON(w, 200, r.Header.Get("X-Execution-ID"))
	}))
	defer srv.Close()
	withID := WithHeaders(first, map[string]string{"X-Execution-ID": "run"})
	for client, want := range map[*http.Client]string{withID: "run", first: "", second: ""} {
		var got string
		if err := DoJSON(context.Background(), client, "GET", srv.URL, nil, &got); err != nil || got != want {
			t.Fatalf("header=%q want=%q err=%v", got, want, err)
		}
	}
}

func TestProbes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var dependencyErr error
	checks := 0
	h := WithProbes(ctx, http.NotFoundHandler(), func(check context.Context) error {
		checks++
		if deadline, ok := check.Deadline(); !ok || time.Until(deadline) > time.Second {
			t.Error("readiness check missing one-second deadline")
		}
		return dependencyErr
	})
	probe := func(path string, code int, status, detail string) {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		var body struct{ Status, Error string }
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || w.Code != code || body.Status != status || body.Error != detail {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body)
		}
		t.Logf("%s %d %s", path, w.Code, strings.TrimSpace(w.Body.String()))
	}
	probe("/healthz", 200, "ok", "")
	probe("/readyz", 200, "ok", "")
	dependencyErr = errors.New("db unavailable")
	probe("/readyz", 503, "not_ready", "db unavailable")
	cancel()
	probe("/readyz", 503, "draining", "")
	probe("/healthz", 200, "ok", "")
	if checks != 2 {
		t.Fatalf("dependency checks=%d", checks)
	}
}

func TestDefaultReadinessAndPassThrough(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := WithProbes(ctx, http.NotFoundHandler(), nil)
	for _, tc := range []struct {
		path   string
		status int
	}{{"/readyz", 200}, {"/other", 404}, {"/readyz", 503}} {
		if tc.status == 503 {
			cancel()
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", tc.path, nil))
		if w.Code != tc.status {
			t.Fatalf("%s: %d", tc.path, w.Code)
		}
	}
}

func TestDecodeJSONLimits(t *testing.T) {
	payload := `{"cases":["` + strings.Repeat("x", 5<<20) + `"]}`
	var dataset struct{ Cases []string }
	req := httptest.NewRequest("PUT", "/datasets/v", strings.NewReader(payload))
	if err := DecodeJSON(req, &dataset); !errors.Is(err, ErrBodyTooLarge) {
		t.Fatalf("default limit: %v", err)
	}
	req = httptest.NewRequest("PUT", "/datasets/v", strings.NewReader(payload))
	if err := DecodeJSONLimit(req, &dataset, LargeMaxBodyBytes); err != nil || len(dataset.Cases) != 1 || len(dataset.Cases[0]) != 5<<20 {
		t.Fatalf("bulk limit: %v", err)
	}
	for _, tc := range []struct {
		length   int
		tooLarge bool
	}{{4 << 20, false}, {(4 << 20) + 1, true}} {
		// Unknown length with a valid JSON prefix exercises the reader even when the decoder could stop early.
		req = httptest.NewRequest("POST", "/", strings.NewReader("{}"+strings.Repeat(" ", tc.length-2)))
		req.ContentLength = -1
		err := DecodeJSON(req, &dataset)
		if tc.tooLarge && !errors.Is(err, ErrBodyTooLarge) || !tc.tooLarge && err != nil {
			t.Fatalf("bytes=%d err=%v", tc.length, err)
		}
	}
	t.Logf("default=%d bulk=%d 5MiB=oversize/accepted", DefaultMaxBodyBytes, LargeMaxBodyBytes)
}

func TestClientHeaderTimeout(t *testing.T) {
	transport, base := pooledTransport()
	if Client(0).Transport != transport {
		t.Fatal("client does not use pooled transport")
	}
	if got := base.ResponseHeaderTimeout; got != 0 {
		t.Fatalf("ResponseHeaderTimeout = %v", got)
	}
}
