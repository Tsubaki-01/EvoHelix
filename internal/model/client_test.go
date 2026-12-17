package model

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestModelPlainTextError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "  upstream unavailable  ", 503)
	}))
	defer srv.Close()
	_, err := (Client{BaseURL: srv.URL}).Complete(context.Background(), Request{})
	var failure *HTTPError
	if !errors.As(err, &failure) || failure.Message != "upstream unavailable" {
		t.Fatal(err)
	}
}

func TestQuotaOverrideOrder(t *testing.T) {
	t.Setenv("TEST_RPM", "bad")
	t.Setenv("TEST_TPM", "bad")
	if err := applyQuotaOverrides(&Spec{}, "TEST_"); err == nil || !strings.Contains(err.Error(), "TEST_RPM") {
		t.Fatal(err)
	}
}

func TestClientDefaultHTTPReusesConnection(t *testing.T) {
	var connections atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = io.WriteString(w, "ok")
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	client := Client{BaseURL: srv.URL}
	for range 5 {
		res, err := client.Do(context.Background(), Request{})
		if err != nil {
			t.Fatal(err)
		}
		_, err = io.Copy(io.Discard, res.Body)
		res.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := connections.Load(); got != 1 {
		t.Fatalf("new TCP connections = %d, want 1", got)
	}
}

func TestEmbedOrdering(t *testing.T) {
	for _, data := range []string{`[{"index":1,"embedding":[2]},{"index":0,"embedding":[1]}]`, `[{"index":0},{"index":0}]`, `[]`} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, `{"data":`+data+`}`) }))
		res, err := (Client{BaseURL: srv.URL}).Embed(context.Background(), EmbeddingRequest{Input: []string{"", "hello"}})
		srv.Close()
		if strings.Contains(data, "embedding") {
			if err != nil || res.Data[0].Embedding[0] != 1 || ReserveEmbeddingTokens([]string{"", "hello"}) != 3 {
				t.Fatal(res, err)
			}
		} else if err == nil {
			t.Fatal(data)
		}
	}
}
