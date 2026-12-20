package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"golang.org/x/sync/errgroup"
)

func TestSandboxSessionAdvertiseURL(t *testing.T) {
	for _, tc := range []struct{ listen, override, ip, want string }{
		{":8092", "", "", "http://127.0.0.1:8092"},
		{"worker:9000", "", "", "http://worker:9000"},
		{":8092", "", "10.0.0.1", "http://10.0.0.1:8092"},
		{"worker:9000", "", "fd00::1", "http://[fd00::1]:9000"},
		{":8092", "http://worker:8092", "10.0.0.1", "http://worker:8092"},
	} {
		t.Setenv("POD_IP", tc.ip)
		t.Setenv("SANDBOX_SESSION_ADVERTISE_URL", tc.override)
		if got, err := sandboxSessionAdvertiseURL(tc.listen); err != nil || got != tc.want {
			t.Errorf("got %q, %v, want %q", got, err, tc.want)
		}
	}
	t.Setenv("SANDBOX_SESSION_ADVERTISE_URL", "")
	for _, addr := range []string{"8092", "worker:"} {
		if _, err := sandboxSessionAdvertiseURL(addr); err == nil {
			t.Errorf("accepted %q", addr)
		}
	}
}

func TestSessionServerDuringDrain(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	group, ctx := errgroup.WithContext(ctx)
	ready := make(chan string)
	sessionCtx, stopDrain := context.WithCancel(context.Background())
	group.Go(func() error {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if sessionCtx.Err() != nil {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
		}))
		defer server.Close()
		ready <- server.URL
		<-sessionCtx.Done()
		return nil
	})
	if err := runWorkerWithSessions(group, ctx, func(ctx context.Context) error {
		url := <-ready
		cancel()
		<-ctx.Done()
		resp, err := http.Get(url)
		if err != nil {
			return err
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("session status %d", resp.StatusCode)
		}
		return nil
	}, stopDrain); err != nil {
		t.Fatal(err)
	}
}

func TestSessionListenFailureStopsWorker(t *testing.T) {
	group, ctx := errgroup.WithContext(context.Background())
	bindErr := errors.New("listen failed")
	_, stopDrain := context.WithCancel(context.Background())
	group.Go(func() error { return bindErr })
	if err := runWorkerWithSessions(group, ctx, func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}, stopDrain); err != bindErr {
		t.Fatal(err)
	}
}
