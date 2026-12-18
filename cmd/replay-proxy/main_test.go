package main

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/redis/go-redis/v9"
)

func TestStateTTL(t *testing.T) {
	for _, v := range []string{"0s", "-1s"} {
		t.Setenv("REPLAY_STATE_TTL", v)
		if err := run(context.Background()); err == nil || err.Error() != "REPLAY_STATE_TTL must be positive" {
			t.Fatal(err)
		}
	}
}

func TestReady(t *testing.T) {
	ctx := context.Background()
	cache := redis.NewClient(&redis.Options{Protocol: 2, DisableIdentity: true, Dialer: func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		go func() {
			defer server.Close()
			buf := make([]byte, 128)
			server.Read(buf) // HELLO
			server.Write([]byte("-ERR unknown command\r\n"))
			server.Read(buf) // PING
			server.Write([]byte("+PONG\r\n"))
		}()
		return client, nil
	}})
	h := platform.WithProbes(ctx, http.NotFoundHandler(), func(ctx context.Context) error { return cache.Ping(ctx).Err() })
	for _, want := range []int{200, 503} {
		if want == 503 {
			cache.Close()
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/readyz", nil))
		if w.Code != want {
			t.Fatalf("status=%d want=%d", w.Code, want)
		}
	}
}
