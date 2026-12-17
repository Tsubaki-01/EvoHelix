package main

import (
	"context"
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
	for _, want := range []int{200, 503} {
		h := platform.WithProbes(ctx, http.NotFoundHandler(), redisReady(func(ctx context.Context) *redis.StatusCmd {
			if want == 503 {
				return redis.NewStatusResult("", redis.ErrClosed)
			}
			return redis.NewStatusResult("PONG", nil)
		}))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/readyz", nil))
		if w.Code != want {
			t.Fatalf("status=%d want=%d", w.Code, want)
		}
	}
}
