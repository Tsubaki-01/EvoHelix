package demotools

import (
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
)

type demoToolBackend struct {
	mu     sync.Mutex
	counts map[string]int
	polls  map[string]int
}

// Handler provides a countable HTTP tool backend (read/write/poll) for local demos and benchmarks.
func Handler() http.Handler {
	backend := &demoToolBackend{
		counts: make(map[string]int),
		polls:  make(map[string]int),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /counts", func(w http.ResponseWriter, _ *http.Request) {
		backend.mu.Lock()
		snapshot := make(map[string]int, len(backend.counts))
		for k, v := range backend.counts {
			snapshot[k] = v
		}
		backend.mu.Unlock()
		platform.WriteJSON(w, http.StatusOK, snapshot)
	})
	mux.HandleFunc("POST /tools/{name}", backend.serveTool)
	return mux
}

func (b *demoToolBackend) serveTool(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if name != "read" && name != "write" && name != "poll" {
		http.NotFound(w, r)
		return
	}
	var args struct {
		ID      string `json:"id"`
		DelayMS int    `json:"delay_ms"`
		Fail    bool   `json:"fail"`
		Size    int    `json:"size"`
	}
	if err := platform.DecodeJSON(r, &args); err != nil {
		platform.WriteError(w, http.StatusBadRequest, "invalid tool arguments")
		return
	}

	b.mu.Lock()
	b.counts[name]++
	if name == "poll" {
		b.polls[args.ID]++
	}
	pollCount := b.polls[args.ID]
	b.mu.Unlock()

	if args.DelayMS > 0 {
		timer := time.NewTimer(time.Duration(args.DelayMS) * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-r.Context().Done():
			return
		}
	}
	if args.Fail {
		platform.WriteError(w, http.StatusServiceUnavailable, "tool returned an error")
		return
	}

	status := "complete"
	if name == "poll" && pollCount == 1 {
		status = "processing"
	}
	result := map[string]any{"id": args.ID, "status": status}
	if args.Size > 0 && args.Size <= 16<<20 {
		result["data"] = strings.Repeat("x", args.Size)
	}
	platform.WriteJSON(w, http.StatusOK, result)
}
