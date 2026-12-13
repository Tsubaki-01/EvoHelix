package mockoptimizer

import (
	"context"
	"net/http"
	"slices"
	"sync"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

type Optimizer struct {
	OnTrigger func(context.Context, protocol.OptimizeTriggerRequest) (protocol.OptimizeTriggerResponse, error)
	mu        sync.Mutex
	triggers  []protocol.OptimizeTriggerRequest
}

func (o *Optimizer) Triggers() []protocol.OptimizeTriggerRequest {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.triggers)
}

func (o *Optimizer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/optimize", func(w http.ResponseWriter, r *http.Request) {
		var req protocol.OptimizeTriggerRequest
		if err := platform.DecodeJSON(r, &req); err != nil || req.TriggerID == "" {
			platform.WriteDecodeError(w, err, "invalid optimizer trigger")
			return
		}
		o.mu.Lock()
		o.triggers = append(o.triggers, req)
		o.mu.Unlock()

		resp := protocol.OptimizeTriggerResponse{Accepted: true, RunID: "mock-" + req.TriggerID}
		if o.OnTrigger != nil {
			var err error
			resp, err = o.OnTrigger(r.Context(), req)
			if err != nil {
				platform.WriteError(w, http.StatusInternalServerError, err.Error())
				return
			}
		}
		platform.WriteJSON(w, http.StatusOK, resp)
	})
	return mux
}
