package mockoptimizer

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
)

func TestTrigger(t *testing.T) {
	mock := &Optimizer{}
	h := mock.Handler()
	send := func(body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/optimize", strings.NewReader(body)))
		return w
	}
	if w := send("{"); w.Code != 400 || len(mock.Triggers()) != 0 {
		t.Fatal(w.Code, mock.Triggers())
	}
	const body = `{"trigger_id":"t","parent_version":"parent","cluster_summary":[{"count":3}]}`
	var got protocol.OptimizeTriggerResponse
	w := send(body)
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &got) != nil || !got.Accepted || got.RunID == "" {
		t.Fatal(w.Code, w.Body)
	}
	mock.OnTrigger = func(ctx context.Context, req protocol.OptimizeTriggerRequest) (protocol.OptimizeTriggerResponse, error) {
		if req.ParentVersion != "parent" || req.ClusterSummary[0].Count != 3 || len(mock.Triggers()) != 2 {
			t.Fatal(req, mock.Triggers())
		}
		return protocol.OptimizeTriggerResponse{Message: "busy"}, nil
	}
	w = send(body)
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &got) != nil || got.Accepted || got.Message != "busy" {
		t.Fatal(w.Code, w.Body)
	}
	mock.OnTrigger = func(context.Context, protocol.OptimizeTriggerRequest) (protocol.OptimizeTriggerResponse, error) {
		return protocol.OptimizeTriggerResponse{}, errors.New("offline")
	}
	if w = send(body); w.Code != 500 || len(mock.Triggers()) != 3 {
		t.Fatal(w.Code, mock.Triggers())
	}
}
