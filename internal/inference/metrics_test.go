package inference

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
)

type admittedQuota struct{}

func (admittedQuota) Reserve(context.Context, string, string, model.Limits, int) (time.Duration, error) {
	return 0, nil
}

func TestQueueWaitAdmissionMetrics(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"ok"}}]}`))
	}))
	defer upstream.Close()
	spec := model.Spec{ID: "test", Provider: "test", BaseURL: upstream.URL, RPM: 100, TPM: 10000}
	models, err := model.NewRegistry([]model.Spec{spec})
	if err != nil {
		t.Fatal(err)
	}
	writer, err := kgo.NewClient()
	if err != nil {
		t.Fatal(err)
	}
	writer.Close() // Replies return ErrClientClosed immediately; no broker is needed.
	b := newBus(nil, writer, nil, models)
	b.limiter = admittedQuota{}
	c := NewConsumer(b, models, DefaultSlotConfig())
	reg := prometheus.NewRegistry()
	c.RegisterMetrics(reg)
	for _, tc := range []struct {
		lane, tokens int
		expired      bool
	}{{0, 511, false}, {1, 512, false}, {0, 64, true}} {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		queues := [2]chan *workItem{make(chan *workItem, 1), make(chan *workItem, 1)}
		deadline := time.Now().Add(time.Minute)
		if tc.expired {
			deadline = time.Now().Add(-time.Second)
		}
		queues[tc.lane] <- &workItem{request: protocol.InferenceRequest{Input: model.Request{Model: "test", MaxTokens: tc.tokens}, Deadline: deadline}, queued: time.Now().Add(-100 * time.Millisecond), ctx: ctx, ack: func(error) { cancel() }}
		_ = c.scheduleModel(ctx, spec, queues, cancel)
		cancel()
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, f := range families {
		if f.GetName() == "inference_queue_wait_ms" {
			found = true
			if len(f.Metric) != 2 {
				t.Fatalf("series=%d", len(f.Metric))
			}
			for _, m := range f.Metric {
				labels := map[string]string{}
				for _, l := range m.Label {
					labels[l.GetName()] = l.GetValue()
				}
				expected := "short"
				if labels["lane"] == "eval" {
					expected = "long"
				}
				if labels["model"] != "test" || labels["size_bucket"] != expected || m.GetHistogram().GetSampleCount() != 1 || m.GetHistogram().GetSampleSum() < 100 {
					t.Fatalf("metric=%v", m)
				}
			}
		}
	}
	if !found {
		t.Fatal("missing queue wait histogram")
	}
}
