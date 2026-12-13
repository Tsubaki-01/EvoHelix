package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/collector"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestInsertBatchFeedback(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dec := json.NewDecoder(r.Body)
		for _, want := range []string{"1", "0"} {
			var row map[string]json.RawMessage
			if err := dec.Decode(&row); err != nil {
				t.Error(err)
				return
			}
			if string(row["loop_detected"]) != want || string(row["signal_type"]) != `"correction"` ||
				string(row["signal_value"]) != "-0.75" || string(row["correction_text"]) != `"try again"` {
				t.Errorf("want loop_detected=%s, got %s", want, row)
			}
		}
	}))
	defer server.Close()
	ck := storage.NewClickHouse(storage.ClickHouseConfig{URL: server.URL}, server.Client())
	var records []*kgo.Record
	for _, loop := range []bool{true, false} {
		value, err := json.Marshal(collector.Event{
			SignalType: "correction", SignalValue: -0.75, CorrectionText: "try again", LoopDetected: loop,
		})
		if err != nil {
			t.Fatal(err)
		}
		records = append(records, &kgo.Record{Value: value})
	}
	if err := insertBatch(context.Background(), ck, records); err != nil {
		t.Fatal(err)
	}
}
