package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/collector"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestInsertBatchSkipsMalformed(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		dec := json.NewDecoder(r.Body)
		for _, want := range []struct{ tools, ref string }{
			{"[]", "null"}, {`[{"name":"lookup","original_length":0}]`, `"ref"`},
		} {
			var row map[string]json.RawMessage
			if err := dec.Decode(&row); err != nil {
				t.Error(err)
				return
			}
			var tools string
			if json.Unmarshal(row["tools"], &tools) != nil || tools != want.tools || string(row["output_ref"]) != want.ref || string(row["input_ref"]) != want.ref ||
				string(row["loop_detected"]) != "0" || row["traceparent"] != nil || row["extra"] != nil {
				t.Errorf("unexpected row: %s", row)
			}
		}
		if err := dec.Decode(new(any)); err != io.EOF {
			t.Errorf("extra row: %v", err)
		}
	}))
	defer server.Close()
	ck := storage.NewClickHouse(storage.ClickHouseConfig{URL: server.URL}, server.Client())
	bad := &kgo.Record{Value: []byte("{")}
	if err := insertBatch(context.Background(), ck, []*kgo.Record{bad}); err != nil {
		t.Fatal(err)
	}
	if err := insertBatch(context.Background(), ck, []*kgo.Record{
		{Value: []byte(`{"tools":null,"traceparent":"old","extra":true}`)}, bad,
		{Value: []byte(`{"stage":-1}`)}, {Value: []byte(`{"stage":256}`)},
		{Value: []byte(`{"stage":255,"output_ref":"ref","input_ref":"ref","tools":[{"name":"lookup"}]}`)},
	}); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatalf("got %d inserts", calls.Load())
	}
}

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
			SignalType: "correction", SignalValue: -0.75, CorrectionText: "try again", LoopDetected: loop, Traceparent: "header-only",
		})
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(value), "traceparent") {
			t.Errorf("traceparent in payload: %s", value)
		}
		records = append(records, &kgo.Record{Value: value})
	}
	if err := insertBatch(context.Background(), ck, records); err != nil {
		t.Fatal(err)
	}
}
