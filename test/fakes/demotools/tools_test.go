package demotools

import (
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestToolsAndCounts(t *testing.T) {
	h := Handler()
	for _, tc := range []struct{ name, args, status, data string }{
		{"read", `{"id":"a","size":3,"delay_ms":1}`, "complete", "xxx"},
		{"write", `{"id":"a"}`, "complete", ""},
		{"poll", `{"id":"a"}`, "processing", ""},
		{"poll", `{"id":"a"}`, "complete", ""},
		{"poll", `{"id":"b"}`, "processing", ""},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/tools/"+tc.name, strings.NewReader(tc.args)))
		var got struct{ Status, Data string }
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &got) != nil || got.Status != tc.status || got.Data != tc.data {
			t.Fatalf("%s %s: %d %s", tc.name, tc.args, w.Code, w.Body)
		}
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("POST", "/tools/read", strings.NewReader(`{"fail":true}`)))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("failed read: %d %s", w.Code, w.Body)
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/counts", nil))
	want := map[string]int{"read": 2, "write": 1, "poll": 3}
	var counts map[string]int
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &counts) != nil || !maps.Equal(counts, want) {
		t.Fatalf("counts: %d %s", w.Code, w.Body)
	}
}
