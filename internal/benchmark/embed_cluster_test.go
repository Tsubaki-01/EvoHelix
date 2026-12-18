package benchmark

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/test/fakes/mockllm"
)

func TestMineEmbeddingWindows(t *testing.T) {
	mock := mockllm.New(map[string]model.Limits{"embed": {RPM: 100, TPM: 100000}}).Handler()
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls++; mock.ServeHTTP(w, r) }))
	defer srv.Close()
	objects := &countedInputs{memoryObjects: memoryObjects{}}
	s := Service{Judge: &model.Client{BaseURL: srv.URL + "/v1"}, Objects: objects, MaxDedupFamilies: 1}
	const base = "please return the latest shipment tracking number for my online purchase "
	mine := func(inputs ...string) protocol.MineReport {
		var rows strings.Builder
		req := protocol.MineRequest{Annotations: map[string]protocol.CaseAnnotation{}}
		for i, input := range inputs {
			id := fmt.Sprintf("%03d", i)
			fmt.Fprintf(&rows, `{"trace_id":%q,"input":%q,"event_type":"request_finished","semantic_fail":1}`+"\n", id, input)
			req.Annotations[id] = protocol.CaseAnnotation{Oracle: protocol.Oracle{Expected: "yes"}}
		}
		s.ClickHouse = clickHouseRows(t, rows.String())
		report, err := s.Mine(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		return report
	}
	a, b := base+"1", base+"0"
	r := mine(a, b)
	if len(r.TrainingSplit) != 1 || len(r.EvalSplit) != 1 || len(r.Clusters) != 1 || r.Clusters[0].FamilyCount != 0 || calls != 0 || objects.reads != 0 || len(objects.memoryObjects) != 0 {
		t.Fatal(r)
	}
	s.EmbeddingModel = "embed"
	inputs := make([]string, 65)
	inputs[0] = a
	for i := 1; i < len(inputs); i++ {
		inputs[i] = b
	}
	r = mine(inputs...)
	if calls != 2 || len(r.TrainingSplit) != 1 || len(r.EvalSplit) != 0 || len(r.Clusters) != 1 || r.Clusters[0].Count != 65 || r.Clusters[0].FamilyCount != 1 {
		t.Fatal(r, calls)
	}
	r = mine(b)
	if calls != 3 || len(r.TrainingSplit) != 1 || len(r.EvalSplit) != 0 {
		t.Fatal(r, calls)
	}
	mine("winter forest snow and pine trees")
	var table familyTable
	if err := json.Unmarshal(objects.memoryObjects["benchmark/dedup/families.json"], &table); err != nil || len(table.Families) != 1 || table.Families[0].Count != 1 {
		t.Fatal(table, err)
	}
}

func TestGreedyCentroid(t *testing.T) {
	// Adjacent vectors have cosine .8, but the third is only .57 from the first pair's centroid.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req model.EmbeddingRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Input) != 4 || req.Input[0] != "a [email] | answer: [phone]" {
			t.Error(req, err)
		}
		fmt.Fprint(w, `{"data":[{"index":0,"embedding":[1,0]},{"index":1,"embedding":[0.8,0.6]},{"index":2,"embedding":[0.28,0.96]},{"index":3,"embedding":[1,0]}]}`)
	}))
	defer srv.Close()
	var rows strings.Builder
	for _, id := range []string{"d", "b", "c", "a"} {
		rubric := "answer"
		if id == "d" {
			rubric = "other"
		}
		fmt.Fprintf(&rows, `{"trace_id":%q,"input":"%s user@example.com","event_type":"request_finished","semantic_fail":1,"rubric_results":"[{\"id\":\"%s\",\"evidence\":\"13800138000\"}]"}`+"\n", id, id, rubric)
	}
	s := Service{ClickHouse: clickHouseRows(t, rows.String()), Objects: memoryObjects{}, Judge: &model.Client{BaseURL: srv.URL}, EmbeddingModel: "embed"}
	report, err := s.Mine(context.Background(), protocol.MineRequest{})
	if err != nil {
		t.Fatal(err)
	}
	groups := report.Clusters
	if len(groups) != 3 || groups[0].Count != 2 || groups[0].FamilyCount != 2 || groups[1].Count != 1 || groups[2].SemanticLabel != "other" {
		t.Fatal(groups)
	}
}

func TestEmbeddingFallback(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	defer srv.Close()
	s := Service{Objects: memoryObjects{}, ClickHouse: clickHouseRows(t, `{"trace_id":"a","input":"one","recent":1,"error_type":"timeout"}`), Judge: &model.Client{BaseURL: srv.URL}, EmbeddingModel: "embed"}
	r, err := s.Mine(context.Background(), protocol.MineRequest{})
	if err != nil || len(r.Clusters) != 1 || r.Clusters[0].ErrorType != "timeout" {
		t.Fatal(r, err)
	}
	c := centroid{Vector: []float64{1}}
	c.add([]float64{0, 1})
	if cosine([]float64{1, 2}, c.Vector) != 0 || c.Vector[0] != 1 {
		t.Fatal(c)
	}
}
