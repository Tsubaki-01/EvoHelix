package benchmark

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/google/uuid"
)

const (
	embedBatchSize = 64
	familyKey      = "benchmark/dedup/families.json"
)

type familyTable struct {
	Model    string   `json:"model"`
	Families []family `json:"families"`
}

type family struct {
	ID       string    `json:"id"`
	Split    string    `json:"split"`
	Count    int       `json:"count"`
	LastSeen time.Time `json:"last_seen"`
	centroid
}

type assignment struct{ id, split string }

// Magnitude recovers the vector sum before adding the next unit vector.
type centroid struct {
	Vector    []float64 `json:"centroid"`
	Magnitude float64   `json:"magnitude"`
}

func cosine(a, b []float64) float64 {
	if len(a) == 0 || len(a) != len(b) {
		return 0
	}
	var dot float64
	for i, x := range a {
		dot += x * b[i]
	}
	return dot
}

func normalize(v []float64) float64 {
	norm := math.Sqrt(cosine(v, v))
	if norm == 0 {
		return 0
	}
	for i := range v {
		v[i] /= norm
	}
	return norm
}

func (c *centroid) add(v []float64) {
	if c.Vector == nil {
		c.Vector = slices.Clone(v)
		c.Magnitude = 1
		return
	}
	if len(c.Vector) != len(v) {
		return
	}
	for i, x := range v {
		c.Vector[i] = c.Vector[i]*c.Magnitude + x
	}
	c.Magnitude = normalize(c.Vector)
}

func failureSummary(b Badcase) string {
	return cmp.Or(b.FailureContext, b.CorrectionText, strings.TrimSpace(b.ErrorType+" "+b.ToolName+" "+b.SignalType))
}

func (s *Service) embedFailures(ctx context.Context, rows []Badcase) ([]assignment, []protocol.FailureCluster, error) {
	slices.SortStableFunc(rows, func(a, b Badcase) int {
		return cmp.Or(cmp.Compare(a.TraceID, b.TraceID), cmp.Compare(a.ErrorType, b.ErrorType), cmp.Compare(a.ToolName, b.ToolName), cmp.Compare(a.SignalType, b.SignalType), cmp.Compare(a.FailedRubricID, b.FailedRubricID))
	})
	vectors := make([][]float64, 0, len(rows))
	for batch := range slices.Chunk(rows, embedBatchSize) {
		inputs := make([]string, len(batch))
		for i, b := range batch {
			inputs[i] = b.Input + " | " + failureSummary(b)
		}
		out, err := s.Judge.Embed(ctx, model.EmbeddingRequest{Model: s.EmbeddingModel, Input: inputs})
		if err != nil {
			return nil, nil, err
		}
		for _, d := range out.Data {
			normalize(d.Embedding)
			vectors = append(vectors, d.Embedding)
		}
	}
	ids, err := s.assignFamilies(ctx, rows, vectors)
	if err != nil {
		return nil, nil, err
	}
	return ids, semanticClusters(rows, vectors, ids, cmp.Or(s.ClusterThreshold, .75)), nil
}

func (s *Service) assignFamilies(ctx context.Context, rows []Badcase, vectors [][]float64) ([]assignment, error) {
	s.familyMu.Lock()
	defer s.familyMu.Unlock()
	var table familyTable
	raw, err := s.Objects.Get(ctx, familyKey)
	if err == nil {
		if err := json.Unmarshal(raw, &table); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, storage.ErrNotFound) {
		return nil, err
	}
	if table.Model != s.EmbeddingModel {
		table = familyTable{Model: s.EmbeddingModel}
	}
	ids := make([]assignment, len(rows))
	for i, v := range vectors {
		best := -1
		threshold := cmp.Or(s.DedupThreshold, .90)
		for j, f := range table.Families {
			if sim := cosine(v, f.Vector); sim >= threshold {
				best, threshold = j, sim
			}
		}
		if best < 0 {
			split := "eval"
			if trainingIdentity(normalizedIdentity(rows[i].Input)) {
				split = "train"
			}
			best = len(table.Families)
			table.Families = append(table.Families, family{ID: uuid.NewString(), Split: split})
		}
		f := &table.Families[best]
		f.add(v)
		f.Count++
		f.LastSeen = time.Now().UTC()
		ids[i] = assignment{f.ID, f.Split}
	}
	if limit := cmp.Or(s.MaxDedupFamilies, 5000); len(table.Families) > limit {
		slices.SortFunc(table.Families, func(a, b family) int { return cmp.Or(a.LastSeen.Compare(b.LastSeen), cmp.Compare(a.ID, b.ID)) })
		table.Families = table.Families[len(table.Families)-limit:]
	}
	raw, err = json.Marshal(table)
	if err != nil {
		return nil, err
	}
	return ids, s.Objects.Put(ctx, familyKey, raw)
}

func semanticClusters(rows []Badcase, vectors [][]float64, ids []assignment, threshold float64) []protocol.FailureCluster {
	type group struct {
		centroid
		families map[string]bool
		index    int
	}
	partitions := map[[4]string][]*group{}
	var out []protocol.FailureCluster
	for i, b := range rows {
		key := [4]string{b.ErrorType, b.ToolName, b.SignalType, b.FailedRubricID}
		var best *group
		score := threshold
		for _, g := range partitions[key] {
			if sim := cosine(vectors[i], g.Vector); sim >= score {
				best, score = g, sim
			}
		}
		if best == nil {
			best = &group{index: len(out), families: map[string]bool{}}
			partitions[key] = append(partitions[key], best)
			label := []rune(cmp.Or(b.FailedRubricID, b.Input, failureSummary(b)))
			out = append(out, protocol.FailureCluster{
				ErrorType: b.ErrorType, ToolName: b.ToolName, SignalType: b.SignalType,
				RepresentativeInput: b.Input, SemanticLabel: string(label[:min(64, len(label))]),
			})
		}
		best.add(vectors[i])
		best.families[ids[i].id] = true
		cluster := &out[best.index]
		cluster.Count++
		cluster.FamilyCount = len(best.families)
		cluster.SampleTraces = sample(cluster.SampleTraces, b.TraceID)
	}
	return out
}
