package benchmark

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/google/uuid"
)

const experimentPrefix = "benchmark/experiments/"

func experimentKey(id string) (string, error) {
	key, err := storage.JSONKey(experimentPrefix, id)
	if err != nil || id == "pareto" {
		return "", invalidInput("invalid experiment_id")
	}
	return key, nil
}

func (s *Service) RecordExperiment(ctx context.Context, rec protocol.ExperimentRecord) (protocol.ExperimentRecord, error) {
	if rec.ConfigVersion == "" || rec.DatasetVersion == "" {
		return rec, invalidInput("config_version and dataset_version required")
	}
	rec.Status = cmp.Or(rec.Status, "recorded")
	if !validExperimentStatus(rec.Status) {
		return rec, invalidInput("invalid experiment status")
	}
	if rec.ExperimentID == "" {
		rec.ExperimentID = uuid.NewString()
	}
	key, err := experimentKey(rec.ExperimentID)
	if err != nil {
		return rec, err
	}
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = time.Now().UTC()
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return rec, err
	}
	return rec, s.Objects.Create(ctx, key, raw)
}

func validExperimentStatus(status string) bool {
	switch status {
	case "recorded", "promoted", "rejected_gate", "rejected_overfit", "rejected_safety":
		return true
	}
	return false
}

func (s *Service) UpdateExperimentStatus(ctx context.Context, id, status, releaseID string) (protocol.ExperimentRecord, error) {
	if !validExperimentStatus(status) {
		return protocol.ExperimentRecord{}, invalidInput("invalid experiment status")
	}
	key, err := experimentKey(id)
	if err != nil {
		return protocol.ExperimentRecord{}, err
	}
	s.expMu.Lock()
	defer s.expMu.Unlock()
	rec, err := s.readExperiment(ctx, key)
	if err != nil {
		return rec, err
	}
	rec.Status = status
	rec.ReleaseID = cmp.Or(releaseID, rec.ReleaseID)
	raw, err := json.Marshal(rec)
	if err != nil {
		return rec, err
	}
	return rec, s.Objects.Put(ctx, key, raw)
}

func (s *Service) GetExperiment(ctx context.Context, id string) (protocol.ExperimentRecord, error) {
	key, err := experimentKey(id)
	if err != nil {
		return protocol.ExperimentRecord{}, err
	}
	return s.readExperiment(ctx, key)
}

func (s *Service) readExperiment(ctx context.Context, key string) (protocol.ExperimentRecord, error) {
	var rec protocol.ExperimentRecord
	raw, err := s.Objects.Get(ctx, key)
	if err != nil {
		return rec, err
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		return rec, fmt.Errorf("%s: %w", key, err)
	}
	return rec, nil
}

func (s *Service) ListExperiments(ctx context.Context, datasetVersion string) ([]protocol.ExperimentRecord, error) {
	records, err := listJSONObjects(ctx, s.Objects, experimentPrefix, s.readExperiment, func(rec protocol.ExperimentRecord) bool {
		return datasetVersion == "" || rec.DatasetVersion == datasetVersion
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(records, func(a, b protocol.ExperimentRecord) int {
		return cmp.Or(b.CreatedAt.Compare(a.CreatedAt), cmp.Compare(a.ExperimentID, b.ExperimentID))
	})
	return records, nil
}

func (s *Service) ParetoExperiments(ctx context.Context, datasetVersion string) ([]protocol.ExperimentRecord, error) {
	records, err := s.ListExperiments(ctx, datasetVersion)
	if err != nil {
		return nil, err
	}
	if datasetVersion != "" {
		return protocol.ParetoFrontier(records), nil
	}
	groups := make(map[string][]protocol.ExperimentRecord)
	for _, rec := range records {
		groups[rec.DatasetVersion] = append(groups[rec.DatasetVersion], rec)
	}
	frontier := records[:0]
	for _, version := range slices.Sorted(maps.Keys(groups)) {
		frontier = append(frontier, protocol.ParetoFrontier(groups[version])...)
	}
	return frontier, nil
}
