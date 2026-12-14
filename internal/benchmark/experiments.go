package benchmark

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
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
	switch rec.Status {
	case "":
		rec.Status = "recorded"
	case "recorded", "promoted", "rejected_gate", "rejected_overfit", "rejected_safety":
	default:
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
	keys, err := s.Objects.List(ctx, experimentPrefix)
	if err != nil {
		return nil, err
	}
	records := make([]protocol.ExperimentRecord, 0, len(keys))
	for _, key := range keys {
		rec, err := s.readExperiment(ctx, key)
		if err != nil {
			return nil, err
		}
		if datasetVersion == "" || rec.DatasetVersion == datasetVersion {
			records = append(records, rec)
		}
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
	return protocol.ParetoFrontier(records), nil
}
