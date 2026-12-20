package benchmark

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Service struct {
	ClickHouse        *storage.ClickHouse
	Objects           ObjectStore
	Release           ReleaseClient
	Scheduler         SchedulerClient
	Optimizer         OptimizerClient
	Judge             *model.Client
	EmbeddingModel    string
	DedupThreshold    float64
	ClusterThreshold  float64
	MaxDedupFamilies  int
	OnlineEval        *OnlineEvaluator
	PlatformEndpoints protocol.PlatformEndpoints
	SlowThresholdMS   int64
	MinTriggerCount   int
	Registry          *prometheus.Registry

	expMu       sync.Mutex
	familyMu    sync.Mutex
	triageMu    sync.Mutex
	metricsOnce sync.Once
}

type invalidInput string

func (e invalidInput) Error() string { return string(e) }

func writeResult(w http.ResponseWriter, body any, err error) {
	if err == nil {
		platform.WriteJSON(w, http.StatusOK, body)
		return
	}
	code := http.StatusBadGateway
	var invalid invalidInput
	var remote *platform.HTTPError
	switch {
	case errors.Is(err, ErrSealedJobForbidden):
		code = http.StatusForbidden
	case errors.Is(err, storage.ErrNotFound):
		code = http.StatusNotFound
	case errors.Is(err, storage.ErrExists):
		code = http.StatusConflict
	case errors.As(err, &invalid):
		code = http.StatusBadRequest
	case errors.As(err, &remote):
		code = remote.StatusCode
	}
	platform.WriteError(w, code, err.Error())
}

func post[In, Out any](fn func(context.Context, In) (Out, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req In
		if err := platform.DecodeJSONLimit(r, &req, platform.LargeMaxBodyBytes); err != nil {
			platform.WriteDecodeError(w, err, err.Error())
			return
		}
		result, err := fn(r.Context(), req)
		writeResult(w, result, err)
	}
}

func listJSONObjects[T any](ctx context.Context, objects ObjectStore, prefix string, read func(context.Context, string) (T, error), keep func(T) bool) ([]T, error) {
	keys, err := objects.List(ctx, prefix)
	if err != nil {
		return nil, err
	}
	rows := make([]T, 0, len(keys))
	for _, key := range keys {
		item, err := read(ctx, key)
		if err != nil {
			return nil, err
		}
		if keep(item) {
			rows = append(rows, item)
		}
	}
	return rows, nil
}

func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v2/judge/calibrate", post(s.CalibrateJudge))
	mux.HandleFunc("GET /v2/traces", s.listTraces)
	mux.HandleFunc("GET /v2/judge/calibrations", func(w http.ResponseWriter, r *http.Request) {
		rows, err := s.ListJudgeCalibrations(r.Context())
		writeResult(w, rows, err)
	})
	mux.HandleFunc("GET /v2/judge/calibrations/{version}", func(w http.ResponseWriter, r *http.Request) {
		report, err := s.GetJudgeCalibration(r.Context(), r.PathValue("version"))
		writeResult(w, report, err)
	})
	mux.HandleFunc("POST /v2/benchmark/mine", post(s.Mine))
	mux.HandleFunc("GET /v2/jobs/{id}/diagnostics", func(w http.ResponseWriter, r *http.Request) {
		d, err := s.Diagnostics(r.Context(), r.PathValue("id"))
		writeResult(w, d, err)
	})
	mux.HandleFunc("POST /v2/datasets/draft-rubrics", post(s.DraftRubrics))
	mux.HandleFunc("POST /v2/experiments", post(s.RecordExperiment))
	mux.HandleFunc("PATCH /v2/experiments/{id}", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Status    string `json:"status"`
			ReleaseID string `json:"release_id"`
		}
		if err := platform.DecodeJSON(r, &req); err != nil {
			platform.WriteDecodeError(w, err, err.Error())
			return
		}
		rec, err := s.UpdateExperimentStatus(r.Context(), r.PathValue("id"), req.Status, req.ReleaseID)
		writeResult(w, rec, err)
	})
	mux.HandleFunc("GET /v2/experiments", func(w http.ResponseWriter, r *http.Request) {
		records, err := s.ListExperiments(r.Context(), r.URL.Query().Get("dataset_version"))
		writeResult(w, records, err)
	})
	mux.HandleFunc("GET /v2/experiments/pareto", func(w http.ResponseWriter, r *http.Request) {
		records, err := s.ParetoExperiments(r.Context(), r.URL.Query().Get("dataset_version"))
		writeResult(w, records, err)
	})
	mux.HandleFunc("GET /v2/experiments/{id}", func(w http.ResponseWriter, r *http.Request) {
		record, err := s.GetExperiment(r.Context(), r.PathValue("id"))
		writeResult(w, record, err)
	})
	mux.HandleFunc("GET /v2/triage", func(w http.ResponseWriter, r *http.Request) {
		items, err := s.ListTriage(r.Context(), r.URL.Query().Get("status"))
		writeResult(w, items, err)
	})
	mux.HandleFunc("POST /v2/triage", func(w http.ResponseWriter, r *http.Request) {
		item := protocol.TriageItem{ID: uuid.NewString()}
		if err := platform.DecodeJSONLimit(r, &item, platform.LargeMaxBodyBytes); err != nil {
			platform.WriteDecodeError(w, err, err.Error())
			return
		}
		item, err := s.UpsertTriage(r.Context(), item)
		writeResult(w, item, err)
	})
	mux.HandleFunc("POST /v2/triage/{id}/decision", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Status string           `json:"status"`
			Oracle *protocol.Oracle `json:"oracle"`
		}
		if err := platform.DecodeJSON(r, &req); err != nil {
			platform.WriteDecodeError(w, err, err.Error())
			return
		}
		item, err := s.DecideTriage(r.Context(), r.PathValue("id"), req.Status, req.Oracle)
		writeResult(w, item, err)
	})
	s.metricsOnce.Do(func() {
		if s.Registry == nil {
			s.Registry = prometheus.NewRegistry()
		}
		if s.OnlineEval != nil {
			s.OnlineEval.RegisterMetrics(s.Registry)
		}
	})
	mux.Handle("GET /metrics", promhttp.HandlerFor(s.Registry, promhttp.HandlerOpts{}))
	return mux
}

func periodicMineRequest(interval time.Duration, parentVersion, sealedRef string) protocol.MineRequest {
	return protocol.MineRequest{DatasetVersion: "auto-" + time.Now().UTC().Format("20060102T150405Z"), WindowSeconds: max(1, int(interval.Seconds())), ParentVersion: parentVersion, SealedDatasetRef: sealedRef}
}

func (s *Service) RunPeriodicScan(ctx context.Context, interval time.Duration, parentVersion, sealedRef string) {
	platform.RunPeriodic(ctx, interval, "benchmark.mine", func(ctx context.Context) error {
		req := periodicMineRequest(interval, parentVersion, sealedRef)
		if s.Release != nil {
			if stable, err := s.Release.CurrentStable(ctx); err != nil {
				slog.WarnContext(ctx, "benchmark.current_stable_failed", "error", err)
			} else if stable != "" {
				req.ParentVersion = stable
			}
		}
		_, err := s.Mine(ctx, req)
		return err
	})
}
