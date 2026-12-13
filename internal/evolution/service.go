package evolution

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
)

func (s Service) Handle(mux *http.ServeMux) {
	mux.HandleFunc("POST /evolution/generate", func(w http.ResponseWriter, r *http.Request) {
		var plan Plan
		if err := platform.DecodeJSON(r, &plan); err != nil {
			platform.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
		report, err := s.Generate(r.Context(), plan)
		if err != nil {
			platform.WriteJSON(w, http.StatusUnprocessableEntity, map[string]any{
				"error":  err.Error(),
				"report": report,
			})
			return
		}
		platform.WriteJSON(w, http.StatusOK, report)
	})

	mux.HandleFunc("GET /evolution/leads", func(w http.ResponseWriter, r *http.Request) {
		raw, err := s.Jobs.Objects.Get(r.Context(), "evolution/leads/latest.json")
		if errors.Is(err, storage.ErrNotFound) {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			platform.WriteError(w, http.StatusBadGateway, err.Error())
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(raw)
	})
}

// RunPeriodically scans ClickHouse badcases on interval (intended to run under etcd leadership).
func (s Service) RunPeriodically(ctx context.Context, interval time.Duration, planPath string) error {
	if interval < time.Second {
		return fmt.Errorf("evolution interval must be at least 1s")
	}
	platform.RunPeriodic(ctx, interval, "evolution.scan", func(c context.Context) error {
		return s.runOnce(c, interval, planPath)
	})
	return ctx.Err()
}

func (s Service) runOnce(ctx context.Context, interval time.Duration, planPath string) error {
	plan := Plan{WindowSeconds: int(interval.Seconds())}
	if planPath != "" {
		raw, err := os.ReadFile(planPath)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(raw, &plan); err != nil {
			return err
		}
		if plan.Submit {
			if plan.Dataset == "" || plan.Candidate == "" {
				return errors.New("scheduled releases require fixed dataset_version and candidate_version")
			}
			var exists bool
			err := s.Jobs.Store.DB.QueryRow(ctx,
				`SELECT EXISTS(SELECT 1 FROM config_releases WHERE dataset_version = $1 AND parent_version = $2 AND config_version = $3)`,
				plan.Dataset, plan.Parent, plan.Candidate).Scan(&exists)
			if err != nil || exists {
				return err
			}
		}
		_, err = s.Generate(ctx, plan)
		return err
	}

	_, _, report, err := s.collect(ctx, plan)
	if err != nil {
		return err
	}
	return s.saveJSON(ctx, "evolution/leads/latest.json", report)
}
