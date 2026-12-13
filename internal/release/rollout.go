package release

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/configcenter"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// Release tracks the lifecycle of a paired regression gate and stepped canary rollout.
type Release struct {
	ID           string
	Parent       string
	Candidate    string
	Dataset      string
	Primary      string
	Status       string
	BaselineJob  string
	CandidateJob string
	Ratio        int
	Generation   int64
	Revision     *int64
	Started      *time.Time
	Checked      *time.Time
	Participants []string
	Hits         int
	Options      Options
}

// Controller drives offline regression gates, stepped canary promotion (5/25/50/100%),
// etcd route synchronization, and fast/slow automatic circuit-breaking rollback.
type Controller struct {
	DB        *pgxpool.Pool
	Etcd      *clientv3.Client
	Datasets  DatasetClient
	Prom      Prom
	Instances []string
	Discovery interface{ Active() []string }
}

func (c Controller) activeParticipants() []string {
	if c.Discovery != nil {
		if active := c.Discovery.Active(); len(active) > 0 {
			return active
		}
	}
	return c.Instances
}

func (c Controller) store() releaseStore { return releaseStore{db: c.DB} }

// CleanupGatewaySeconds removes expired samples while preserving active rollout windows.
func (c Controller) CleanupGatewaySeconds(ctx context.Context, retention time.Duration) (int64, error) {
	return c.store().cleanupGatewaySeconds(ctx, time.Now().Add(-retention).Unix())
}

func Instances(csv string) []string {
	parts := strings.Split(csv, ",")
	out := make([]string, 0, len(parts))
	seen := make(map[string]bool, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" && !seen[trimmed] {
			seen[trimmed] = true
			out = append(out, trimmed)
		}
	}
	return out
}

func nextStage(ratio int) int {
	switch ratio {
	case 0:
		return 5
	case 5:
		return 25
	case 25:
		return 50
	default:
		return 100
	}
}

// Create reads the dataset summary and checks the config pair before creating
// baseline & candidate eval jobs alongside a GATE_PENDING release record.
func (c Controller) Create(ctx context.Context, dataset, parent, candidate, metric string, opts Options) (string, error) {
	if metric == "" {
		metric = DefaultMetric
	}
	if !validMetric(metric) || opts.MinSamples <= 0 || opts.ObserveSeconds < 1 || opts.Consecutive < 1 {
		return "", errors.New("invalid metric, observation window, sample count, or consecutive count")
	}
	summary, err := c.Datasets.Summary(ctx, dataset)
	if err != nil {
		return "", err
	}
	parentCfg, err := configcenter.Get(ctx, c.Etcd, parent)
	if err != nil {
		return "", err
	}
	candCfg, err := configcenter.Get(ctx, c.Etcd, candidate)
	if err != nil {
		return "", err
	}
	if parentCfg.Model != candCfg.Model {
		return "", errors.New("paired regression requires the same model")
	}
	instances := c.Instances
	if c.Discovery != nil {
		instances = nil // The first routing decision will observe the live membership.
	}
	return c.store().createReleaseWithJobs(ctx, dataset, parent, candidate, metric, summary.CaseCount, opts, instances)
}

// CheckGates scores one GATE_PENDING release whose baseline and candidate jobs are COMPLETED.
func (c Controller) CheckGates(ctx context.Context) error {
	return pgx.BeginFunc(ctx, c.DB, func(tx pgx.Tx) error {
		rel, err := scanRelease(tx.QueryRow(ctx, `
			SELECT `+releaseColumns+`
			FROM config_releases c
			WHERE status = 'GATE_PENDING'
			  AND gate_result->'job_pair' IS DISTINCT FROM jsonb_build_array(baseline_job_id, candidate_job_id)
			  AND (SELECT count(*) FROM eval_jobs j WHERE j.job_id IN (c.baseline_job_id, c.candidate_job_id) AND j.status = 'COMPLETED') = 2
			ORDER BY release_id
			LIMIT 1
			FOR UPDATE SKIP LOCKED`))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}

		summary, err := c.Datasets.Summary(ctx, rel.Dataset)
		if err != nil {
			return err
		}

		baseRows, baseSources, err := c.store().loadJobResults(ctx, tx, rel.BaselineJob)
		if err != nil {
			return err
		}
		candRows, candSources, err := c.store().loadJobResults(ctx, tx, rel.CandidateJob)
		if err != nil {
			return err
		}

		gate := EvaluateGate(rel.Primary, baseRows, candRows, summary.CaseIDs, summary.UsesTools)
		gate.Baseline.Sources = baseSources
		gate.Candidate.Sources = candSources

		_, err = tx.Exec(ctx, `
			UPDATE config_releases
			SET status      = $2,
			    gate_result = $3::jsonb || jsonb_build_object('job_pair', jsonb_build_array(baseline_job_id, candidate_job_id))
			WHERE release_id = $1`, rel.ID, gate.Status, gate)
		return err
	})
}

func (c Controller) currentRoute(ctx context.Context) (protocol.RouteConfig, error) {
	resp, err := c.Etcd.Get(ctx, configcenter.RouteKey)
	if err != nil {
		return protocol.RouteConfig{}, err
	}
	route := protocol.RouteConfig{Stable: "stable"}
	if len(resp.Kvs) > 0 {
		err = json.Unmarshal(resp.Kvs[0].Value, &route)
	}
	return route, err
}

func (c Controller) syncPendingRoute(ctx context.Context) error {
	pending, err := c.store().nextPendingRoute(ctx)
	if err != nil || pending == nil {
		return err
	}
	rev, err := configcenter.ApplyRoute(ctx, c.Etcd, *pending)
	if err != nil {
		return err
	}
	return c.store().markRouteApplied(ctx, pending.Generation, rev)
}

func (c Controller) decide(ctx context.Context, rel Release, rollback bool, reason string, obs Observation) error {
	cur, err := c.currentRoute(ctx)
	if err != nil {
		return err
	}
	return c.store().recordDecision(ctx, rel, cur.Stable, rollback, reason, obs, c.activeParticipants())
}

func (c Controller) evaluateStage(ctx context.Context, rel Release, manualApprove bool) error {
	if rel.Revision == nil {
		return nil
	}
	// Keep the same quorum for all observations in this tick. The decision rechecks live membership.
	participants := c.activeParticipants()
	appliedAt, err := c.store().checkConvergence(ctx, &rel, participants)
	if err != nil || rel.Status != "CANARY" {
		return err
	}

	now := time.Now()
	// 1. Fast path: 3 consecutive complete 1s buckets with >=50 samples and >20% errors.
	if trip, err := c.shouldTripFast(ctx, rel, participants, now); err != nil {
		return err
	} else if trip {
		return c.decide(ctx, rel, true, "three complete fatal error buckets", Observation{})
	}

	// 2. Slow path: Prometheus 30s sliding window checked once per second.
	if now.Sub(appliedAt) >= slowWindowDuration && (rel.Checked == nil || now.Sub(*rel.Checked) >= time.Second) {
		obs, err := c.Prom.Read(ctx, rel.ID, rel.Ratio, slowWindowDuration, now)
		if err != nil {
			return err
		}
		hits := 0
		if isSlowRegression(obs, rel.Options) {
			hits = rel.Hits + 1
		}
		if hits >= rel.Options.Consecutive {
			return c.decide(ctx, rel, true, "sustained regression in 30s window", obs)
		}
		updated, err := c.store().updateSlowCheck(ctx, rel, hits, now)
		if err != nil || !updated {
			return err
		}
		rel.Hits = hits
	}

	// 3. Promotion check: requires convergence, clean slow window, duration, sample count, and healthy metrics.
	if rel.Hits > 0 || rel.Started == nil || now.Sub(*rel.Started) < time.Duration(rel.Options.ObserveSeconds)*time.Second {
		return nil
	}
	if rel.Options.ManualAt == nextStage(rel.Ratio) && !manualApprove {
		return nil
	}
	samples, err := c.store().stageSampleCount(ctx, rel.ID, rel.Ratio, participants, rel.Started.Unix())
	if err != nil || samples < int64(rel.Options.MinSamples) {
		return err
	}
	fullObs, err := c.Prom.Since(ctx, rel.ID, rel.Ratio, *rel.Started, now)
	if err != nil || !isStageHealthy(fullObs, rel.Options) {
		return err
	}
	return c.decide(ctx, rel, false, "healthy stage, observation and samples complete", fullObs)
}

// Tick applies pending etcd routes and evaluates active canary releases.
func (c Controller) Tick(ctx context.Context) error {
	if err := c.syncPendingRoute(ctx); err != nil {
		return err
	}
	releases, err := c.store().listActiveReleases(ctx)
	if err != nil {
		return err
	}
	for _, rel := range releases {
		var stepErr error
		if rel.Status == "READY_FOR_CANARY" {
			stepErr = c.decide(ctx, rel, false, "offline regression passed", Observation{})
		} else {
			stepErr = c.evaluateStage(ctx, rel, false)
		}
		if stepErr != nil {
			slog.Error("release.tick", "release_id", rel.ID, "error", stepErr)
		}
	}
	return c.syncPendingRoute(ctx)
}

func (c Controller) Handle(mux *http.ServeMux) {
	reply := func(w http.ResponseWriter, data any, err error) {
		if err != nil {
			platform.WriteDecodeError(w, err, err.Error())
			return
		}
		platform.WriteJSON(w, http.StatusOK, data)
	}

	mux.HandleFunc("POST /releases", func(w http.ResponseWriter, r *http.Request) {
		req := struct {
			Dataset   string  `json:"dataset_version"`
			Parent    string  `json:"parent_version"`
			Candidate string  `json:"config_version"`
			Primary   string  `json:"primary_metric"`
			Options   Options `json:"options"`
		}{Options: Defaults()}
		if err := platform.DecodeJSON(r, &req); err != nil {
			reply(w, nil, err)
			return
		}
		id, err := c.Create(r.Context(), req.Dataset, req.Parent, req.Candidate, req.Primary, req.Options)
		reply(w, map[string]string{"release_id": id}, err)
	})

	mux.HandleFunc("GET /releases", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		id, err := c.store().findReleaseID(r.Context(), q.Get("dataset_version"), q.Get("parent_version"), q.Get("config_version"))
		if err != nil {
			platform.WriteError(w, http.StatusInternalServerError, err.Error())
			return
		}
		platform.WriteJSON(w, http.StatusOK, map[string]any{"exists": id != "", "release_id": id})
	})

	mux.HandleFunc("GET /releases/{id}", func(w http.ResponseWriter, r *http.Request) {
		var row json.RawMessage
		err := c.DB.QueryRow(r.Context(), `
			SELECT to_jsonb(c) || jsonb_build_object(
				'history', coalesce((
					SELECT jsonb_agg(to_jsonb(h) ORDER BY generation)
					FROM release_history h
					WHERE h.release_id = c.release_id
				), '[]'::jsonb)
			)
			FROM config_releases c
			WHERE c.release_id = $1`, r.PathValue("id")).Scan(&row)
		reply(w, row, err)
	})

	mux.HandleFunc("POST /releases/{id}/promote", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Stage int `json:"expected_stage"`
		}
		err := platform.DecodeJSON(r, &req)
		if err == nil {
			rel, getErr := c.store().getRelease(r.Context(), r.PathValue("id"))
			err = getErr
			if err == nil && rel.Status == "CANARY" && req.Stage == rel.Ratio {
				err = c.evaluateStage(r.Context(), rel, true)
			}
		}
		reply(w, map[string]bool{"received": true}, err)
	})

	mux.HandleFunc("POST /gateway-seconds", func(w http.ResponseWriter, r *http.Request) {
		var report protocol.GatewayReport
		err := platform.DecodeJSON(r, &report)
		if err == nil {
			err = c.store().ingestGatewayReport(r.Context(), report)
		}
		reply(w, true, err)
	})

	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		route, err := c.currentRoute(r.Context())
		if err != nil {
			platform.WriteError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = fmt.Fprintf(w, "# HELP evohelix_release_active_gateways Gateways participating in the current release quorum.\n# TYPE evohelix_release_active_gateways gauge\nevohelix_release_active_gateways %d\n", len(c.activeParticipants()))
		_, _ = fmt.Fprintf(w, "# HELP evohelix_canary_ratio Active canary traffic percentage.\n# TYPE evohelix_canary_ratio gauge\nevohelix_canary_ratio{release=%q,stable=%q,candidate=%q} %d\n",
			route.Release, route.Stable, route.Candidate, route.Ratio)
	})
}
