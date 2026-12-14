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
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// Release tracks the lifecycle of a paired regression gate and stepped canary rollout.
type Release struct {
	ID                 string
	Parent             string
	Candidate          string
	Dataset            string
	Primary            string
	Status             string
	BaselineJob        string
	CandidateJob       string
	SealedDataset      string
	SealedBaselineJob  string
	SealedCandidateJob string
	Ratio              int
	Generation         int64
	Revision           *int64
	Started            *time.Time
	Checked            *time.Time
	Participants       []string
	Hits               int
	Options            Options
}

type SealedStore interface {
	Get(ctx context.Context, key string) ([]byte, error)
	Create(ctx context.Context, key string, body []byte) error
}

// Controller drives offline regression gates, stepped canary promotion (5/25/50/100%),
// etcd route synchronization, and fast/slow automatic circuit-breaking rollback.
type Controller struct {
	DB        *pgxpool.Pool
	Etcd      *clientv3.Client
	Datasets  DatasetClient
	Objects   SealedStore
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

func SealedDatasetKey(version string) (string, error) {
	return storage.JSONKey("datasets/sealed/", version)
}

func validateSealedDataset(d protocol.Dataset) error {
	if len(d.Cases) == 0 {
		return errors.New("sealed dataset has no cases")
	}
	seen := make(map[string]bool, len(d.Cases))
	for _, item := range d.Cases {
		if item.ID == "" || seen[item.ID] {
			return errors.New("empty or duplicate sealed case_id")
		}
		seen[item.ID] = true
		if item.Input == "" && item.InputRef == "" {
			return errors.New("sealed case requires input or input_ref")
		}
		if !item.Oracle.HasScoringRule() && item.Code == nil {
			return errors.New("sealed case requires a scoring oracle or code check")
		}
		if len(item.Tools) > 0 && item.RecordingSetID == "" {
			return errors.New("sealed case with tools requires recording_set_id")
		}
		if item.Oracle.HasRubric() && (item.Oracle.JudgeThreshold() < 0 || item.Oracle.JudgeThreshold() > 1) {
			return errors.New("judge threshold must be in [0, 1]")
		}
		if len(item.Oracle.RubricItems) > 0 {
			if _, err := protocol.ScoreRubric(item.Oracle.RubricItems, nil); err != nil {
				return errors.New("invalid sealed rubric")
			}
		}
	}
	return nil
}

func (c Controller) sealedDataset(ctx context.Context, version string) (protocol.Dataset, error) {
	var d protocol.Dataset
	if c.Objects == nil {
		return d, errors.New("sealed dataset store unavailable")
	}
	key, err := SealedDatasetKey(version)
	if err != nil {
		return d, err
	}
	raw, err := c.Objects.Get(ctx, key)
	if err != nil {
		return d, err
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		return d, err
	}
	return d, nil
}

func (c Controller) Create(ctx context.Context, dataset, parent, candidate, metric string, opts Options) (string, error) {
	return c.CreateWithSealed(ctx, dataset, "", parent, candidate, metric, opts)
}

func (c Controller) CreateWithSealed(ctx context.Context, dataset, sealedDataset, parent, candidate, metric string, opts Options) (string, error) {
	if metric == "" {
		metric = DefaultMetric
	}
	if !validMetric(metric) || opts.MinSamples <= 0 || opts.ObserveSeconds < 1 || opts.Consecutive < 1 {
		return "", errors.New("invalid metric, observation window, sample count, or consecutive count")
	}
	if sealedDataset != "" {
		d, err := c.sealedDataset(ctx, sealedDataset)
		if err != nil {
			return "", err
		}
		if err := validateSealedDataset(d); err != nil {
			return "", err
		}
	}
	summary, err := c.Datasets.Summary(ctx, dataset)
	if err != nil {
		return "", err
	}
	for _, version := range []string{parent, candidate} {
		if _, err := configcenter.Get(ctx, c.Etcd, version); err != nil {
			return "", err
		}
	}
	instances := c.Instances
	if c.Discovery != nil {
		instances = nil // The first routing decision will observe the live membership.
	}
	return c.store().createReleaseWithJobs(ctx, dataset, sealedDataset, parent, candidate, metric, summary.CaseCount, opts, instances)
}

func (c Controller) CheckGates(ctx context.Context) error {
	if err := c.checkVisibleGate(ctx); err != nil {
		return err
	}
	return c.checkSealedGate(ctx)
}

func (c Controller) checkVisibleGate(ctx context.Context) error {
	const pending = `
		FROM config_releases c
		WHERE status = 'GATE_PENDING'
		  AND gate_result->'job_pair' IS DISTINCT FROM jsonb_build_array(baseline_job_id, candidate_job_id)
		  AND (SELECT count(*) FROM eval_jobs j WHERE j.job_id IN (c.baseline_job_id, c.candidate_job_id) AND j.status = 'COMPLETED') = 2`
	var id, dataset, sealed string
	err := c.DB.QueryRow(ctx, `SELECT release_id, dataset_version, coalesce(sealed_dataset_version, '')`+pending+`
		ORDER BY release_id LIMIT 1`).Scan(&id, &dataset, &sealed)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	summary, err := c.Datasets.Summary(ctx, dataset)
	if err != nil {
		return err
	}
	var holdout protocol.Dataset
	var holdoutErr error
	if sealed != "" {
		holdout, holdoutErr = c.sealedDataset(ctx, sealed)
	}

	return pgx.BeginFunc(ctx, c.DB, func(tx pgx.Tx) error {
		rel, err := scanRelease(tx.QueryRow(ctx, `SELECT `+releaseColumns+pending+`
			AND release_id = $1 FOR UPDATE SKIP LOCKED`, id))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}

		baseRows, candRows, err := c.store().loadJobPair(ctx, tx, rel.BaselineJob, rel.CandidateJob)
		if err != nil {
			return err
		}

		trials := max(1, rel.Options.TrialsPerCase)
		gate := EvaluateGateWithTrials(rel.Primary, baseRows, candRows, summary.CaseIDs, summary.UsesTools, trials)
		if gate.Status == "READY_FOR_CANARY" && rel.SealedDataset != "" {
			if holdoutErr != nil {
				return holdoutErr
			}
			baseID, candID, err := insertJobPair(ctx, tx, rel.SealedDataset, rel.Parent, rel.Candidate, len(holdout.Cases), trials, true)
			if err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `
				UPDATE config_releases
				SET status = 'SEALED_GATE_PENDING', gate_result = $2,
				    sealed_baseline_job_id = $3, sealed_candidate_job_id = $4
				WHERE release_id = $1`, rel.ID, gate, baseID, candID)
			return err
		}

		_, err = tx.Exec(ctx, `
			UPDATE config_releases
			SET status      = $2,
			    gate_result = $3::jsonb || jsonb_build_object('job_pair', jsonb_build_array(baseline_job_id, candidate_job_id))
			WHERE release_id = $1`, rel.ID, gate.Status, gate)
		return err
	})
}

func (c Controller) checkSealedGate(ctx context.Context) error {
	const pending = `
		FROM config_releases c
		WHERE status = 'SEALED_GATE_PENDING'
		  AND sealed_gate_result->'job_pair' IS DISTINCT FROM jsonb_build_array(sealed_baseline_job_id, sealed_candidate_job_id)
		  AND (SELECT count(*) FROM eval_jobs j
		       WHERE j.job_id IN (c.sealed_baseline_job_id, c.sealed_candidate_job_id) AND j.status = 'COMPLETED') = 2`
	var id, sealed string
	err := c.DB.QueryRow(ctx, `SELECT release_id, sealed_dataset_version`+pending+`
		ORDER BY (sealed_gate_result->>'status' IS NOT NULL), release_id LIMIT 1`).Scan(&id, &sealed)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	d, err := c.sealedDataset(ctx, sealed)
	if err != nil {
		return err
	}
	ids := make([]string, len(d.Cases))
	for i, item := range d.Cases {
		ids[i] = item.ID
	}

	return pgx.BeginFunc(ctx, c.DB, func(tx pgx.Tx) error {
		var rel Release
		var visible protocol.GateResult
		err := tx.QueryRow(ctx, `
			SELECT release_id, sealed_dataset_version, sealed_baseline_job_id, sealed_candidate_job_id, options, gate_result`+pending+`
			AND release_id = $1 FOR UPDATE SKIP LOCKED`, id).Scan(&rel.ID, &rel.SealedDataset, &rel.SealedBaselineJob, &rel.SealedCandidateJob, &rel.Options, &visible)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		base, cand, err := c.store().loadJobPair(ctx, tx, rel.SealedBaselineJob, rel.SealedCandidateJob)
		if err != nil {
			return err
		}
		gate := EvaluateSealedGate(visible, base, cand, ids, max(1, rel.Options.TrialsPerCase), rel.Options.MaxOverfitGap)
		_, err = tx.Exec(ctx, `
			UPDATE config_releases
			SET status = $2,
			    sealed_gate_result = $3::jsonb || jsonb_build_object('job_pair', jsonb_build_array(sealed_baseline_job_id, sealed_candidate_job_id))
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

	mux.HandleFunc("PUT /v2/sealed-datasets/{version}", func(w http.ResponseWriter, r *http.Request) {
		if c.Objects == nil {
			platform.WriteError(w, http.StatusServiceUnavailable, "sealed dataset store unavailable")
			return
		}
		var d protocol.Dataset
		if err := platform.DecodeJSONLimit(r, &d, platform.LargeMaxBodyBytes); err != nil {
			platform.WriteDecodeError(w, err, "invalid sealed dataset")
			return
		}
		if err := validateSealedDataset(d); err != nil {
			platform.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
		raw, err := json.Marshal(d)
		if err != nil {
			reply(w, nil, err)
			return
		}
		version := r.PathValue("version")
		key, err := SealedDatasetKey(version)
		if err != nil {
			reply(w, nil, err)
			return
		}
		err = c.Objects.Create(r.Context(), key, raw)
		if errors.Is(err, storage.ErrExists) {
			platform.WriteError(w, http.StatusConflict, "sealed dataset already exists")
			return
		}
		if err != nil {
			slog.ErrorContext(r.Context(), "release.sealed_dataset_create_failed", "error", err)
			platform.WriteError(w, http.StatusInternalServerError, "sealed dataset write failed")
			return
		}
		reply(w, map[string]string{"version": version}, nil)
	})

	mux.HandleFunc("POST /releases", func(w http.ResponseWriter, r *http.Request) {
		req := struct {
			Dataset       string  `json:"dataset_version"`
			SealedDataset string  `json:"sealed_dataset_version"`
			Parent        string  `json:"parent_version"`
			Candidate     string  `json:"config_version"`
			Primary       string  `json:"primary_metric"`
			Options       Options `json:"options"`
		}{Options: Defaults()}
		if err := platform.DecodeJSON(r, &req); err != nil {
			reply(w, nil, err)
			return
		}
		id, err := c.CreateWithSealed(r.Context(), req.Dataset, req.SealedDataset, req.Parent, req.Candidate, req.Primary, req.Options)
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
			SELECT to_jsonb(c) - 'sealed_baseline_job_id' - 'sealed_candidate_job_id'
				#- '{sealed_gate_result,job_pair}' || jsonb_build_object(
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
