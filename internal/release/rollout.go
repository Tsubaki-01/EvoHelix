package release

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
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
	RouteCache              *atomic.Pointer[protocol.RouteConfig]
	DB                      *pgxpool.Pool
	Etcd                    *clientv3.Client
	Datasets                DatasetClient
	Calibrations            CalibrationClient
	RequireJudgeCalibration bool
	JudgeCalibrationMaxAge  time.Duration
	Objects                 SealedStore
	Prom                    Prom
	Instances               []string
	Discovery               interface{ Active() []string }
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
	key, err := storage.JSONKey("datasets/sealed/", version)
	if err != nil {
		return "", invalidInput(err.Error())
	}
	return key, nil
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
	return c.CreateWithSealed(ctx, dataset, "", parent, candidate, metric, "", "", opts)
}

func (c Controller) checkJudgeCalibration(ctx context.Context, usesJudge bool, judgeVersion string, judgeModels []string) (bool, string, error) {
	if !c.RequireJudgeCalibration || !usesJudge {
		return true, "", nil
	}
	if judgeVersion == "" {
		return false, "uncalibrated_judge: missing judge_version", nil
	}
	if c.Calibrations == nil {
		return false, "", errors.New("calibration client not configured")
	}
	report, err := c.Calibrations.Get(ctx, judgeVersion)
	if err != nil {
		var remote *platform.HTTPError
		if errors.Is(err, storage.ErrNotFound) || errors.As(err, &remote) && remote.StatusCode == http.StatusNotFound {
			return false, "uncalibrated_judge: report not found", nil
		}
		return false, "", err
	}
	if !report.Passed {
		return false, "uncalibrated_judge: calibration failed", nil
	}
	for _, m := range judgeModels {
		if m != report.JudgeModel {
			return false, "uncalibrated_judge: model mismatch", nil
		}
	}
	maxAge := c.JudgeCalibrationMaxAge
	if maxAge <= 0 {
		maxAge = 720 * time.Hour
	}
	if report.CalibratedAt.IsZero() || time.Since(report.CalibratedAt) > maxAge {
		return false, "uncalibrated_judge: calibration expired", nil
	}
	return true, "", nil
}

func (c Controller) CreateWithSealed(ctx context.Context, dataset, sealedDataset, parent, candidate, metric, baseJobID, candJobID string, opts Options) (string, error) {
	if (baseJobID == "") != (candJobID == "") {
		return "", invalidInput("baseline_job_id and candidate_job_id must be provided together")
	}
	if metric == "" {
		metric = DefaultMetric
	}
	if !validMetric(metric) || opts.MinSamples <= 0 || opts.ObserveSeconds < 1 || opts.Consecutive < 1 {
		return "", invalidInput("invalid metric, observation window, sample count, or consecutive count")
	}
	if !(opts.SignificanceAlpha >= 0 && opts.SignificanceAlpha < 1) {
		return "", invalidInput("significance_alpha must be in [0, 1)")
	}
	opts = opts.withDefaults()
	if opts.LowPowerPolicy != "fallback_deterministic" && opts.LowPowerPolicy != "reject" {
		return "", invalidInput("invalid low_power_policy")
	}
	var sealedSummary protocol.DatasetSummary
	if sealedDataset != "" {
		d, err := c.sealedDataset(ctx, sealedDataset)
		if err != nil {
			return "", err
		}
		if err := protocol.ValidateDataset(d, true); err != nil {
			return "", invalidInput(err.Error())
		}
		sealedSummary = d.Summary(sealedDataset)
	}
	summary, err := c.Datasets.Summary(ctx, dataset)
	if err != nil {
		return "", err
	}
	for _, d := range []protocol.DatasetSummary{summary, sealedSummary} {
		ok, reason, err := c.checkJudgeCalibration(ctx, d.UsesJudge, d.JudgeVersion, d.JudgeModels)
		if err != nil {
			return "", err
		}
		if !ok {
			return "", invalidInput(reason)
		}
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
	return c.store().createReleaseWithJobs(ctx, dataset, sealedDataset, parent, candidate, metric, baseJobID, candJobID, summary.CaseCount, opts, instances)
}

func (c Controller) CheckGates(ctx context.Context) error {
	if err := c.checkVisibleGate(ctx); err != nil {
		return err
	}
	return c.checkSealedGate(ctx)
}

func (c Controller) checkVisibleGate(ctx context.Context) error {
	id, dataset, sealed, err := c.store().nextVisibleGate(ctx)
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
	calibrated, _, err := c.checkJudgeCalibration(ctx, summary.UsesJudge, summary.JudgeVersion, summary.JudgeModels)
	if err != nil {
		return err
	}
	var holdout protocol.Dataset
	var holdoutErr error
	if calibrated && sealed != "" {
		holdout, holdoutErr = c.sealedDataset(ctx, sealed)
	}

	return pgx.BeginFunc(ctx, c.DB, func(tx pgx.Tx) error {
		rel, err := lockVisibleGate(ctx, tx, id)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}

		if !calibrated {
			return saveVisibleGate(ctx, tx, rel.ID, protocol.GateResult{Status: "GATE_REJECTED", Reason: "uncalibrated_judge"})
		}
		baseRows, candRows, err := c.store().loadJobPair(ctx, tx, rel.BaselineJob, rel.CandidateJob)
		if err != nil {
			return err
		}

		gate := EvaluateGateWithOptions(rel.Primary, baseRows, candRows, summary.CaseIDs, summary.UsesTools, rel.Options)
		if gate.Status == "READY_FOR_CANARY" && rel.SealedDataset != "" {
			if holdoutErr != nil {
				return holdoutErr
			}
			return startSealedGate(ctx, tx, rel, gate, len(holdout.Cases))
		}

		return saveVisibleGate(ctx, tx, rel.ID, gate)
	})
}

func (c Controller) checkSealedGate(ctx context.Context) error {
	id, sealed, err := c.store().nextSealedGate(ctx)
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
	summary := d.Summary(sealed)
	calibrated, reason, err := c.checkJudgeCalibration(ctx, summary.UsesJudge, summary.JudgeVersion, summary.JudgeModels)
	if err != nil {
		return err
	}

	return pgx.BeginFunc(ctx, c.DB, func(tx pgx.Tx) error {
		rel, visible, err := lockSealedGate(ctx, tx, id)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if !calibrated {
			return saveSealedGate(ctx, tx, rel.ID, protocol.SealedGateResult{Status: "GATE_REJECTED", Reason: reason, VisiblePassRate: visible.Candidate.PassRate})
		}
		base, cand, err := c.store().loadJobPair(ctx, tx, rel.SealedBaselineJob, rel.SealedCandidateJob)
		if err != nil {
			return err
		}
		candVisible, err := c.store().loadJobResults(ctx, tx, rel.CandidateJob)
		if err != nil {
			return err
		}
		gate := EvaluateSealedGateWithOptions(rel.Primary, visible, candVisible, base, cand, summary.CaseIDs, rel.Options)
		return saveSealedGate(ctx, tx, rel.ID, gate)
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
	if err == nil && c.RouteCache != nil {
		c.RouteCache.Store(&route)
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
	if c.RouteCache != nil {
		route := *pending
		c.RouteCache.Store(&route)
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

type invalidInput string

func (e invalidInput) Error() string { return string(e) }

var errStageMismatch = errors.New("release is not at the expected canary stage")

func writeResult(w http.ResponseWriter, body any, err error) {
	if err == nil {
		platform.WriteJSON(w, http.StatusOK, body)
		return
	}
	var invalid invalidInput
	var upstream *platform.HTTPError
	var transport *url.Error
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, platform.ErrBodyTooLarge):
		status = http.StatusRequestEntityTooLarge
	case errors.As(err, &invalid):
		status = http.StatusBadRequest
	case errors.Is(err, pgx.ErrNoRows), errors.Is(err, storage.ErrNotFound), errors.Is(err, configcenter.ErrConfigNotFound):
		status = http.StatusNotFound
	case errors.Is(err, storage.ErrExists), errors.Is(err, errStageMismatch):
		status = http.StatusConflict
	case errors.As(err, &upstream), errors.As(err, &transport):
		status = http.StatusBadGateway
	}
	platform.WriteError(w, status, err.Error())
}

func (c Controller) Handle(mux *http.ServeMux) {
	mux.HandleFunc("PUT /v2/sealed-datasets/{version}", c.putSealedDataset)
	mux.HandleFunc("POST /releases", c.createRelease)
	mux.HandleFunc("GET /releases", c.findRelease)
	mux.HandleFunc("GET /releases/{id}", c.getRelease)
	mux.HandleFunc("POST /releases/{id}/promote", c.promote)
	mux.HandleFunc("POST /releases/{id}/rollback", c.rollback)
	mux.HandleFunc("POST /gateway-seconds", c.gatewaySeconds)
	mux.HandleFunc("GET /route", c.getRoute)
	mux.HandleFunc("GET /metrics", c.metrics)
}

func (c Controller) putSealedDataset(w http.ResponseWriter, r *http.Request) {
	if c.Objects == nil {
		platform.WriteError(w, http.StatusServiceUnavailable, "sealed dataset store unavailable")
		return
	}
	var d protocol.Dataset
	if err := platform.DecodeJSONLimit(r, &d, platform.LargeMaxBodyBytes); err != nil {
		platform.WriteDecodeError(w, err, "invalid sealed dataset")
		return
	}
	if err := protocol.ValidateDataset(d, true); err != nil {
		platform.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	raw, err := json.Marshal(d)
	if err != nil {
		writeResult(w, nil, err)
		return
	}
	version := r.PathValue("version")
	key, err := SealedDatasetKey(version)
	if err != nil {
		writeResult(w, nil, err)
		return
	}
	err = c.Objects.Create(r.Context(), key, raw)
	writeResult(w, map[string]string{"version": version}, err)
}

func (c Controller) createRelease(w http.ResponseWriter, r *http.Request) {
	req := struct {
		Dataset       string  `json:"dataset_version"`
		SealedDataset string  `json:"sealed_dataset_version"`
		Parent        string  `json:"parent_version"`
		Candidate     string  `json:"config_version"`
		Primary       string  `json:"primary_metric"`
		BaselineJob   string  `json:"baseline_job_id"`
		CandidateJob  string  `json:"candidate_job_id"`
		Options       Options `json:"options"`
	}{Options: Defaults()}
	if err := platform.DecodeJSON(r, &req); err != nil {
		platform.WriteDecodeError(w, err, err.Error())
		return
	}
	id, err := c.CreateWithSealed(r.Context(), req.Dataset, req.SealedDataset, req.Parent, req.Candidate, req.Primary, req.BaselineJob, req.CandidateJob, req.Options)
	writeResult(w, map[string]string{"release_id": id}, err)
}

func (c Controller) findRelease(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	dataset, parent, config := q.Get("dataset_version"), q.Get("parent_version"), q.Get("config_version")
	if dataset != "" || parent != "" || config != "" {
		id, err := c.store().findReleaseID(r.Context(), dataset, parent, config)
		writeResult(w, map[string]any{"exists": id != "", "release_id": id}, err)
		return
	}
	limit, err := platform.QueryLimit(q, "limit", 50, 200)
	if err != nil {
		writeResult(w, nil, invalidInput(err.Error()))
		return
	}
	rows, err := c.store().listReleases(r.Context(), q.Get("status"), limit)
	writeResult(w, rows, err)
}

func (c Controller) getRelease(w http.ResponseWriter, r *http.Request) {
	row, err := c.store().releaseJSON(r.Context(), r.PathValue("id"))
	writeResult(w, row, err)
}

func (c Controller) expectedCanary(r *http.Request, stage int) (Release, error) {
	rel, err := c.store().getRelease(r.Context(), r.PathValue("id"))
	if err == nil && (rel.Status != "CANARY" || stage != rel.Ratio) {
		err = errStageMismatch
	}
	return rel, err
}

func (c Controller) promote(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Stage int `json:"expected_stage"`
	}
	if err := platform.DecodeJSON(r, &req); err != nil {
		platform.WriteDecodeError(w, err, err.Error())
		return
	}
	rel, err := c.expectedCanary(r, req.Stage)
	if err == nil {
		err = c.evaluateStage(r.Context(), rel, true)
	}
	writeResult(w, map[string]bool{"received": true}, err)
}

func (c Controller) rollback(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Stage  int    `json:"expected_stage"`
		Reason string `json:"reason"`
	}
	if err := platform.DecodeJSON(r, &req); err != nil {
		platform.WriteDecodeError(w, err, err.Error())
		return
	}
	if strings.TrimSpace(req.Reason) == "" {
		req.Reason = "manual rollback"
	}
	rel, err := c.expectedCanary(r, req.Stage)
	if err == nil {
		err = c.decide(r.Context(), rel, true, req.Reason, Observation{})
	}
	if err == nil {
		err = c.syncPendingRoute(r.Context())
	}
	writeResult(w, map[string]bool{"rolled_back": true}, err)
}

func (c Controller) gatewaySeconds(w http.ResponseWriter, r *http.Request) {
	var report protocol.GatewayReport
	if err := platform.DecodeJSON(r, &report); err != nil {
		platform.WriteDecodeError(w, err, err.Error())
		return
	}
	writeResult(w, true, c.store().ingestGatewayReport(r.Context(), report))
}

func (c Controller) getRoute(w http.ResponseWriter, r *http.Request) {
	route, err := c.currentRoute(r.Context())
	writeResult(w, route, err)
}

func (c Controller) metrics(w http.ResponseWriter, r *http.Request) {
	route := protocol.RouteConfig{Stable: "stable"}
	if c.RouteCache != nil {
		if cached := c.RouteCache.Load(); cached != nil {
			route = *cached
		}
	} else {
		var err error
		route, err = c.currentRoute(r.Context())
		if err != nil {
			writeResult(w, nil, err)
			return
		}
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = fmt.Fprintf(w, "# HELP evohelix_release_active_gateways Gateways participating in the current release quorum.\n# TYPE evohelix_release_active_gateways gauge\nevohelix_release_active_gateways %d\n", len(c.activeParticipants()))
	_, _ = fmt.Fprintf(w, "# HELP evohelix_canary_ratio Active canary traffic percentage.\n# TYPE evohelix_canary_ratio gauge\nevohelix_canary_ratio{release=%q,stable=%q,candidate=%q} %d\n",
		route.Release, route.Stable, route.Candidate, route.Ratio)
}
