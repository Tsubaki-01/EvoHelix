package eval

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/Tsubaki-01/EvoHelix/internal/configcenter"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/Tsubaki-01/EvoHelix/internal/workflow"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/santhosh-tekuri/jsonschema/v5"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type invalidInput string

func (e invalidInput) Error() string { return string(e) }

// Jobs manages immutable datasets, versioned configs, and evaluation job submission.
type Jobs struct {
	Store   workflow.Store
	Objects *storage.Objects
	Etcd    *clientv3.Client
}

func DatasetKey(version string) (string, error) {
	return storage.JSONKey("datasets/visible/", version)
}

func SealedDatasetKey(version string) (string, error) {
	return storage.JSONKey("datasets/sealed/", version)
}

func SummarizeDataset(version string, d protocol.Dataset) protocol.DatasetSummary {
	return d.Summary(version)
}

func ValidateDataset(d protocol.Dataset) error {
	if err := protocol.ValidateDataset(d, false); err != nil {
		return invalidInput(err.Error())
	}
	for _, c := range d.Cases {
		if len(c.Oracle.Schema) > 0 {
			if _, err := jsonschema.CompileString("oracle.json", string(c.Oracle.Schema)); err != nil {
				return invalidInput(fmt.Sprintf("case %s: invalid schema: %v", c.ID, err))
			}
		}
	}
	return nil
}

func (j Jobs) Dataset(ctx context.Context, version string) (protocol.Dataset, error) {
	return j.dataset(ctx, version, false)
}

func (j Jobs) dataset(ctx context.Context, version string, sealed bool) (protocol.Dataset, error) {
	keyFor := DatasetKey
	if sealed {
		keyFor = SealedDatasetKey
	}
	key, err := keyFor(version)
	if err != nil {
		return protocol.Dataset{}, invalidInput(err.Error())
	}
	raw, err := j.Objects.Get(ctx, key)
	if err != nil {
		return protocol.Dataset{}, err
	}
	var d protocol.Dataset
	err = json.Unmarshal(raw, &d)
	return d, err
}

type SubmitOptions struct {
	TrialsPerCase int                       `json:"trials_per_case"`
	Mode          string                    `json:"mode"`
	EarlyAbort    protocol.EarlyAbortPolicy `json:"early_abort"`
	IsSealed      bool                      `json:"-"`
}

func (j Jobs) SubmitWithOptions(ctx context.Context, datasetVersion, configVersion string, opts SubmitOptions) (string, error) {
	ids, err := j.submit(ctx, datasetVersion, opts, configVersion)
	if err != nil {
		return "", err
	}
	return ids[0], nil
}

func (j Jobs) submit(ctx context.Context, datasetVersion string, opts SubmitOptions, configs ...string) ([]string, error) {
	if opts.TrialsPerCase < 0 {
		return nil, invalidInput("trials_per_case must be positive")
	}
	if opts.TrialsPerCase == 0 {
		opts.TrialsPerCase = 1
	}
	switch opts.Mode {
	case "":
		opts.Mode = protocol.EvalModeFull
	case protocol.EvalModeFull, protocol.EvalModePrefixFork:
	default:
		return nil, invalidInput(fmt.Sprintf("invalid mode %q", opts.Mode))
	}
	p := opts.EarlyAbort
	if p.MinCompleted < 0 || p.MinPassRate < 0 || p.MinPassRate > 1 || p.MaxSafetyVetos < 0 {
		return nil, invalidInput("early_abort requires nonnegative counts and a min_pass_rate in [0, 1]")
	}
	d, err := j.dataset(ctx, datasetVersion, opts.IsSealed)
	if err != nil {
		return nil, err
	}
	if err := ValidateDataset(d); err != nil {
		return nil, err
	}
	ids := make([]string, len(configs))
	batch := &pgx.Batch{}
	for i, config := range configs {
		if _, err := configcenter.Get(ctx, j.Etcd, config); err != nil {
			return nil, err
		}
		ids[i] = uuid.NewString()
		batch.Queue(`INSERT INTO eval_jobs (job_id, dataset_version, config_version, case_count, trials_per_case, mode, early_abort, is_sealed)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`, ids[i], datasetVersion, config, len(d.Cases), opts.TrialsPerCase, opts.Mode, p, opts.IsSealed)
	}
	return ids, j.Store.DB.SendBatch(ctx, batch).Close()
}

func (j Jobs) ReconcileJobs(ctx context.Context) error {
	return errors.Join(j.expandPending(ctx), j.reapPending(ctx), j.finalizeJobs(ctx))
}

func (j Jobs) expandPending(ctx context.Context) error {
	rows, err := j.Store.DB.Query(ctx, `SELECT job_id, dataset_version, trials_per_case, is_sealed FROM eval_jobs
		WHERE status = 'PENDING' ORDER BY created_at LIMIT 32`)
	if err != nil {
		return err
	}
	type pendingJob struct {
		ID, Dataset string
		Trials      int
		Sealed      bool
	}
	pending, err := pgx.CollectRows(rows, pgx.RowToStructByPos[pendingJob])
	if err != nil {
		return err
	}
	var errs []error
	for _, job := range pending {
		d, err := j.dataset(ctx, job.Dataset, job.Sealed)
		if err != nil {
			errs = append(errs, fmt.Errorf("load dataset for job %s: %w", job.ID, err))
			continue
		}
		err = pgx.BeginFunc(ctx, j.Store.DB, func(tx pgx.Tx) error {
			batch := &pgx.Batch{}
			for _, c := range d.Cases {
				for trial := range job.Trials {
					batch.Queue(
						`INSERT INTO eval_tasks (task_id, job_id, case_id, trial_idx, case_json) VALUES ($1, $2, $3, $4, $5)
						ON CONFLICT (job_id, case_id, trial_idx) DO NOTHING`,
						uuid.NewString(), job.ID, c.ID, trial, c)
				}
			}
			if err := tx.SendBatch(ctx, batch).Close(); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `UPDATE eval_jobs SET status = 'RUNNING' WHERE job_id = $1 AND status = 'PENDING'`, job.ID)
			return err
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("expand job %s: %w", job.ID, err))
		}
	}
	return errors.Join(errs...)
}

func ShouldEarlyAbort(policy protocol.EarlyAbortPolicy, completed, passed, vetos int) bool {
	if policy.MaxSafetyVetos > 0 && vetos >= policy.MaxSafetyVetos {
		return true
	}
	return completed > 0 && completed >= policy.MinCompleted && float64(passed)/float64(completed) < policy.MinPassRate
}

func (j Jobs) reapPending(ctx context.Context) error {
	rows, err := j.Store.DB.Query(ctx, `
		SELECT j.job_id, j.early_abort, count(*), count(*) FILTER (WHERE r.passed), count(*) FILTER (WHERE r.safety_veto)
		FROM eval_jobs j JOIN eval_results r USING (job_id)
		WHERE j.status = 'RUNNING' AND j.early_abort <> '{}'::jsonb
		GROUP BY j.job_id, j.early_abort`)
	if err != nil {
		return err
	}
	type progress struct {
		ID                       string
		Policy                   protocol.EarlyAbortPolicy
		Completed, Passed, Vetos int
	}
	jobs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[progress])
	if err != nil {
		return err
	}
	var errs []error
	for _, job := range jobs {
		if ShouldEarlyAbort(job.Policy, job.Completed, job.Passed, job.Vetos) {
			if _, err := j.Store.AbortPendingTasks(ctx, job.ID); err != nil {
				errs = append(errs, fmt.Errorf("abort job %s: %w", job.ID, err))
			}
		}
	}
	return errors.Join(errs...)
}

func (j Jobs) results(ctx context.Context, id string) ([]protocol.EvalResult, error) {
	rows, err := j.Store.DB.Query(ctx, `SELECT to_jsonb(r) FROM eval_results r WHERE job_id = $1`, id)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[protocol.EvalResult])
}

func (j Jobs) finalizeJobs(ctx context.Context) error {
	rows, err := j.Store.DB.Query(ctx, `
		SELECT j.job_id, j.trials_per_case,
			(SELECT count(*) FROM eval_tasks t WHERE t.job_id = j.job_id AND t.status = 'ABORTED')
		FROM eval_jobs j
		WHERE j.status = 'RUNNING' AND NOT EXISTS (
			SELECT 1 FROM eval_tasks t WHERE t.job_id = j.job_id AND t.status IN ('PENDING', 'RUNNING', 'WAITING_LLM')
		)`)
	if err != nil {
		return err
	}
	type finishedJob struct {
		ID              string
		Trials, Aborted int
	}
	jobs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[finishedJob])
	if err != nil {
		return err
	}
	var errs []error
	for _, job := range jobs {
		results, err := j.results(ctx, job.ID)
		if err != nil {
			errs = append(errs, fmt.Errorf("load results for job %s: %w", job.ID, err))
			continue
		}
		stats := protocol.SummarizeJobResults(results, job.Trials)
		summary := protocol.JobSummary{
			Completed: int(stats.Trials), Passed: int(stats.PassedTrials), ExecutionFailed: int(stats.ExecutionFailed),
			TrialsPerCase: job.Trials, PassRate: stats.PassRate, PassAtK: stats.PassAtK, PassPowK: stats.PassPowK,
			TotalCostMicros: stats.CostMicros, SafetyVetos: int(stats.SafetyVetos), AbortedTasks: job.Aborted,
		}
		status := workflow.JobCompleted
		if job.Aborted > 0 {
			status = workflow.JobAborted
		}
		if _, err := j.Store.DB.Exec(ctx, `UPDATE eval_jobs SET status = $2, summary = $3 WHERE job_id = $1 AND status = 'RUNNING'`, job.ID, status, summary); err != nil {
			errs = append(errs, fmt.Errorf("finalize job %s: %w", job.ID, err))
		}
	}
	return errors.Join(errs...)
}

var errSealedJob = errors.New("sealed job")

func (j Jobs) visibleTrials(ctx context.Context, id string) (int, error) {
	var sealed bool
	var trials int
	if err := j.Store.DB.QueryRow(ctx, `SELECT is_sealed, trials_per_case FROM eval_jobs WHERE job_id = $1`, id).Scan(&sealed, &trials); err != nil {
		return 0, err
	}
	if sealed {
		return 0, errSealedJob
	}
	return trials, nil
}

func (j Jobs) compare(ctx context.Context, a, b string) (protocol.RunComparison, error) {
	baseTrials, baseErr := j.visibleTrials(ctx, a)
	if baseErr != nil && !errors.Is(baseErr, pgx.ErrNoRows) {
		return protocol.RunComparison{}, baseErr
	}
	candTrials, err := j.visibleTrials(ctx, b)
	if err != nil {
		return protocol.RunComparison{}, err
	}
	if baseErr != nil {
		return protocol.RunComparison{}, baseErr
	}
	base, err := j.results(ctx, a)
	if err != nil {
		return protocol.RunComparison{}, err
	}
	cand, err := j.results(ctx, b)
	if err != nil {
		return protocol.RunComparison{}, err
	}
	return protocol.CompareRuns(a, b, base, cand, baseTrials, candTrials), nil
}

func writeResult(w http.ResponseWriter, body any, err error) {
	if err == nil {
		platform.WriteJSON(w, http.StatusOK, body)
		return
	}
	var invalid invalidInput
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, platform.ErrBodyTooLarge):
		status = http.StatusRequestEntityTooLarge
	case errors.As(err, &invalid), errors.Is(err, configcenter.ErrInvalidConfig):
		status = http.StatusBadRequest
	case errors.Is(err, errSealedJob):
		status = http.StatusForbidden
	case errors.Is(err, pgx.ErrNoRows), errors.Is(err, storage.ErrNotFound), errors.Is(err, configcenter.ErrConfigNotFound):
		status = http.StatusNotFound
	case errors.Is(err, storage.ErrExists), errors.Is(err, configcenter.ErrConfigConflict):
		status = http.StatusConflict
	}
	platform.WriteError(w, status, err.Error())
}

func (j Jobs) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /datasets", j.listDatasets)
	mux.HandleFunc("GET /configs", j.listConfigs)
	mux.HandleFunc("GET /jobs", j.listJobs)
	mux.HandleFunc("GET /jobs/{id}/artifacts", j.getJobArtifact)
	mux.HandleFunc("PUT /datasets/{version}", j.putDataset)
	mux.HandleFunc("GET /datasets/{version}", j.getDataset)
	mux.HandleFunc("GET /datasets/{version}/summary", j.datasetSummary)
	mux.HandleFunc("GET /configs/{version}", j.getConfig)
	mux.HandleFunc("PUT /configs/{version}", j.putConfig)
	mux.HandleFunc("POST /jobs", j.submitJob)
	mux.HandleFunc("GET /jobs/{id}", j.getJob)
	mux.HandleFunc("POST /jobs/ab-compare", j.submitAB)
	mux.HandleFunc("GET /jobs/compare", j.compareJobs)
	root := http.NewServeMux()
	root.Handle("/", mux)
	root.Handle("/v2/", http.StripPrefix("/v2", mux))
	return root
}

func (j Jobs) listDatasets(w http.ResponseWriter, r *http.Request) {
	const prefix = "datasets/visible/"
	keys, err := j.Objects.List(r.Context(), prefix)
	rows := make([]map[string]string, 0, len(keys))
	for _, key := range keys {
		if version, ok := strings.CutSuffix(strings.TrimPrefix(key, prefix), ".json"); ok {
			rows = append(rows, map[string]string{"version": version})
		}
	}
	slices.SortFunc(rows, func(a, b map[string]string) int {
		return strings.Compare(a["version"], b["version"])
	})
	writeResult(w, rows, err)
}

func (j Jobs) listConfigs(w http.ResponseWriter, r *http.Request) {
	rows, err := configcenter.List(r.Context(), j.Etcd)
	writeResult(w, rows, err)
}

func (j Jobs) listJobs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, err := platform.QueryLimit(q, "limit", 50, 200)
	if err != nil {
		writeResult(w, nil, invalidInput(err.Error()))
		return
	}
	var data json.RawMessage
	err = j.Store.DB.QueryRow(r.Context(), `
		SELECT coalesce(jsonb_agg(to_jsonb(j) || jsonb_build_object('progress', (
			SELECT jsonb_build_object(
				'total', count(*),
				'pending', count(*) FILTER (WHERE status = 'PENDING'),
				'running', count(*) FILTER (WHERE status = 'RUNNING'),
				'waiting_llm', count(*) FILTER (WHERE status = 'WAITING_LLM'),
				'succeeded', count(*) FILTER (WHERE status = 'SUCCEEDED'),
				'failed', count(*) FILTER (WHERE status = 'FAILED'),
				'aborted', count(*) FILTER (WHERE status = 'ABORTED'))
			FROM eval_tasks t WHERE t.job_id = j.job_id
		)) ORDER BY j.created_at DESC), '[]'::jsonb)
		FROM (
			SELECT j.* FROM eval_jobs j WHERE NOT j.is_sealed
				AND ($1 = '' OR j.status = $1)
				AND ($2 = '' OR j.dataset_version = $2)
				AND ($3 = '' OR j.config_version = $3)
			ORDER BY j.created_at DESC LIMIT $4
		) j`, q.Get("status"), q.Get("dataset_version"), q.Get("config_version"), limit).Scan(&data)
	writeResult(w, data, err)
}

func (j Jobs) getJobArtifact(w http.ResponseWriter, r *http.Request) {
	ctx, id := r.Context(), r.PathValue("id")
	if _, err := j.visibleTrials(ctx, id); err != nil {
		writeResult(w, nil, err)
		return
	}
	q := r.URL.Query()
	caseID := q.Get("case_id")
	if caseID == "" {
		writeResult(w, nil, invalidInput("case_id required"))
		return
	}
	trial := 0
	if q.Has("trial_idx") {
		n, err := strconv.Atoi(q.Get("trial_idx"))
		if err != nil || n < 0 {
			writeResult(w, nil, invalidInput("trial_idx must be a non-negative integer"))
			return
		}
		trial = n
	}
	var ref string
	err := j.Store.DB.QueryRow(ctx, `SELECT coalesce(artifacts_ref, '') FROM eval_results
		WHERE job_id = $1 AND case_id = $2 AND trial_idx = $3`, id, caseID, trial).Scan(&ref)
	if err != nil {
		writeResult(w, nil, err)
		return
	}
	if !strings.HasPrefix(ref, "artifacts/") || strings.Contains(ref, "..") {
		writeResult(w, nil, storage.ErrNotFound)
		return
	}
	raw, err := j.Objects.Get(ctx, ref)
	if err != nil {
		writeResult(w, nil, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(raw)
}

func (j Jobs) putDataset(w http.ResponseWriter, r *http.Request) {
	key, err := DatasetKey(r.PathValue("version"))
	if err != nil {
		writeResult(w, nil, invalidInput(err.Error()))
		return
	}
	var d protocol.Dataset
	if err := platform.DecodeJSONLimit(r, &d, platform.LargeMaxBodyBytes); err != nil {
		platform.WriteDecodeError(w, err, err.Error())
		return
	}
	if err := ValidateDataset(d); err != nil {
		writeResult(w, nil, err)
		return
	}
	raw, err := json.Marshal(d)
	if err == nil {
		err = j.Objects.Create(r.Context(), key, raw)
	}
	writeResult(w, d, err)
}

func (j Jobs) getDataset(w http.ResponseWriter, r *http.Request) {
	d, err := j.Dataset(r.Context(), r.PathValue("version"))
	writeResult(w, d, err)
}

func (j Jobs) datasetSummary(w http.ResponseWriter, r *http.Request) {
	version := r.PathValue("version")
	d, err := j.Dataset(r.Context(), version)
	writeResult(w, SummarizeDataset(version, d), err)
}

func (j Jobs) getConfig(w http.ResponseWriter, r *http.Request) {
	cfg, err := configcenter.Get(r.Context(), j.Etcd, r.PathValue("version"))
	writeResult(w, cfg, err)
}

func (j Jobs) putConfig(w http.ResponseWriter, r *http.Request) {
	var cfg protocol.ConfigEnvelope
	if err := platform.DecodeJSON(r, &cfg); err != nil {
		platform.WriteDecodeError(w, err, err.Error())
		return
	}
	writeResult(w, cfg, configcenter.Put(r.Context(), j.Etcd, r.PathValue("version"), cfg))
}

func (j Jobs) submitJob(w http.ResponseWriter, r *http.Request) {
	var req struct {
		SubmitOptions
		Dataset string `json:"dataset_version"`
		Config  string `json:"config_version"`
	}
	if err := platform.DecodeJSON(r, &req); err != nil {
		platform.WriteDecodeError(w, err, err.Error())
		return
	}
	id, err := j.SubmitWithOptions(r.Context(), req.Dataset, req.Config, req.SubmitOptions)
	writeResult(w, map[string]string{"job_id": id}, err)
}

func (j Jobs) getJob(w http.ResponseWriter, r *http.Request) {
	if _, err := j.visibleTrials(r.Context(), r.PathValue("id")); err != nil {
		writeResult(w, nil, err)
		return
	}
	var data json.RawMessage
	err := j.Store.DB.QueryRow(r.Context(), `
		SELECT to_jsonb(j) || jsonb_build_object(
			'results', coalesce((
				SELECT jsonb_agg(
					to_jsonb(r) || jsonb_strip_nulls(jsonb_build_object('code_result', t.step_context_json->'code_result'))
					ORDER BY r.case_id, r.trial_idx
				)
				FROM eval_results r
				JOIN eval_tasks t USING (job_id, case_id, trial_idx)
				WHERE r.job_id = j.job_id
			), '[]'::jsonb),
			'progress', coalesce((
				SELECT jsonb_object_agg(status, n)
				FROM (SELECT status, count(*) AS n FROM eval_tasks WHERE job_id = j.job_id GROUP BY status) counts
			), '{}'::jsonb)
		)
		FROM eval_jobs j
		WHERE j.job_id = $1`, r.PathValue("id")).Scan(&data)
	writeResult(w, data, err)
}

func (j Jobs) submitAB(w http.ResponseWriter, r *http.Request) {
	var req struct {
		SubmitOptions
		Dataset   string `json:"dataset_version"`
		Baseline  string `json:"baseline_config"`
		Candidate string `json:"candidate_config"`
	}
	if err := platform.DecodeJSON(r, &req); err != nil {
		platform.WriteDecodeError(w, err, err.Error())
		return
	}
	ids, err := j.submit(r.Context(), req.Dataset, req.SubmitOptions, req.Baseline, req.Candidate)
	if err != nil {
		writeResult(w, nil, err)
		return
	}
	writeResult(w, map[string]string{"baseline_job_id": ids[0], "candidate_job_id": ids[1]}, nil)
}

func (j Jobs) compareJobs(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	result, err := j.compare(r.Context(), query.Get("a"), query.Get("b"))
	writeResult(w, result, err)
}
