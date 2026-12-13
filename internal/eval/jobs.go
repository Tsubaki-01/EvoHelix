package eval

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/Tsubaki-01/EvoHelix/internal/configcenter"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/Tsubaki-01/EvoHelix/internal/workflow"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// Jobs manages immutable datasets, versioned configs, and evaluation job submission.
type Jobs struct {
	Store   workflow.Store
	Objects *storage.Objects
	Etcd    *clientv3.Client
}

func DatasetKey(version string) string { return "datasets/" + version + ".json" }

func SummarizeDataset(version string, d protocol.Dataset) protocol.DatasetSummary {
	summary := protocol.DatasetSummary{
		Version:      version,
		CaseCount:    len(d.Cases),
		CaseIDs:      make([]string, len(d.Cases)),
		JudgeVersion: d.JudgeVersion,
	}
	for i, c := range d.Cases {
		summary.CaseIDs[i] = c.ID
		summary.UsesTools = summary.UsesTools || len(c.Tools) > 0
	}
	return summary
}

func ValidateDataset(d protocol.Dataset) error {
	if len(d.Cases) == 0 {
		return errors.New("dataset has no cases")
	}
	seen := make(map[string]bool, len(d.Cases))
	for _, c := range d.Cases {
		if c.ID == "" || seen[c.ID] {
			return fmt.Errorf("empty or duplicate case_id %q", c.ID)
		}
		seen[c.ID] = true
		if c.Oracle.Rubric != "" && (c.Oracle.JudgeThreshold() < 0 || c.Oracle.JudgeThreshold() > 1) {
			return fmt.Errorf("case %s: judge threshold must be in [0, 1]", c.ID)
		}
		if c.Input == "" && c.InputRef == "" {
			return fmt.Errorf("case %s requires input or input_ref", c.ID)
		}
		if len(c.Tools) > 0 && c.RecordingSetID == "" {
			return fmt.Errorf("case %s with tools requires recording_set_id", c.ID)
		}
		if c.Oracle.Pattern == "" && len(c.Oracle.Schema) == 0 && c.Oracle.Rubric == "" && c.Oracle.Expected == "" && c.Code == nil {
			return fmt.Errorf("case %s requires a scoring oracle or code check", c.ID)
		}
	}
	return nil
}

func (j Jobs) Dataset(ctx context.Context, version string) (protocol.Dataset, error) {
	raw, err := j.Objects.Get(ctx, DatasetKey(version))
	if err != nil {
		return protocol.Dataset{}, err
	}
	var d protocol.Dataset
	return d, json.Unmarshal(raw, &d)
}

func (j Jobs) Submit(ctx context.Context, datasetVersion, configVersion string) (string, error) {
	d, err := j.Dataset(ctx, datasetVersion)
	if err != nil {
		return "", err
	}
	if err := ValidateDataset(d); err != nil {
		return "", err
	}
	if _, err := configcenter.Get(ctx, j.Etcd, configVersion); err != nil {
		return "", err
	}
	jobID := uuid.NewString()
	_, err = j.Store.DB.Exec(ctx,
		`INSERT INTO eval_jobs (job_id, dataset_version, config_version, case_count) VALUES ($1, $2, $3, $4)`,
		jobID, datasetVersion, configVersion, len(d.Cases))
	return jobID, err
}

// ReconcileJobs expands PENDING jobs into eval_tasks and finalizes COMPLETED jobs.
func (j Jobs) ReconcileJobs(ctx context.Context) error {
	rows, err := j.Store.DB.Query(ctx, `SELECT job_id, dataset_version FROM eval_jobs WHERE status = 'PENDING' ORDER BY created_at LIMIT 32`)
	if err != nil {
		return err
	}
	type pendingJob struct{ id, dataset string }
	var pending []pendingJob
	for rows.Next() {
		var p pendingJob
		if err := rows.Scan(&p.id, &p.dataset); err != nil {
			rows.Close()
			return err
		}
		pending = append(pending, p)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}

	for _, job := range pending {
		d, err := j.Dataset(ctx, job.dataset)
		if err != nil {
			return err
		}
		err = pgx.BeginFunc(ctx, j.Store.DB, func(tx pgx.Tx) error {
			batch := &pgx.Batch{}
			for _, c := range d.Cases {
				batch.Queue(
					`INSERT INTO eval_tasks (task_id, job_id, case_id, case_json) VALUES ($1, $2, $3, $4) ON CONFLICT (job_id, case_id) DO NOTHING`,
					uuid.NewString(), job.id, c.ID, c)
			}
			if err := tx.SendBatch(ctx, batch).Close(); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `UPDATE eval_jobs SET status = 'RUNNING' WHERE job_id = $1 AND status = 'PENDING'`, job.id)
			return err
		})
		if err != nil {
			return err
		}
	}

	_, err = j.Store.DB.Exec(ctx, `
		WITH totals AS (
			SELECT r.job_id,
			       count(*)                                        AS completed,
			       count(*) FILTER (WHERE r.passed)                AS passed,
			       count(*) FILTER (WHERE r.execution_error <> '') AS failed
			FROM eval_results r
			JOIN eval_jobs j USING (job_id)
			WHERE j.status = 'RUNNING'
			GROUP BY r.job_id
		)
		UPDATE eval_jobs j
		SET status  = 'COMPLETED',
		    summary = jsonb_build_object(
		        'completed', totals.completed,
		        'passed', totals.passed,
		        'execution_failed', totals.failed,
		        'pass_rate', totals.passed::float8 / j.case_count
		    )
		FROM totals
		WHERE j.job_id = totals.job_id AND j.case_count = totals.completed`)
	return err
}

func writeResult(w http.ResponseWriter, body any, err error) {
	if err != nil {
		code := http.StatusBadRequest
		if errors.Is(err, platform.ErrBodyTooLarge) {
			code = http.StatusRequestEntityTooLarge
		} else if errors.Is(err, pgx.ErrNoRows) || errors.Is(err, storage.ErrNotFound) {
			code = http.StatusNotFound
		} else if errors.Is(err, storage.ErrExists) {
			code = http.StatusConflict
		}
		platform.WriteError(w, code, err.Error())
		return
	}
	platform.WriteJSON(w, http.StatusOK, body)
}

func (j Jobs) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /datasets/{version}", func(w http.ResponseWriter, r *http.Request) {
		var d protocol.Dataset
		err := platform.DecodeJSONLimit(r, &d, platform.LargeMaxBodyBytes)
		if err == nil {
			err = ValidateDataset(d)
		}
		if err == nil {
			raw, mErr := json.Marshal(d)
			if mErr != nil {
				err = mErr
			} else {
				err = j.Objects.Create(r.Context(), DatasetKey(r.PathValue("version")), raw)
			}
		}
		writeResult(w, d, err)
	})
	mux.HandleFunc("GET /datasets/{version}", func(w http.ResponseWriter, r *http.Request) {
		d, err := j.Dataset(r.Context(), r.PathValue("version"))
		writeResult(w, d, err)
	})
	mux.HandleFunc("GET /datasets/{version}/summary", func(w http.ResponseWriter, r *http.Request) {
		version := r.PathValue("version")
		d, err := j.Dataset(r.Context(), version)
		writeResult(w, SummarizeDataset(version, d), err)
	})
	mux.HandleFunc("GET /configs/{version}", func(w http.ResponseWriter, r *http.Request) {
		cfg, err := configcenter.Get(r.Context(), j.Etcd, r.PathValue("version"))
		writeResult(w, cfg, err)
	})
	mux.HandleFunc("PUT /configs/{version}", func(w http.ResponseWriter, r *http.Request) {
		var cfg protocol.ConfigEnvelope
		err := platform.DecodeJSON(r, &cfg)
		if err == nil {
			err = configcenter.Put(r.Context(), j.Etcd, r.PathValue("version"), cfg)
		}
		writeResult(w, cfg, err)
	})
	mux.HandleFunc("POST /jobs", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Dataset string `json:"dataset_version"`
			Config  string `json:"config_version"`
		}
		if err := platform.DecodeJSON(r, &req); err != nil {
			writeResult(w, nil, err)
			return
		}
		id, err := j.Submit(r.Context(), req.Dataset, req.Config)
		writeResult(w, map[string]string{"job_id": id}, err)
	})
	mux.HandleFunc("GET /jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		var data json.RawMessage
		err := j.Store.DB.QueryRow(r.Context(), `
			SELECT to_jsonb(j) || jsonb_build_object(
				'results', coalesce((
					SELECT jsonb_agg(
						to_jsonb(r) || jsonb_strip_nulls(jsonb_build_object('code_result', nullif(t.step_context_json->>'code_output', '')::jsonb))
						ORDER BY r.case_id
					)
					FROM eval_results r
					JOIN eval_tasks t USING (job_id, case_id)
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
	})
	return mux
}
