package release

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/protocol"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	routeOwnershipLockID = 381770

	releaseColumns = `
		release_id, parent_version, config_version, dataset_version, primary_metric,
		status, baseline_job_id, candidate_job_id, canary_ratio, generation,
		applied_revision, started_at, checked_at, slow_hits, options, gateway_instances,
		coalesce(sealed_dataset_version, ''), coalesce(sealed_baseline_job_id::text, ''), coalesce(sealed_candidate_job_id::text, '')`
)

type releaseStore struct {
	db *pgxpool.Pool
}

func scanRelease(row pgx.Row) (Release, error) {
	var r Release
	err := row.Scan(
		&r.ID, &r.Parent, &r.Candidate, &r.Dataset, &r.Primary,
		&r.Status, &r.BaselineJob, &r.CandidateJob, &r.Ratio, &r.Generation,
		&r.Revision, &r.Started, &r.Checked, &r.Hits, &r.Options, &r.Participants,
		&r.SealedDataset, &r.SealedBaselineJob, &r.SealedCandidateJob,
	)
	r.Options = r.Options.withDefaults()
	return r, err
}

func insertJobPair(ctx context.Context, tx pgx.Tx, dataset, parent, candidate string, caseCount int, opts Options, sealed bool) (string, string, error) {
	baseJobID, candJobID := uuid.NewString(), uuid.NewString()
	abort := cmp.Or(opts.EarlyAbort, &protocol.EarlyAbortPolicy{})
	for _, pair := range []struct{ id, ver string }{{baseJobID, parent}, {candJobID, candidate}} {
		if _, err := tx.Exec(ctx,
			`INSERT INTO eval_jobs (job_id, dataset_version, config_version, case_count, trials_per_case, is_sealed, early_abort)
			 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			pair.id, dataset, pair.ver, caseCount, opts.TrialsPerCase, sealed, abort); err != nil {
			return "", "", err
		}
	}
	return baseJobID, candJobID, nil
}

func (s releaseStore) createReleaseWithJobs(ctx context.Context, dataset, sealedDataset, parent, candidate, metric, baseJobID, candJobID string, caseCount int, opts Options, instances []string) (string, error) {
	releaseID := uuid.NewString()
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		if baseJobID == "" {
			var err error
			baseJobID, candJobID, err = insertJobPair(ctx, tx, dataset, parent, candidate, caseCount, opts, false)
			if err != nil {
				return err
			}
		} else {
			var matched int
			err := tx.QueryRow(ctx, `
				SELECT count(*) FROM eval_jobs
				WHERE NOT is_sealed AND status IN ('PENDING', 'RUNNING', 'COMPLETED')
				  AND dataset_version = $1 AND trials_per_case = $6
				  AND ((job_id = $2 AND config_version = $3) OR (job_id = $4 AND config_version = $5))`,
				dataset, baseJobID, parent, candJobID, candidate, opts.TrialsPerCase).Scan(&matched)
			if err != nil {
				return err
			}
			if matched != 2 {
				return invalidInput("visible job pair does not match release")
			}
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO config_releases (
				release_id, parent_version, config_version, dataset_version, primary_metric,
				status, baseline_job_id, candidate_job_id, options, gateway_instances, sealed_dataset_version
			) VALUES ($1, $2, $3, $4, $5, 'GATE_PENDING', $6, $7, $8, $9, $10)`,
			releaseID, parent, candidate, dataset, metric, baseJobID, candJobID, opts, instances, sealedDataset)
		return err
	})
	return releaseID, err
}

const publicReleaseJSON = `to_jsonb(c) - 'sealed_baseline_job_id' - 'sealed_candidate_job_id'
	#- '{sealed_gate_result,job_pair}' || jsonb_build_object(
		'history', coalesce((
			SELECT jsonb_agg(to_jsonb(h) ORDER BY generation)
			FROM release_history h
			WHERE h.release_id = c.release_id
		), '[]'::jsonb)
	)`

func (s releaseStore) releaseJSON(ctx context.Context, id string) (json.RawMessage, error) {
	var row json.RawMessage
	err := s.db.QueryRow(ctx, `SELECT `+publicReleaseJSON+` FROM config_releases c
		WHERE c.release_id = $1`, id).Scan(&row)
	return row, err
}

func (s releaseStore) listReleases(ctx context.Context, status string, limit int) (json.RawMessage, error) {
	var rows json.RawMessage
	err := s.db.QueryRow(ctx, `
		SELECT coalesce(jsonb_agg(`+publicReleaseJSON+` ORDER BY c.created_at DESC), '[]'::jsonb)
		FROM (
			SELECT c.* FROM config_releases c
			WHERE ($1 = '' OR c.status = $1)
			ORDER BY c.created_at DESC LIMIT $2
		) c`, status, limit).Scan(&rows)
	return rows, err
}

const pendingVisibleGate = `
		FROM config_releases c
		WHERE status = 'GATE_PENDING'
		  AND gate_result->'job_pair' IS DISTINCT FROM jsonb_build_array(baseline_job_id, candidate_job_id)
		  AND (SELECT count(*) FROM eval_jobs j WHERE j.job_id IN (c.baseline_job_id, c.candidate_job_id) AND j.status = 'COMPLETED') = 2`

func (s releaseStore) nextVisibleGate(ctx context.Context) (id, dataset, sealed string, err error) {
	err = s.db.QueryRow(ctx, `SELECT release_id, dataset_version, coalesce(sealed_dataset_version, '')`+pendingVisibleGate+`
		ORDER BY release_id LIMIT 1`).Scan(&id, &dataset, &sealed)
	return
}

func lockVisibleGate(ctx context.Context, tx pgx.Tx, id string) (Release, error) {
	return scanRelease(tx.QueryRow(ctx, `SELECT `+releaseColumns+pendingVisibleGate+`
			AND release_id = $1 FOR UPDATE SKIP LOCKED`, id))
}

const pendingSealedGate = `
		FROM config_releases c
		WHERE status = 'SEALED_GATE_PENDING'
		  AND sealed_gate_result->'job_pair' IS DISTINCT FROM jsonb_build_array(sealed_baseline_job_id, sealed_candidate_job_id)
		  AND (SELECT count(*) FROM eval_jobs j
		       WHERE j.job_id IN (c.sealed_baseline_job_id, c.sealed_candidate_job_id) AND j.status = 'COMPLETED') = 2`

func (s releaseStore) nextSealedGate(ctx context.Context) (id, sealed string, err error) {
	err = s.db.QueryRow(ctx, `SELECT release_id, sealed_dataset_version`+pendingSealedGate+`
		ORDER BY (sealed_gate_result->>'status' IS NOT NULL), release_id LIMIT 1`).Scan(&id, &sealed)
	return
}

func lockSealedGate(ctx context.Context, tx pgx.Tx, id string) (Release, protocol.GateResult, error) {
	var rel Release
	var visible protocol.GateResult
	err := tx.QueryRow(ctx, `
			SELECT release_id, sealed_dataset_version, sealed_baseline_job_id, sealed_candidate_job_id, options, gate_result, primary_metric, candidate_job_id`+pendingSealedGate+`
			AND release_id = $1 FOR UPDATE SKIP LOCKED`, id).Scan(&rel.ID, &rel.SealedDataset, &rel.SealedBaselineJob, &rel.SealedCandidateJob, &rel.Options, &visible, &rel.Primary, &rel.CandidateJob)
	return rel, visible, err
}

func startSealedGate(ctx context.Context, tx pgx.Tx, rel Release, gate protocol.GateResult, caseCount int) error {
	baseID, candID, err := insertJobPair(ctx, tx, rel.SealedDataset, rel.Parent, rel.Candidate, caseCount, rel.Options, true)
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

func saveVisibleGate(ctx context.Context, tx pgx.Tx, id string, gate protocol.GateResult) error {
	_, err := tx.Exec(ctx, `
			UPDATE config_releases
			SET status      = $2,
			    gate_result = $3::jsonb || jsonb_build_object('job_pair', jsonb_build_array(baseline_job_id, candidate_job_id))
			WHERE release_id = $1`, id, gate.Status, gate)
	return err
}

func saveSealedGate(ctx context.Context, tx pgx.Tx, id string, gate protocol.SealedGateResult) error {
	_, err := tx.Exec(ctx, `
			UPDATE config_releases
			SET status = $2,
			    sealed_gate_result = $3::jsonb || jsonb_build_object('job_pair', jsonb_build_array(sealed_baseline_job_id, sealed_candidate_job_id))
			WHERE release_id = $1`, id, gate.Status, gate)
	return err
}

func (s releaseStore) loadJobResults(ctx context.Context, tx pgx.Tx, jobID string) ([]protocol.EvalResult, error) {
	rows, err := tx.Query(ctx, `
		SELECT case_id, passed, execution_error, token_usage, tool_call_count, tool_error_count,
		       latency_ms, sources, judge_required, judge_score, trial_idx, cost_micros, safety_veto
		FROM eval_results
		WHERE job_id = $1`, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []protocol.EvalResult
	for rows.Next() {
		var r protocol.EvalResult
		if err := rows.Scan(&r.CaseID, &r.Passed, &r.ExecutionError, &r.TokenUsage, &r.ToolCallCount, &r.ToolErrorCount,
			&r.LatencyMS, &r.Sources, &r.JudgeRequired, &r.JudgeScore, &r.TrialIdx, &r.CostMicros, &r.SafetyVeto); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s releaseStore) loadJobPair(ctx context.Context, tx pgx.Tx, baseID, candID string) ([]protocol.EvalResult, []protocol.EvalResult, error) {
	base, err := s.loadJobResults(ctx, tx, baseID)
	if err != nil {
		return nil, nil, err
	}
	cand, err := s.loadJobResults(ctx, tx, candID)
	return base, cand, err
}

func (s releaseStore) listActiveReleases(ctx context.Context) ([]Release, error) {
	rows, err := s.db.Query(ctx, `
		SELECT `+releaseColumns+`
		FROM config_releases
		WHERE status IN ('READY_FOR_CANARY', 'CANARY', 'ACTIVATING', 'ROLLING_BACK')
		ORDER BY (status <> 'READY_FOR_CANARY') DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Release
	for rows.Next() {
		rel, err := scanRelease(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rel)
	}
	return out, rows.Err()
}

func (s releaseStore) findReleaseID(ctx context.Context, dataset, parent, candidate string) (string, error) {
	var id string
	err := s.db.QueryRow(ctx, `
        SELECT release_id FROM config_releases
        WHERE dataset_version = $1 AND parent_version = $2 AND config_version = $3
        ORDER BY created_at DESC, release_id DESC
        LIMIT 1`, dataset, parent, candidate).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return id, err
}

func (s releaseStore) getRelease(ctx context.Context, id string) (Release, error) {
	return scanRelease(s.db.QueryRow(ctx, `SELECT `+releaseColumns+` FROM config_releases WHERE release_id = $1`, id))
}

// checkConvergence verifies whether every participating gateway has installed
// rel.Generation's etcd revision. Once all gateways confirm, CANARY starts its
// observation clock, and ACTIVATING/ROLLING_BACK transition to ACTIVE/ROLLED_BACK.
func (s releaseStore) checkConvergence(ctx context.Context, rel *Release, participants []string) (appliedAt time.Time, err error) {
	err = pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		var targetRev int64
		if err := tx.QueryRow(ctx,
			`SELECT applied_at, revision FROM release_history WHERE generation = $1`,
			rel.Generation).Scan(&appliedAt, &targetRev); err != nil {
			return err
		}

		var confirmedCount int
		var maxChangedAt *time.Time
		if err := tx.QueryRow(ctx, `
			SELECT count(instance), max(changed_at)
			FROM gateway_current_route
			WHERE revision = $1 AND instance = ANY($2)`,
			targetRev, participants).Scan(&confirmedCount, &maxChangedAt); err != nil {
			return err
		}

		var readyAt *time.Time
		if confirmedCount > 0 && confirmedCount == len(participants) && maxChangedAt != nil {
			t := appliedAt
			if maxChangedAt.After(t) {
				t = *maxChangedAt
			}
			readyAt = &t
		}

		nextStatus := rel.Status
		if readyAt != nil {
			switch rel.Status {
			case "ACTIVATING":
				nextStatus = "ACTIVE"
			case "ROLLING_BACK":
				nextStatus = "ROLLED_BACK"
			}
		}

		sameStart := rel.Started == readyAt || (rel.Started != nil && readyAt != nil && rel.Started.Equal(*readyAt))
		if sameStart && rel.Status == nextStatus && slices.Equal(rel.Participants, participants) {
			return nil
		}
		if _, err := tx.Exec(ctx, `
			UPDATE config_releases
			SET started_at = $2, status = $3, gateway_instances = $4
			WHERE generation = $1 AND status IN ('CANARY', 'ACTIVATING', 'ROLLING_BACK')`,
			rel.Generation, readyAt, nextStatus, participants); err != nil {
			return err
		}
		rel.Started, rel.Status, rel.Participants = readyAt, nextStatus, slices.Clone(participants)

		if readyAt != nil {
			_, err = tx.Exec(ctx,
				`UPDATE release_history SET confirmed_at = $2 WHERE generation = $1 AND confirmed_at IS NULL`,
				rel.Generation, *readyAt)
		}
		return err
	})
	return appliedAt, err
}

func (s releaseStore) recordDecision(
	ctx context.Context,
	rel Release,
	currentStable string,
	rollback bool,
	reason string,
	obs Observation,
	participants []string,
) error {
	return pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, routeOwnershipLockID); err != nil {
			return err
		}

		var busy bool
		if err := tx.QueryRow(ctx, `
			SELECT EXISTS(SELECT 1 FROM release_history WHERE revision IS NULL)
			    OR EXISTS(SELECT 1 FROM config_releases WHERE status IN ('CANARY', 'ACTIVATING', 'ROLLING_BACK') AND release_id <> $1)`,
			rel.ID).Scan(&busy); err != nil {
			return err
		}
		if busy {
			if rollback {
				return errStageMismatch
			}
			return nil
		}

		if currentStable != rel.Parent {
			if rel.Status == "READY_FOR_CANARY" {
				_, err := tx.Exec(ctx,
					`UPDATE config_releases SET status = 'SUPERSEDED', status_reason = $2 WHERE release_id = $1 AND status = 'READY_FOR_CANARY'`,
					rel.ID, fmt.Sprintf("parent %s replaced by %s", rel.Parent, currentStable))
				return err
			}
			return fmt.Errorf("parent %s is no longer stable (%s)", rel.Parent, currentStable)
		}

		// Before advancing an active CANARY tier, re-verify no gateway fell behind and no slow hit is pending.
		if !rollback && rel.Status == "CANARY" {
			if len(participants) == 0 {
				return nil
			}
			var drifted bool
			if err := tx.QueryRow(ctx, `
				SELECT EXISTS(
					SELECT 1
					FROM unnest($1::text[]) AS participant
					LEFT JOIN gateway_current_route g ON g.instance = participant
					WHERE g.revision IS DISTINCT FROM $2 OR g.changed_at > $3
				)`, participants, rel.Revision, rel.Started).Scan(&drifted); err != nil || drifted {
				return err
			}
		}

		nextRatio := nextStage(rel.Ratio)
		nextStatus := "CANARY"
		route := protocol.RouteConfig{Release: rel.ID, Stable: rel.Parent, Candidate: rel.Candidate, Ratio: nextRatio}
		if rollback {
			nextStatus = "ROLLING_BACK"
			nextRatio = 0
			route.Candidate = ""
			route.Ratio = 0
		} else if nextRatio == 100 {
			nextStatus = "ACTIVATING"
			route.Stable = rel.Candidate
			route.Candidate = ""
			route.Ratio = 0
		}

		if err := tx.QueryRow(ctx, `SELECT nextval('route_generations')`).Scan(&route.Generation); err != nil {
			return err
		}

		var rollbackReason *string
		if rollback {
			rollbackReason = &reason
		}
		cmd, err := tx.Exec(ctx, `
			UPDATE config_releases
			SET status           = $2,
			    canary_ratio     = $3,
			    generation       = $4,
			    rollback_reason  = $5,
			    applied_revision = NULL,
			    started_at       = NULL,
			    slow_hits        = 0,
			    checked_at       = NULL,
			    gateway_instances = $9
			WHERE release_id = $1 AND status = $6 AND generation = $7 AND canary_ratio = $8
			  AND ($10 OR slow_hits = 0)`,
			rel.ID, nextStatus, nextRatio, route.Generation, rollbackReason,
			rel.Status, rel.Generation, rel.Ratio, participants, rollback)
		if err != nil {
			return err
		}
		if cmd.RowsAffected() == 0 {
			if rollback {
				return errStageMismatch
			}
			return nil
		}

		_, err = tx.Exec(ctx,
			`INSERT INTO release_history (generation, release_id, target, reason, observations) VALUES ($1, $2, $3, $4, $5)`,
			route.Generation, rel.ID, route, reason, obs)
		return err
	})
}

func (s releaseStore) nextPendingRoute(ctx context.Context) (*protocol.RouteConfig, error) {
	var route protocol.RouteConfig
	err := s.db.QueryRow(ctx, `SELECT target FROM release_history WHERE revision IS NULL ORDER BY generation LIMIT 1`).Scan(&route)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return &route, err
}

func (s releaseStore) markRouteApplied(ctx context.Context, generation, revision int64) error {
	return pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		cmd, err := tx.Exec(ctx,
			`UPDATE release_history SET applied_at = clock_timestamp(), revision = $2 WHERE generation = $1 AND revision IS NULL`,
			generation, revision)
		if err != nil || cmd.RowsAffected() == 0 {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE config_releases SET applied_revision = $2 WHERE generation = $1`, generation, revision)
		return err
	})
}

func (s releaseStore) updateSlowCheck(ctx context.Context, rel Release, hits int, checkedAt time.Time) (bool, error) {
	cmd, err := s.db.Exec(ctx, `
		UPDATE config_releases
		SET slow_hits = $2, checked_at = $3
		WHERE release_id = $1 AND generation = $4 AND checked_at IS NOT DISTINCT FROM $5`,
		rel.ID, hits, checkedAt, rel.Generation, rel.Checked)
	return cmd.RowsAffected() == 1, err
}

func (s releaseStore) hasConsecutiveFatalBuckets(ctx context.Context, releaseID string, stage int, startSec int64, participants []string) (bool, error) {
	var hit bool
	err := s.db.QueryRow(ctx, `
		SELECT count(*) = 3 FROM (
			SELECT unix_second
			FROM gateway_seconds
			WHERE release_id = $1
			  AND stage = $2
			  AND unix_second BETWEEN $3 AND $3 + 2
			  AND instance = ANY($4)
			GROUP BY unix_second
			HAVING count(*) = $5
			   AND sum(completed) >= $6
			   AND sum(failed) * 5 > sum(completed)
		) buckets`,
		releaseID, stage, startSec, participants, len(participants), fastMinSamplesPerS).Scan(&hit)
	return hit, err
}

func (s releaseStore) stageSampleCount(ctx context.Context, releaseID string, stage int, participants []string, afterUnix int64) (int64, error) {
	var total int64
	err := s.db.QueryRow(ctx, `
		SELECT coalesce(sum(completed), 0)
		FROM gateway_seconds
		WHERE release_id = $1 AND stage = $2 AND instance = ANY($3) AND unix_second > $4`,
		releaseID, stage, participants, afterUnix).Scan(&total)
	return total, err
}

func (s releaseStore) cleanupGatewaySeconds(ctx context.Context, cutoff int64) (int64, error) {
	cmd, err := s.db.Exec(ctx, `
		DELETE FROM gateway_seconds
		WHERE unix_second < $1
		  AND release_id NOT IN (
			SELECT release_id FROM config_releases
			WHERE status IN ('CANARY', 'ACTIVATING', 'ROLLING_BACK')
		  )`, cutoff)
	return cmd.RowsAffected(), err
}

func (s releaseStore) ingestGatewayReport(ctx context.Context, report protocol.GatewayReport) error {
	return pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		for _, row := range report.Rows {
			if row.Cohort != "candidate" || row.Release == "" {
				continue
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO gateway_seconds (instance, release_id, stage, unix_second, completed, failed)
				VALUES ($1, $2, $3, $4, $5, $6)
				ON CONFLICT DO NOTHING`,
				report.Instance, row.Release, row.Stage, row.Unix, row.Completed, row.Failed); err != nil {
				return err
			}
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO gateway_current_route (instance, incarnation, revision)
			VALUES ($1, $2, $3)
			ON CONFLICT (instance) DO UPDATE
			SET incarnation = excluded.incarnation,
			    revision    = excluded.revision,
			    changed_at  = clock_timestamp()
			WHERE (gateway_current_route.incarnation, gateway_current_route.revision)
			   <> (excluded.incarnation, excluded.revision)`,
			report.Instance, report.Incarnation, report.Revision)
		return err
	})
}
