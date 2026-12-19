package benchmark

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
)

func clickHouseString(value string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, "'", "''").Replace(value) + "'"
}

func traceQuery(q url.Values, slowMS int64) (string, error) {
	limit, err := platform.QueryLimit(q, "limit", 50, 200)
	if err != nil {
		return "", err
	}
	window, err := platform.QueryLimit(q, "window_seconds", 86400, 2592000)
	if err != nil {
		return "", err
	}
	switch q.Get("cohort") {
	case "", "control", "candidate":
	default:
		return "", invalidInput("cohort must be control or candidate")
	}

	var filters []string
	for _, name := range []string{"trace_id", "release_id", "cohort", "config_version"} {
		if value := q.Get(name); value != "" {
			filters = append(filters, name+" = "+clickHouseString(value))
		}
	}
	if bad := q.Get("only_bad"); bad == "true" || bad == "1" {
		if slowMS <= 0 {
			slowMS = 1000
		}
		filters = append(filters, fmt.Sprintf(`(error_type != '' OR status = 'error' OR latency_ms >= %d
			OR loop_detected = 1 OR semantic_fail = 1
			OR (signal_type != '' AND signal_value <= 0 AND lower(signal_type) NOT IN ('thumbs_up', 'positive', 'like'))
			OR arrayExists(x -> JSONExtractString(x,'error_type') != '' OR JSONExtractInt(x,'status') >= 400, JSONExtractArrayRaw(tools)))`, slowMS))
	}
	where := ""
	if len(filters) > 0 {
		where = "WHERE " + strings.Join(filters, " AND ")
	}
	return fmt.Sprintf(`
WITH now() - INTERVAL %d SECOND AS cutoff
SELECT *
FROM (
	WITH (t.occurred_at, t.event_id) AS event_order,
	     t.event_type = 'request_finished' AS agent,
	     t.event_type = 'feedback' AS feedback
	SELECT trace_id, maxIf(t.occurred_at, agent) AS occurred_at,
		argMaxIf(t.session_id, event_order, agent) AS session_id,
		argMaxIf(t.release_id, event_order, agent) AS release_id,
		argMaxIf(t.cohort, event_order, agent) AS cohort,
		argMaxIf(t.stage, event_order, agent) AS stage,
		argMaxIf(t.config_version, event_order, agent) AS config_version,
		argMaxIf(t.status, event_order, agent) AS status,
		argMaxIf(t.error_type, event_order, agent) AS error_type,
		argMaxIf(t.latency_ms, event_order, agent) AS latency_ms,
		argMaxIf(t.ttft_ms, event_order, agent) AS ttft_ms,
		argMaxIf(t.input, event_order, agent) AS input,
		argMaxIf(tuple(t.input_ref), event_order, agent).1 AS input_ref,
		argMaxIf(t.output, event_order, agent) AS output,
		argMaxIf(tuple(t.output_ref), event_order, agent).1 AS output_ref,
		argMaxIf(t.tools, event_order, agent) AS tools,
		argMaxIf(t.recording_set_id, event_order, agent) AS recording_set_id,
		argMaxIf(t.signal_type, event_order, feedback) AS signal_type,
		argMaxIf(t.signal_value, event_order, feedback) AS signal_value,
		argMaxIf(t.correction_text, event_order, feedback) AS correction_text,
		greatest(argMaxIf(t.loop_detected, event_order, agent), argMaxIf(t.loop_detected, event_order, feedback)) AS loop_detected
	FROM traces t
	WHERE t.occurred_at >= cutoff
	GROUP BY trace_id
	HAVING countIf(agent) > 0
) AS requests
LEFT JOIN (
	SELECT trace_id, argMax(e.semantic_score, e.evaluated_at) AS semantic_score,
		argMax(e.semantic_fail, e.evaluated_at) AS semantic_fail,
		argMax(e.rubric_results, e.evaluated_at) AS rubric_results,
		max(e.evaluated_at) AS evaluated_at
	FROM trace_evaluations e WHERE e.evaluated_at >= cutoff GROUP BY trace_id
) AS evaluations USING (trace_id)
%s
ORDER BY occurred_at DESC LIMIT %d
SETTINGS join_use_nulls = 1
FORMAT JSONEachRow`, window, where, limit), nil
}

func (s *Service) listTraces(w http.ResponseWriter, r *http.Request) {
	if s.ClickHouse == nil {
		platform.WriteError(w, http.StatusServiceUnavailable, "ClickHouse unavailable")
		return
	}
	query, err := traceQuery(r.URL.Query(), s.SlowThresholdMS)
	if err != nil {
		platform.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	rows := []map[string]any{}
	err = s.ClickHouse.QueryJSONEachRow(r.Context(), query, func(line []byte) error {
		var row map[string]any
		if err := json.Unmarshal(line, &row); err != nil {
			return err
		}
		for _, name := range []string{"input", "output", "correction_text"} {
			if text, ok := row[name].(string); ok {
				preview := []rune(MaskPII(text))
				row[name] = string(preview[:min(2048, len(preview))])
			}
		}
		rows = append(rows, row)
		return nil
	})
	writeResult(w, rows, err)
}
