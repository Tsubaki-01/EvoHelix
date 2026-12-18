CREATE TABLE IF NOT EXISTS traces (
 event_id String, trace_id String, occurred_at DateTime64(3, 'UTC'), event_type LowCardinality(String),
 session_id String, tool_name String, error_type String, latency_ms UInt64, ttft_ms UInt64,
 config_version String, input String, input_ref Nullable(String), input_state String, original_length UInt64,
 output String DEFAULT '', output_ref Nullable(String), output_state String DEFAULT '',
 tools String, status String, recording_set_id String DEFAULT '', release_id String DEFAULT '',
 cohort String DEFAULT '', stage UInt8 DEFAULT 0,
 signal_type LowCardinality(String) DEFAULT '', signal_value Float64 DEFAULT 0,
 correction_text String DEFAULT '', loop_detected UInt8 DEFAULT 0
) ENGINE=MergeTree
PARTITION BY toYYYYMM(occurred_at)
ORDER BY (toDate(occurred_at),trace_id,event_id)
TTL toDateTime(occurred_at) + INTERVAL 30 DAY DELETE;

CREATE TABLE IF NOT EXISTS trace_evaluations (
 trace_id String, config_version String, release_id String DEFAULT '', cohort String DEFAULT '',
 stage UInt8 DEFAULT 0, semantic_score Float64, semantic_fail UInt8 DEFAULT 0,
 rubric_results String DEFAULT '[]', evaluated_at DateTime64(3, 'UTC')
) ENGINE=MergeTree
PARTITION BY toYYYYMM(evaluated_at)
ORDER BY (toDate(evaluated_at), config_version, trace_id)
TTL toDateTime(evaluated_at) + INTERVAL 30 DAY DELETE;
