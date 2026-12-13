CREATE TABLE IF NOT EXISTS traces (
 event_id String, trace_id String, occurred_at DateTime64(3, 'UTC'), event_type LowCardinality(String),
 session_id String, tool_name String, error_type String, latency_ms UInt64, ttft_ms UInt64,
 config_version String, input String, input_ref Nullable(String), input_state String, original_length UInt64,
 tools String, status String, recording_set_id String DEFAULT '', release_id String DEFAULT '',
 cohort String DEFAULT '', stage UInt8 DEFAULT 0
) ENGINE=MergeTree
PARTITION BY toYYYYMM(occurred_at)
ORDER BY (toDate(occurred_at),trace_id,event_id)
TTL toDateTime(occurred_at) + INTERVAL 30 DAY DELETE;
