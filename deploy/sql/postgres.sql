-- EvoHelix OLTP Schema (PostgreSQL)
-- Strong-consistency state machine for distributed evaluation, results, and canary releases.

CREATE TABLE IF NOT EXISTS eval_jobs (
    job_id          text        PRIMARY KEY,
    dataset_version text        NOT NULL,
    config_version  text        NOT NULL,
    status          text        NOT NULL DEFAULT 'PENDING',
    case_count      integer     NOT NULL,
    summary         jsonb       NOT NULL DEFAULT '{}',
    created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS eval_tasks (
    task_id           text        PRIMARY KEY,
    job_id            text        NOT NULL REFERENCES eval_jobs (job_id),
    case_id           text        NOT NULL,
    current_step      integer     NOT NULL DEFAULT 0,
    step_context_json jsonb       NOT NULL DEFAULT '{}',
    case_json         jsonb       NOT NULL DEFAULT '{}',
    status            text        NOT NULL DEFAULT 'PENDING',
    worker_id         text,
    attempt_id        bigint      NOT NULL DEFAULT 0,
    retries           integer     NOT NULL DEFAULT 0,
    first_started     timestamptz,
    lease_expire_at   timestamptz,
    heartbeat_at      timestamptz,
    wait_id           text,
    wait_request      jsonb,
    wait_deadline     timestamptz,
    published         boolean     NOT NULL DEFAULT false,
    UNIQUE (job_id, case_id)
);

CREATE INDEX IF NOT EXISTS idx_eval_tasks_pending
    ON eval_tasks (task_id)
    WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_eval_tasks_status_lease
    ON eval_tasks (status, lease_expire_at);

CREATE INDEX IF NOT EXISTS idx_eval_tasks_unpublished
    ON eval_tasks (wait_deadline)
    WHERE status = 'WAITING_LLM' AND NOT published;

CREATE TABLE IF NOT EXISTS eval_results (
    job_id           text             NOT NULL REFERENCES eval_jobs (job_id),
    case_id          text             NOT NULL,
    attempt_id       bigint           NOT NULL,
    passed           boolean          NOT NULL,
    tool_call_count  integer          NOT NULL DEFAULT 0,
    tool_error_count integer          NOT NULL DEFAULT 0,
    latency_ms       bigint           NOT NULL DEFAULT 0,
    token_usage      bigint           NOT NULL DEFAULT 0,
    judge_required   boolean          NOT NULL DEFAULT false,
    judge_score      double precision,
    judge_tokens     bigint           NOT NULL DEFAULT 0,
    execution_error  text             NOT NULL DEFAULT '',
    sources          jsonb            NOT NULL DEFAULT '{}',
    PRIMARY KEY (job_id, case_id)
);

CREATE SEQUENCE IF NOT EXISTS route_generations;

CREATE TABLE IF NOT EXISTS config_releases (
    release_id        text        PRIMARY KEY,
    config_version    text        NOT NULL,
    parent_version    text        NOT NULL,
    dataset_version   text        NOT NULL,
    primary_metric    text        NOT NULL,
    status            text        NOT NULL DEFAULT 'GATE_PENDING',
    status_reason     text,
    canary_ratio      integer     NOT NULL DEFAULT 0,
    baseline_job_id   text        REFERENCES eval_jobs (job_id),
    candidate_job_id  text        REFERENCES eval_jobs (job_id),
    gate_result       jsonb       NOT NULL DEFAULT '{}',
    options           jsonb       NOT NULL DEFAULT '{}',
    generation        bigint      NOT NULL DEFAULT 0,
    applied_revision  bigint,
    started_at        timestamptz,
    checked_at        timestamptz,
    slow_hits         integer     NOT NULL DEFAULT 0,
    rollback_reason   text,
    gateway_instances text[],
    created_at        timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_config_releases_one_active
    ON config_releases ((1))
    WHERE status IN ('CANARY', 'ACTIVATING', 'ROLLING_BACK');

CREATE TABLE IF NOT EXISTS release_history (
    generation   bigint      PRIMARY KEY,
    release_id   text        NOT NULL REFERENCES config_releases (release_id),
    target       jsonb       NOT NULL,
    reason       text        NOT NULL,
    observations jsonb,
    decided_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    applied_at   timestamptz,
    revision     bigint,
    confirmed_at timestamptz
);

CREATE TABLE IF NOT EXISTS gateway_seconds (
    instance    text   NOT NULL,
    release_id  text   NOT NULL,
    stage       integer NOT NULL,
    unix_second bigint NOT NULL,
    completed   bigint NOT NULL,
    failed      bigint NOT NULL,
    PRIMARY KEY (instance, release_id, stage, unix_second)
);

CREATE INDEX IF NOT EXISTS idx_gateway_seconds_unix
    ON gateway_seconds (unix_second);

CREATE TABLE IF NOT EXISTS gateway_current_route (
    instance    text        PRIMARY KEY,
    incarnation text        NOT NULL,
    revision    bigint      NOT NULL,
    changed_at  timestamptz NOT NULL DEFAULT clock_timestamp()
);
