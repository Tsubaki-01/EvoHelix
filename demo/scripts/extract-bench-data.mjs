import assert from 'node:assert/strict';
import { existsSync, readFileSync, writeFileSync, mkdirSync } from 'node:fs';
import { resolve, relative, join, dirname, sep } from 'node:path';
import { fileURLToPath } from 'node:url';

const demo = fileURLToPath(new URL('../', import.meta.url));
const repo = resolve(demo, '..');
const results = join(repo, 'bench/results');
const dest = join(demo, 'src/data/benchData.generated.json');
const strict = process.argv.includes('--strict');
const ids = {
  micro: 'm0-20261219-181510-90d8ce',
  ceiling: 'm1-20261219-182330-136e51',
  paired: 'm1-20261219-182330-136e51',
  middle: 'm1-20261219-183728-b2b2e0',
  capture: 'm2-20261219-184950-9d2637',
  regression: 'm3-20261219-200535-8bc226',
  proxy: 'm3-20261219-200535-8bc226',
  proxyBefore: 'm3-20261128-123132-47aa68',
  isolation: 'm4-20261128-123514-bd2bc3',
  quota: 'm4-20261219-190419-19e7f3',
  scheduler: 'm5-20261219-200853-695e2a',
  sandbox: 'm6-20261219-201741-db2b56',
  canary: 'm7-20261219-201253-6c92cc',
  lineage: 'm8-20261219-194059-ec9d06',
  transportBefore: 'm1-20261128-103102-baef7c',
  captureBefore: 'm2-20261128-111442-b3e527',
};
const requiredRawPaths = [
  join(results, 'REPORT.md'),
  join(repo, 'bench/scenarios/m8_otel_trace.py'),
  ...Object.values(ids).map((id) => join(results, id)),
];
const missingRawPaths = requiredRawPaths.filter((p) => !existsSync(p));
if (missingRawPaths.length > 0) {
  if (!strict && existsSync(dest)) {
    console.log(
      `Raw bench/results runs not found locally (${missingRawPaths.length} missing); keeping committed snapshot at src/data/benchData.generated.json.`
    );
    process.exit(0);
  }
  throw new Error(
    `Missing raw benchmark artifacts required for extraction (${missingRawPaths.length} missing, e.g. ${relative(repo, missingRawPaths[0])}). Run full-scale suites via "python bench/run.py --suite m0..m8" or use the committed snapshot without --strict.`
  );
}
const audit = readFileSync(join(results, 'REPORT.md'), 'utf8');
const runs = {};
const reports = {};
// Bundle small original field selections so raw evidence opens on an offline static host.
const excerpts = {};
const pick = (row, keys) => Object.fromEntries(keys.map((key) => [key, row[key]]));
function excerpt(run, file, fields) {
  (excerpts[run] ??= {})[file] = fields;
}
function artifact(key, file) {
  const path = join(results, ids[key], file);
  const parsed = JSON.parse(readFileSync(path, 'utf8'));
  runs[key] ??= { id: ids[key], files: {} };
  runs[key].files[file] = relative(repo, path).split(sep).join('/');
  return parsed;
}
for (const key of Object.keys(ids)) {
  // The middle load level and pre-fix measurements are supporting evidence for §2/§3.
  if (!['middle', 'proxyBefore', 'isolation', 'transportBefore', 'captureBefore'].includes(key))
    assert.ok(audit.includes(ids[key]), ids[key]);
  if (key !== 'transportBefore') reports[key] = artifact(key, 'report.json');
}
const { micro, capture, regression, proxy, quota, isolation, scheduler, sandbox, canary, lineage } = reports;
const sum = (values) => values.reduce((a, b) => a + b, 0);
const range = (values) => [Math.min(...values), Math.max(...values)];
const median = (values) => {
  const sorted = [...values].sort((a, b) => a - b);
  const middle = Math.floor(sorted.length / 2);
  return sorted.length % 2 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
};
function benchSeries(name, unit) {
  return Object.entries(micro.benchmarks)
    .filter(([key]) => key.startsWith(name))
    .map(([key, row]) => ({ cpu: Number(key.split('-')[1] || 1), value: row[unit].median }))
    .sort((a, b) => a.cpu - b.cpu);
}
const m0 = {
  fair: range(benchSeries('BenchmarkFairSlotSchedulerChoose', 'ns/op').map((d) => d.value)),
  allocs: micro.benchmarks.BenchmarkFairSlotSchedulerChoose['allocs/op'].median,
  fairBytes: micro.benchmarks.BenchmarkFairSlotSchedulerChoose['B/op'].median,
  collector: micro.collector_comparison['BenchmarkCollectorOptimized-16'],
  append: benchSeries('BenchmarkWALAppend', 'MB/s'),
  replay: benchSeries('BenchmarkWALReplay', 'MB/s'),
};
const ceiling = artifact('ceiling', 'closed-loop.json');
const beforeGateway = artifact('transportBefore', 'closed-loop.json');
for (const [run, row] of [
  ['ceiling', ceiling],
  ['transportBefore', beforeGateway],
]) {
  excerpt(
    run,
    'closed-loop.json',
    pick(row, ['achieved_qps', 'completed', 'concurrency', 'errors', 'status_codes', 'latency_ms'])
  );
}
function gatewayTrial(key) {
  const { pairs } = artifact(key, 'raw.json');
  const samples = pairs.flatMap((pair) => [pair.A, pair.B]);
  const fields = ['target_qps', 'completed', 'errors', 'dropped_arrivals', 'gc_cpu_fraction'];
  excerpt(key, 'raw.json', {
    pairs: pairs.map((p) => ({
      order: p.order,
      delta_p99_ms: p.delta_p99_ms,
      A: pick(p.A, fields),
      B: pick(p.B, fields),
    })),
  });
  return {
    run: key,
    qps: reports[key].steady_target_qps,
    median: reports[key].delta_p99_ms.median,
    deltas: pairs.map((p) => p.delta_p99_ms),
    order: pairs.map((p) => p.order),
    gc: range(samples.map((p) => p.gc_cpu_fraction * 100)),
    errors: sum(samples.map((p) => p.errors)),
    dropped: sum(samples.map((p) => p.dropped_arrivals)),
    completed: sum(samples.map((p) => p.completed)),
  };
}
const m1 = {
  peak: ceiling.achieved_qps,
  errors: ceiling.errors,
  completed: ceiling.completed,
  concurrency: ceiling.concurrency,
  before: beforeGateway.achieved_qps,
  beforeConcurrency: beforeGateway.concurrency,
  before502: beforeGateway.status_codes['502'],
  beforeTotal: beforeGateway.completed,
  trials: ['paired', 'middle'].map(gatewayTrial),
};

function captureMetrics() {
  const raw = artifact('capture', 'raw.json');
  const rounds = raw.rounds.filter((r) => !r.label.endsWith('-warmup'));
  const profiles = Object.entries(raw.wal_timelines)
    .filter(([, rows]) => rows.length)
    .map(([key, rows]) => {
      const metric = (name) => rows.map((row) => row.metrics['evohelix_collector_' + name]);
      const replay = capture.checks[key + '_all_wal_replayed_without_eviction'];
      return {
        budget: metric('budget_bytes')[0],
        peak: Math.max(...metric('peak_bytes')),
        wal: Math.max(...metric('wal_bytes')),
        replayed: replay.replayed_records,
        remaining: replay.remaining_wal_bytes,
        ...capture.checks[key + '_capture'],
        drops: Math.max(...metric('dropped_total{priority="high",reason="queues_full"}')),
        key,
      };
    })
    .sort((a, b) => b.budget - a.budget);
  const before = reports.captureBefore.checks[profiles[0].key + '_capture'];
  const names = [
    'evohelix_collector_budget_bytes',
    'evohelix_collector_peak_bytes',
    'evohelix_collector_wal_bytes',
  ];
  excerpt('capture', 'raw.json', {
    events: raw.events,
    oversized: raw.oversized,
    rounds: rounds.map((r) => pick(r, ['label', 'completed', 'errors', 'ttft_ms'])),
    wal_timelines: Object.fromEntries(
      profiles.map((p) => [
        p.key,
        raw.wal_timelines[p.key].map((s) => ({ at: s.at, metrics: pick(s.metrics, names) })),
      ])
    ),
  });
  return {
    streams: capture.active_request_workers,
    requests: sum(rounds.map((r) => r.completed)),
    errors: sum(rounds.map((r) => r.errors)),
    profiles,
    before,
    pause: raw.events[1].monotonic - raw.events[0].monotonic,
    refs: raw.oversized.flatMap((row) => [
      row.input_ref,
      ...(row.tools ? JSON.parse(row.tools).map((t) => t.body_ref) : []),
    ]).filter(Boolean),
    goroutines: capture.checks[profiles[0].key + '_goroutines_drained'].counts,
    ttft50:
      rounds.find((r) => r.label === profiles[0].key).ttft_ms.p50 -
      rounds.find((r) => r.label.startsWith('off-')).ttft_ms.p50,
    ttft99: capture.delta_ttft_p99_ms,
  };
}
const m2 = captureMetrics();

// Prometheus classic histograms interpolate linearly within the containing bucket.
// Use the actual delta for all frozen replay rounds, with matched before/after populations.
function serverL1(key) {
  const { proxy_counter_diff: counters } = artifact(key, 'raw.json');
  excerpt(key, 'raw.json', {
    proxy_counter_diff: Object.fromEntries(Object.entries(counters).filter(([k]) => k.includes('tier="L1"'))),
  });
  const buckets = Object.entries(counters)
    .filter(([k]) => k.startsWith('evohelix_proxy_latency_ms_bucket{mode="replay",tier="L1"'))
    .map(([k, count]) => ({ bound: parseFloat(k.match(/le="([^"]+)"/)[1]), count }))
    .sort((a, b) => a.bound - b.bound);
  const target = counters['evohelix_proxy_latency_ms_count{mode="replay",tier="L1"}'] / 2;
  let previous = { bound: 0, count: 0 };
  for (const b of buckets) {
    if (b.count >= target)
      return (
        previous.bound + ((b.bound - previous.bound) * (target - previous.count)) / (b.count - previous.count)
      );
    previous = b;
  }
  throw Error('Missing L1 histogram for ' + key);
}
const latencies = ['proxy-64.json', 'proxy-128.json'].map((file) => {
  const { concurrency, achieved_qps, errors, latency_ms } = artifact('proxy', file);
  excerpt('proxy', file, { concurrency, achieved_qps, errors, latency_ms });
  return { concurrency, qps: achieved_qps, errors, p99: latency_ms.p99 };
});
const m3 = {
  serial: regression.serial.estimated_full_seconds,
  sample: regression.serial.measured_cases,
  cases: regression.serial.total_cases,
  direct: regression.direct_concurrent_seconds,
  replay: median(regression.replay_seconds),
  net: regression.replay_net_speedup,
  l1: serverL1('proxy'),
  l1Before: serverL1('proxyBefore'),
  load: latencies,
  writes: proxy.checks.zero_external_writes.delta,
  drift: proxy.drift,
  accepted: proxy.checks.concurrent_record_seal_no_missing.accepted_cases.length,
  variance: proxy.repeatability_pass_rate_variance,
  disagreements: proxy.response_disagreement_cases,
};
function burst(key, balancedOnly) {
  const { burst_counter_diffs: diffs } = artifact(key, 'raw.json');
  excerpt(key, 'raw.json', { burst_counter_diffs: diffs });
  const entries = (balancedOnly ? [diffs.balanced] : Object.values(diffs)).flatMap(Object.entries);
  const count = (prefix) => sum(entries.filter(([k]) => k.startsWith(prefix)).map(([, v]) => v));
  return { requests: count('evohelix_mock_requests_total{'), rejected: count('evohelix_mock_429_total{') };
}
const m4 = {
  before: burst('isolation', true),
  after: burst('quota', false),
  rpm: range(Object.values(quota.quota_windows['gpt4o-throttled']).map((w) => w.rpm_utilization_percent)),
  neighbor: quota.quota_windows['gpt4o-throttled']['vllm-qwen'].completed_qps,
  isolation: isolation.healthy_model_attenuation_percent,
  spillover: quota.healthy_model_attenuation_percent,
  fair: quota.fairness['equal-length'],
  quadrants: Object.fromEntries(
    Object.entries(quota.fairness.quadrants).filter(([, v]) => v?.completed != null)
  ),
};

function schedulerMetrics() {
  const raw = artifact('scheduler', 'raw.json');
  const event = (name) => raw.events.find((e) => e.event === name);
  const job = (name) => raw.jobs.find((j) => j.dataset_version === ids.scheduler + '-' + name);
  excerpt('scheduler', 'raw.json', {
    jobs: raw.jobs.map((j) => pick(j, ['job_id', 'dataset_version', 'case_count', 'summary'])),
    events: [
      event('t_kill'),
      { event: 't_reclaimed_claim', claim_log: event('t_reclaimed_claim').claim_log },
      {
        event: 'outbox_unpublished',
        rows: event('outbox_unpublished').rows.map((row) => pick(row, ['task_id', 'wait_id'])),
      },
    ],
  });
  const fencedCounters = scheduler.checks.late_write_fenced.counters || {};
  const fencedCount = sum(Object.values(fencedCounters));
  assert.ok(fencedCount > 0);
  return {
    leader: scheduler.checks.scheduler_handover_10s.elapsed_s,
    reclaim: scheduler.checks.kill_reclaim_10s.elapsed_s,
    stuck: scheduler.checks.pg_lease_30s.seconds,
    affected: scheduler.checks.late_write_fenced.rows_affected ?? 0,
    fenced: fencedCount,
    from: event('t_kill').attempt,
    to: event('t_reclaimed_claim').claim_log.attempt,
    sibling: event('healthy_sibling_completed').monotonic - event('t_stuck').monotonic,
    drain: job('drain').summary,
    drainCount: job('drain').case_count,
    durable: event('outbox_unpublished').rows.length,
    recovered: job('outbox').summary.completed,
    scaling: scheduler.scaling.map((s) => s.speedup),
  };
}
const m5 = schedulerMetrics();
const { cold, warm } = sandbox.sandbox;
const m6 = {
  cold: cold.acquire_histogram_ms,
  warm: warm.acquire_histogram_ms,
  coldStart: cold.startup_ms,
  warmStart: warm.startup_ms,
  cases: warm.results.length,
  conflicts: warm.cas_conflicts,
  isolate: JSON.parse(sandbox.checks.sandbox_isolation.code_result.output),
  oom: Number(sandbox.checks.sandbox_isolation.oom_execution_error.match(/exit code (\d+)/)[1]),
  orphan: sandbox.checks.orphan_cleanup.seconds,
  keda: sandbox.keda,
};
function canaryMetrics() {
  const raw = artifact('canary', 'raw.json');
  const gates = Object.entries(canary.checks).filter(([k]) =>
    /^(cost-|quality-|tool-error|p99-up|judge-)/.test(k)
  );
  const fatal = raw.rollback_history.fatal;
  const spike = raw.rollback_history['short-spike'];
  excerpt('canary', 'raw.json', {
    events: raw.events.filter((e) => ['t_inject', 'rollback_times', 'etcd_compacted'].includes(e.event)),
    rollback_history: Object.fromEntries(
      Object.entries(raw.rollback_history).map(([key, v]) => [
        key,
        { history: v.history.map((h) => pick(h, ['reason', 'decided_at', 'applied_at', 'target'])) },
      ])
    ),
  });
  const inject = raw.events.find((e) => e.event === 't_inject' && e.release === spike.release_id);
  // Short-spike assertion precedes deliberate fatal reinjection; exclude the latter's rollback.
  const spikeTrips = spike.history.filter(
    (h) =>
      Date.parse(h.decided_at) >= Date.parse(inject.timestamp) &&
      Date.parse(h.decided_at) < Date.parse(inject.timestamp) + 37000 &&
      h.target.canary_ratio === 0
  ).length;
  const stageCheck = Object.keys(canary.checks).find((k) => k.startsWith('stepped_'));
  return {
    rollback: canary.rollback,
    stages: stageCheck.split('_').slice(1).map(Number),
    opts: raw.gate_boundaries[0].options,
    gateMetrics: Object.keys(canary.checks['cost-down'].result.checks),
    roi: [gates.filter(([, c]) => c.passed).length, gates.length],
    gates: canary.checks['judge-default'].result,
    spikeRate: inject.failure_rate,
    spikeTrips,
    spikeFalsePercent: 100 * Number(spikeTrips > 0),
    stagesFatal: fatal.history.map((h) => h.target.canary_ratio),
    generation: fatal.history.map((h) => h.generation),
    gateways: fatal.gateway_instances,
    available: canary.checks.running_gateways_outage_available.completed,
    hotReload: canary.checks.hot_reload_under_1s.elapsed_s,
    compact: canary.checks.compacted_watch_rebuilt,
    revision: raw.events.find((e) => e.event === 'etcd_compacted').revision,
  };
}
const m7 = canaryMetrics();
function traceEvidence() {
  const raw = artifact('lineage', 'raw.json');
  const c = raw.trace_chain,
    id = lineage.source_trace_id,
    t = c.trace;
  excerpt('lineage', 'raw.json', {
    trace_chain: {
      ...pick(c, [
        'trace',
        'input_object',
        'object_bytes',
        'recording_entries',
        'job',
        'release',
        'release_link',
      ]),
      tasks: c.tasks.map((task) => ({ case_json: task.case_json })),
    },
    http: raw.http.filter((h) => !h.url.endsWith('/metrics')),
  });
  for (const linked of [
    t.trace_id,
    c.recording_entries[0].source,
    c.tasks[0].case_json.source_trace_id,
    c.release_link[0].source_trace_id,
  ])
    assert.equal(linked, id);
  const operation = (predicate) => {
    const row = raw.http.find((h) => predicate(new URL(h.url), h));
    assert.ok(row, 'M8 audit probe');
    return {
      path: new URL(row.url).pathname,
      method: row.method,
      at: row.timestamp,
      elapsed: row.elapsed_ms,
      status: row.status,
    };
  };
  const probes = [
    operation((u) => u.pathname === '/v1/agent'),
    operation((u) => u.pathname.endsWith(c.input_object)),
    operation((u) => u.port === '8123'),
    operation((u) => u.pathname.endsWith('/seal')),
    operation((u, h) => u.pathname === '/jobs' && h.method === 'POST'),
    operation((u) => u.pathname === '/releases'),
  ];
  const lastRead = (path) =>
    raw.http.filter((h) => h.method === 'GET' && new URL(h.url).pathname === path).at(-1).timestamp;
  const fixture = readFileSync(join(repo, 'bench/scenarios/m8_otel_trace.py'), 'utf8');
  const header = fixture.match(/"traceparent": f"([^"]+)"/)[1];
  assert.ok(header.includes('{trace}'));
  return {
    id,
    trace: t,
    object: c.input_object,
    bytes: c.object_bytes,
    entry: c.recording_entries[0],
    traceparent: header.replace('{trace}', id),
    jobCreated: c.job.created_at,
    jobObserved: lastRead('/jobs/' + c.job.job_id),
    gateObserved: lastRead('/releases/' + c.release.release_id),
    source: c.tasks[0].case_json.source_trace_id,
    job: c.job.job_id,
    result: c.job.results[0],
    release: c.release,
    link: c.release_link[0],
    probes,
    targets: lineage.checks.prometheus_core_services_up.targets.map((t) => ({
      instance: t.metric.instance,
      job: t.metric.job,
      up: Number(t.value[1]),
    })),
    checks: lineage.checks,
    dashboard: raw.grafana.dashboards[0].title,
  };
}
const m8 = traceEvidence();
const machine = artifact('micro', 'meta.json'),
  cluster = artifact('sandbox', 'meta.json');
const cpuOutput = machine.commands.find((c) => /^cpu: /m.test(c.stdout ?? '')).stdout;
const testbed = {
  cpu: cpuOutput.match(/^cpu: (.+)$/m)[1].trim(),
  docker: JSON.parse(machine.docker_version).Server.Version,
  os: machine.os,
  threads: machine.cpu_count,
  go: machine.go,
  date: artifact('lineage', 'meta.json').timestamp.slice(0, 10),
  k3s: JSON.parse(cluster.k3s_version).serverVersion.gitVersion,
  keda: artifact('sandbox', 'raw.json')
    .keda_pods.find(
      (p) => p.metadata.name.startsWith('keda-operator-') && !p.metadata.name.includes('metrics')
    )
    .spec.containers[0].image.split(':')
    .at(-1),
};

const sources = {};
function source(key, path, anchor, count = 1) {
  const lines = readFileSync(join(repo, path), 'utf8').split(/\r?\n/);
  const start = lines.findIndex((line) => line.includes(anchor));
  assert.ok(start >= 0, `${path} missing ${anchor}`);
  sources[key] = { path, line: start + 1, text: lines.slice(start, start + count).join('\n') };
}
source('client', 'internal/model/client.go', 'var defaultHTTPClient =');
source('clientUse', 'internal/model/client.go', 'client := c.HTTP', 5);
source('ring', 'internal/collector/ring.go', 'func (r *ringBuffer) Offer', 15);
source('sealed', 'internal/proxy/cache.go', 'func (s *Service) loadManifest', 8);
source('quota', 'internal/inference/quota.go', '-- Reserve one second', 5);
source('fair', 'internal/inference/fair_scheduler.go', 'func (s *FairSlotScheduler) Choose');
source('claim', 'internal/workflow/store.go', 'func (s Store) Claim');
source('guard', 'internal/workflow/store.go', 'func (s Store) Advance');
source('outbox', 'internal/workflow/store.go', 'func (s Store) Wait');
source('breaker', 'internal/release/breaker.go', 'func (c Controller) shouldTripFast');
source('gateway', 'internal/gateway/gateway.go', 'func (g *Gateway) serveAgent');
source('stream', 'internal/gateway/gateway.go', 'func (g *Gateway) streamUpstream');
source('sink', 'internal/collector/sink.go', 'func (s *KafkaSink) Write');
source('wal', 'internal/collector/wal.go', 'func (w *WAL) Replay');
source('minio', 'internal/storage/objects.go', 'func OpenObjects');
source('miner', 'internal/benchmark/mine.go', 'func (s *Service) Mine');
source('ingester', 'cmd/trace-ingester/main.go', 'func insertBatch');
source('gate', 'internal/release/gate.go', 'func EvaluateGate');
source('route', 'internal/configcenter/routing.go', 'func (s Snapshot) Choose');
source('cas', 'internal/configcenter/routing.go', 'func ApplyRoute');
source('replay', 'internal/proxy/replay.go', 'func (s *Service) replay');
source('worker', 'internal/eval/worker.go', 'func (w *Worker) claimLoop');
source('pool', 'internal/sandbox/pool.go', 'func (p *Pool) acquireWarmPod');
source('consumer', 'internal/inference/pool.go', 'func (c *Consumer) scheduleModel');
source('llm', 'test/fakes/mockllm/mock.go', 'func (m *Mock) chat');
source('bus', 'internal/workflow/outbox_bridge.go', 'func (b OutboxBridge) PublishPending');
source('release', 'internal/release/rollout.go', 'func (c Controller) Create');

const data = { runs, reports, excerpts, testbed, sources, m0, m1, m2, m3, m4, m5, m6, m7, m8 };
const json =
  JSON.stringify(
    data,
    (key, value) => {
      if (value === undefined || (typeof value === 'number' && !Number.isFinite(value)))
        throw Error(`Invalid extracted value at ${key}`);
      return value;
    },
    2
  ) + '\n';
mkdirSync(dirname(dest), { recursive: true });
writeFileSync(dest, json);
console.log(
  `Extracted ${Object.keys(runs).length} runs, ${Object.keys(sources).length} source pointers and ${m8.targets.length} Prometheus targets.`
);
