import data from './benchData.generated.json';

export { data };
export const repository = 'https://github.com/Tsubaki-01/EvoHelix';
export const blob = (path) => `${repository}/blob/HEAD/${path}`;
export const number = (value, digits = 0) =>
  value.toLocaleString('en-US', { minimumFractionDigits: digits, maximumFractionDigits: digits });
export const signed = (value, digits) => (value > 0 ? '+' : '') + number(value, digits);
export const ratio = (a, b) => `${number(a)} / ${number(b)}`;
export const range = (values, digits) => values.map((v) => number(v, digits)).join('–');
export const suiteNames = {
  M0: ['微基准', 'Microbench'],
  M1: ['网关', 'Gateway'],
  M2: ['采集', 'Capture'],
  M3: ['回放', 'Replay'],
  M4: ['推理', 'Inference'],
  M5: ['调度', 'Scheduler'],
  M6: ['沙箱', 'Sandbox'],
  M7: ['灰度', 'Canary'],
  M8: ['链路', 'Lineage'],
};
export const suiteRuns = {
  M0: ['micro'],
  M1: ['paired', 'middle', 'ceiling'],
  M2: ['capture'],
  M3: ['regression', 'proxy'],
  M4: ['quota', 'isolation'],
  M5: ['scheduler'],
  M6: ['sandbox'],
  M7: ['canary'],
  M8: ['lineage'],
};
export const dimensions = [
  ['业务收益', 'Business'],
  ['并发性能', 'Performance'],
  ['可用性', 'Resilience'],
  ['分布式系统', 'Distributed systems'],
  ['云原生与可观测性', 'Cloud & observability'],
  ['AgentOps', 'AgentOps'],
];
const { m0, m1, m2, m3, m4, m5, m6, m7, m8 } = data;
const n = number;
export const speedup = m3.serial / m3.replay;
export const rate429 = (m4.after.rejected / m4.after.requests) * 100;
const d = data.reports;
const mainBuffer = m2.profiles[0];
function metric(suite, dimension, label, value, target, run, file, checks = []) {
  const status = checks.length
    ? checks.every((k) => d[run].checks[k].passed)
      ? 'pass'
      : 'fail'
    : 'measured';
  return { suite, dimension, label, value, target, run, file, checks, status };
}
const report = 'report.json',
  raw = 'raw.json';
export const metrics = [
  metric(
    'M3',
    0,
    ['回归耗时 · 回放中位数', 'Regression · median replay'],
    `${n(m3.replay, 2)} s`,
    [`串行估算 ${n(m3.serial, 2)} s`, `Serial estimate ${n(m3.serial, 2)} s`],
    'regression',
    report
  ),
  metric(
    'M1',
    1,
    ['网关闭环吞吐', 'Closed-loop gateway ceiling'],
    `${n(m1.peak, 1)} QPS`,
    `c=${m1.concurrency} · ${n(m1.errors)} HTTP err`,
    'ceiling',
    'closed-loop.json'
  ),
  metric(
    'M2',
    0,
    ['高优先级异常捕获', 'High-priority anomaly capture'],
    ratio(mainBuffer.captured, mainBuffer.expected),
    '100%',
    'capture',
    report,
    [mainBuffer.key + '_capture']
  ),
  metric(
    'M4',
    3,
    ['全窗口 HTTP 429', 'HTTP 429 across burst windows'],
    ratio(m4.after.rejected, m4.after.requests),
    '= 0 HTTP 429',
    'quota',
    raw,
    ['balanced_entire_burst_zero429', 'gpt4o-throttled_entire_burst_zero429']
  ),
  metric(
    'M7',
    2,
    ['致命故障回滚 · 端到端', 'Fatal rollback · end to end'],
    `${n(m7.rollback.fatal.injection_to_last_gateway_s, 3)} s`,
    '≤ 5 s',
    'canary',
    report,
    ['fatal_recovery']
  ),
  metric(
    'M5',
    3,
    ['调度主节点切换', 'Scheduler leader handover'],
    `${n(m5.leader, 3)} s`,
    '≤ 10 s',
    'scheduler',
    report,
    ['scheduler_handover_10s']
  ),
  metric(
    'M6',
    4,
    ['热池获取 · P50', 'Warm pod acquisition · P50'],
    `${n(m6.warm.p50, 1)} ms`,
    [`冷启动 ${n(m6.cold.p50, 1)} ms`, `Cold ${n(m6.cold.p50, 1)} ms`],
    'sandbox',
    report,
    ['warm_sandbox_success', 'cold_sandbox_success']
  ),
  metric(
    'M8',
    4,
    ['W3C 链路核验', 'W3C lineage checks'],
    ratio(Object.values(m8.checks).filter((c) => c.passed).length, Object.keys(m8.checks).length),
    'W3C traceparent',
    'lineage',
    report,
    Object.keys(m8.checks)
  ),
  metric(
    'M0',
    1,
    ['公平调度选择', 'Fair slot selection'],
    `${range(m0.fair, 2)} ns/op`,
    `${m0.fairBytes} B/op · ${m0.allocs} allocs/op`,
    'micro',
    report,
    ['fair_slots_zero_alloc']
  ),
  ...['ns/op', 'B/op'].map((unit) =>
    metric(
      'M0',
      1,
      ['采集器 · 16 核', 'Collector · 16 CPU'],
      `${n(m0.collector[unit].optimized)} ${unit}`,
      `Naive ${n(m0.collector[unit].naive)} ${unit}`,
      'micro',
      report,
      unit === 'B/op' ? ['BenchmarkCollectorOptimized-16_allocation_reduction'] : []
    )
  ),
  metric(
    'M0',
    1,
    ['多核 WAL 写入', 'Multicore WAL append'],
    range(
      [
        Math.min(...m0.append.filter((r) => r.cpu > 1).map((r) => r.value)),
        Math.max(...m0.append.filter((r) => r.cpu > 1).map((r) => r.value)),
      ],
      1
    ) + ' MB/s',
    'CPU ' +
      m0.append
        .filter((r) => r.cpu > 1)
        .map((r) => r.cpu)
        .join(' / '),
    'micro',
    report
  ),
  ...['append', 'replay'].map((key, i) =>
    metric(
      'M0',
      1,
      i ? ['WAL 回放', 'WAL replay'] : ['WAL 写入', 'WAL append'],
      range([Math.min(...m0[key].map((r) => r.value)), Math.max(...m0[key].map((r) => r.value))], 1) +
        ' MB/s',
      `CPU ${m0[key].map((r) => r.cpu).join(' / ')}`,
      'micro',
      report
    )
  ),
  ...m1.trials.map((trial) =>
    metric(
      'M1',
      1,
      [`配对 ΔP99 · ${n(trial.qps)} QPS`, `Paired ΔP99 · ${n(trial.qps)} QPS`],
      `${signed(trial.median, 3)} ms`,
      ['每组 < 1.5 ms', 'Each pair < 1.5 ms'],
      trial.run,
      report,
      ['all_pairs_under_1_5ms']
    )
  ),
  ...m1.trials.map((trial) =>
    metric(
      'M1',
      1,
      ['GC CPU 占比 · 配对轮次', 'GC CPU fraction · paired rounds'],
      range(trial.gc, 2) + '%',
      `${n(trial.qps)} QPS · AB/BA`,
      trial.run,
      raw
    )
  ),
  metric(
    'M1',
    1,
    ['低负载到达抖动', 'Missed arrivals · low load'],
    ratio(m1.trials[0].dropped, m1.trials[0].completed),
    'dropped_arrivals = 0',
    'paired',
    raw,
    Object.keys(d.paired.checks).filter((k) => k.endsWith('_clean'))
  ),
  metric(
    'M2',
    1,
    ['SSE 请求 · 全部测量轮次', 'SSE requests · measured rounds'],
    n(m2.requests),
    `${n(m2.streams)} SSE · ${n(m2.errors)} HTTP err`,
    'capture',
    raw,
    Object.keys(d.capture.checks).filter((k) => k.endsWith('_main_path'))
  ),
  ...m2.profiles.map((p) =>
    metric(
      'M2',
      1,
      ['缓冲峰值', 'Buffer high-water mark'],
      `${n(p.peak / 2 ** 20, 2)} MiB`,
      `${n(p.budget / 2 ** 20)} MiB`,
      'capture',
      raw,
      [p.key + '_memory_budget']
    )
  ),
  ...m2.profiles.map((p) =>
    metric(
      'M2',
      2,
      ['Kafka 暂停 · WAL 峰值', 'Kafka pause · peak WAL'],
      `${n(p.wal / 1e6, 2)} MB`,
      [`${p.replayed} 条回放 → ${p.remaining} B`, `${p.replayed} replayed → ${p.remaining} B`],
      'capture',
      raw,
      [p.key + '_all_wal_replayed_without_eviction']
    )
  ),
  metric(
    'M2',
    1,
    ['采集开销 · ΔTTFT P99', 'Capture overhead · ΔTTFT P99'],
    `${signed(m2.ttft99, 2)} ms`,
    `ΔP50 ${signed(m2.ttft50, 2)} ms`,
    'capture',
    report,
    ['ttft_overhead']
  ),
  metric(
    'M3',
    0,
    ['回放净加速', 'Replay net speedup'],
    `${n(m3.net, 2)}×`,
    [`16 路直连 ${n(m3.direct, 2)} s`, `16-way direct ${n(m3.direct, 2)} s`],
    'regression',
    report
  ),
  ...m3.load.map((v) =>
    metric(
      'M3',
      1,
      [`代理吞吐 · c=${v.concurrency}`, `Proxy throughput · c=${v.concurrency}`],
      `${n(v.qps)} QPS`,
      `${v.errors} HTTP err`,
      'proxy',
      `proxy-${v.concurrency}.json`
    )
  ),
  metric(
    'M3',
    1,
    ['服务端 L1 P50 · 直方图', 'Server L1 P50 · histogram'],
    `${n(m3.l1, 3)} ms`,
    `${n(m3.l1Before, 3)} ms`,
    'proxy',
    raw
  ),
  metric(
    'M3',
    1,
    ['客户端 P99 · c=128', 'Client P99 · c=128'],
    `${n(m3.load[1].p99, 2)} ms`,
    '< 5 ms',
    'proxy',
    'proxy-128.json',
    ['proxy-128-latency']
  ),
  metric(
    'M3',
    3,
    ['Record / Seal 一致性', 'Record / Seal consistency'],
    ratio(m3.accepted, m3.accepted),
    ['封存后完整', 'Accepted entries present'],
    'proxy',
    report,
    ['concurrent_record_seal_no_missing']
  ),
  metric(
    'M3',
    5,
    ['回放副作用 · 后端写入', 'Replay side effects · live writes'],
    n(m3.writes),
    '= 0',
    'proxy',
    report,
    ['zero_external_writes', 'unrecorded_write_mocked']
  ),
  metric(
    'M3',
    5,
    ['参数漂移恢复', 'Argument drift recovery'],
    `${n(m3.drift.normalized_hit_rate * 100, 1)}%`,
    `Strict hash ${n(m3.drift.strict_hash_hit_rate * 100, 1)}%`,
    'proxy',
    report,
    ['drift_recovered']
  ),
  metric(
    'M3',
    5,
    ['冻结响应差异', 'Frozen response disagreements'],
    n(m3.disagreements),
    `σ² = ${n(m3.variance, 1)}`,
    'proxy',
    report,
    ['identical_frozen_responses']
  ),
  metric(
    'M4',
    3,
    ['稳态 RPM 利用率', 'Steady-state RPM utilization'],
    range(m4.rpm, 2) + '%',
    'gpt4o / vllm-qwen',
    'quota',
    report
  ),
  ...[
    ['isolation', m4.isolation],
    ['quota', m4.spillover],
  ].map(([run, v]) =>
    metric(
      'M4',
      5,
      run === 'quota'
        ? ['复测隔离 · 含预热溢出', 'Isolation retest · burst spillover']
        : ['跨模型吞吐衰减', 'Cross-model attenuation'],
      `${signed(v, 3)}%`,
      '< 5%',
      run,
      report,
      ['cross_model_isolation']
    )
  ),
  metric(
    'M4',
    5,
    ['繁忙时在线 / 评测份额', 'Backlogged online / eval grants'],
    `${m4.fair.online_admitted} : ${m4.fair.eval_admitted}`,
    '9:1',
    'quota',
    report,
    ['nine_to_one']
  ),
  metric(
    'M4',
    5,
    ['空闲槽位借用', 'Idle slot borrowing'],
    `${n(m4.fair.max_idle_borrowing_percent)}%`,
    '100%',
    'quota',
    report,
    ['idle_full_borrowing']
  ),
  ...Object.entries(m4.quadrants).map(([key, q]) =>
    metric(
      'M4',
      5,
      [`${key} · 完成`, `${key} · completions`],
      n(q.completed),
      `${q.timeouts} timeout · P95 ${n(q.p95_wait_ms / 1000, 2)} s`,
      'quota',
      report,
      [key + '_progress']
    )
  ),
  metric('M5', 3, ['Worker 接管', 'Worker reclaim'], `${n(m5.reclaim, 3)} s`, '≤ 10 s', 'scheduler', report, [
    'kill_reclaim_10s',
  ]),
  metric(
    'M5',
    3,
    ['步骤租约回收', 'Expired step reclaimed'],
    `${n(m5.stuck, 3)} s`,
    '25–35 s',
    'scheduler',
    report,
    ['pg_lease_30s']
  ),
  metric(
    'M5',
    3,
    ['过期写入影响行数', 'Stale write affected rows'],
    n(m5.affected),
    '= 0',
    'scheduler',
    report,
    ['late_write_fenced']
  ),
  metric(
    'M5',
    3,
    ['事务发件箱恢复', 'Outbox recovery'],
    ratio(m5.recovered, m5.durable),
    'WAITING_LLM',
    'scheduler',
    raw,
    ['pending_outbox_recovered']
  ),
  metric(
    'M5',
    2,
    ['SIGTERM 排空', 'SIGTERM drain'],
    ratio(m5.drain.completed, m5.drainCount),
    `${m5.drain.execution_failed} err`,
    'scheduler',
    raw,
    ['graceful_drain']
  ),
  metric(
    'M6',
    4,
    ['容器隔离', 'Sandbox isolation'],
    `UID ${m6.isolate.uid} · ${m6.isolate.cpu_cores} CPU`,
    `${m6.isolate.memory_bytes / 2 ** 20} MiB · OOM ${m6.oom}`,
    'sandbox',
    report,
    ['sandbox_isolation']
  ),
  metric(
    'M6',
    4,
    ['根文件系统与 PG 出站', 'Root filesystem & PG egress'],
    `${m6.isolate.rootfs} / ${m6.isolate.postgres_egress}`,
    'NetworkPolicy · SecurityContext',
    'sandbox',
    report,
    ['sandbox_isolation']
  ),
  metric(
    'M6',
    4,
    ['沙箱领取加速 · P50', 'Sandbox acquire speedup · P50'],
    `${n(m6.cold.p50 / m6.warm.p50, 2)}×`,
    `${n(m6.cold.p50, 1)} → ${n(m6.warm.p50, 1)} ms`,
    'sandbox',
    report
  ),
  metric(
    'M6',
    4,
    ['沙箱领取加速 · P99', 'Sandbox acquire speedup · P99'],
    `${n(m6.cold.p99 / m6.warm.p99, 2)}×`,
    `${n(m6.cold.p99, 1)} → ${n(m6.warm.p99, 1)} ms`,
    'sandbox',
    report
  ),
  metric(
    'M6',
    4,
    ['孤儿 Pod 清理', 'Orphan pod cleanup'],
    `${n(m6.orphan, 3)} s`,
    ['租约到期后移除', 'Removed after lease expiry'],
    'sandbox',
    report,
    ['orphan_cleanup']
  ),
  ...['kafka', 'postgresql'].map((k) =>
    metric(
      'M6',
      4,
      [`KEDA 唤醒 · ${k}`, `KEDA activation · ${k}`],
      `${n(m6.keda[k].wake_seconds, 3)} s`,
      `0 → N → 0 · ${n(m6.keda[k].cycle_seconds, 3)} s`,
      'sandbox',
      report,
      ['keda-' + k]
    )
  ),
  metric(
    'M7',
    0,
    ['会话粘性与分级灰度', 'Sticky staged rollout'],
    m7.stages.map((s) => s + '%').join(' → '),
    `manual @ ${m7.opts.manual_at}%`,
    'canary',
    report,
    ['stepped_5_25_50_100', 'stickiness-25', 'stickiness-50']
  ),
  metric(
    'M7',
    0,
    ['Token ROI 边界', 'Token ROI boundaries'],
    ratio(...m7.roi),
    '< +10% agent tokens',
    'canary',
    report,
    Object.keys(d.canary.checks).filter((k) => /^(cost-|quality-|tool-error|p99-up|judge-)/.test(k))
  ),
  ...['mild', 'p99'].map((k) =>
    metric(
      'M7',
      2,
      k === 'mild'
        ? ['轻微错误 · 回滚收敛', 'Mild errors · convergence']
        : ['P99 回归 · 回滚收敛', 'P99 regression · convergence'],
      `${n(m7.rollback[k].trip_to_last_gateway_s, 3)} s`,
      '≤ 3 s',
      'canary',
      report,
      [k + '_recovery']
    )
  ),
  metric(
    'M7',
    2,
    ['短尖峰误回滚', 'Short-spike false trips'],
    n(m7.spikeTrips),
    `2 s · ${n(m7.spikeRate * 100)}%`,
    'canary',
    raw,
    ['short_spike_no_trip']
  ),
  metric(
    'M7',
    2,
    ['etcd 中断可用请求', 'Available during etcd pause'],
    n(m7.available),
    'STABLE_SNAPSHOT',
    'canary',
    report,
    ['running_gateways_outage_available', 'cold_snapshot_boot']
  ),
  metric(
    'M7',
    2,
    ['etcd watch 重建', 'Compacted watch rebuilt'],
    `${m7.compact.before} → ${m7.compact.after}`,
    `rev ${m7.revision}`,
    'canary',
    report,
    ['compacted_watch_rebuilt']
  ),
  metric(
    'M7',
    2,
    ['配置热加载', 'Configuration hot reload'],
    `${n(m7.hotReload, 3)} s`,
    '< 1 s',
    'canary',
    report,
    ['hot_reload_under_1s']
  ),
  metric(
    'M8',
    4,
    ['Prometheus 健康目标', 'Healthy Prometheus targets'],
    ratio(m8.targets.filter((t) => t.up === 1).length, m8.targets.length),
    'up = 1',
    'lineage',
    report,
    ['prometheus_core_services_up']
  ),
];
