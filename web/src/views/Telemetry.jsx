import { useState } from 'react';
import { useQueries, useQuery } from '@tanstack/react-query';
import { Activity, BookOpen, Database, Server } from 'lucide-react';
import { metrics } from '../api/metrics';
import { promRange, promTargets, rangeSeries } from '../api/prom';
import { ErrorBanner, GrafanaLink, PageHead, PanelHead, useUI } from '../ui';
import { number, StackedRatioBar, TimeSeriesChart } from '../components/Charts';

const charts = [
  ['网关吞吐量', 'Gateway throughput', 'req/s', [['qps', 'QPS']], ' /s'],
  ['网关延迟', 'Gateway latency', 'P99', [['p99', 'P99']], ' ms'],
  [
    '采集缓冲区与 WAL',
    'Collector buffer & WAL',
    'bytes',
    [
      ['peak', 'Peak'],
      ['wal', 'WAL'],
    ],
    'B',
  ],
  ['回放层级分布', 'Replay tier mix', 'Δ 15m', [['tiers', 'Tier']]],
  ['推理总线吞吐量', 'Inference bus throughput', 'req/s', [['inference', 'Requests']], ' /s'],
  [
    '限流与异常消息',
    'Rate limits & poison pills',
    'Σ',
    [
      ['limited', 'HTTP 429'],
      ['poison', 'Poison pills'],
    ],
  ],
  [
    '调度器租约',
    'Scheduler leases',
    'Σ',
    [
      ['fencing', 'Fencing rejected'],
      ['reclaim', 'Reclaimed'],
    ],
  ],
  ['沙箱预热池', 'Sandbox warm pool', 'pods', [['pods', 'Pods']]],
  [
    '在线语义评测',
    'Online semantic evaluation',
    'Σ',
    [
      ['samples', 'Samples'],
      ['vetos', 'Vetos'],
    ],
  ],
  ['在线语义平均分', 'Mean semantic score', '0–1', [['score', 'Mean']]],
];

function RangeChart({ chart, seconds, interval }) {
  const { t, connected } = useUI();
  const [zh, en, subtitle, sources, unit] = chart;
  const results = useQueries({
    queries: sources.map(([key]) => ({
      queryKey: ['range', key, seconds],
      enabled: connected,
      refetchInterval: interval,
      queryFn: ({ signal }) => {
        const end = Math.floor(Date.now() / 1000);
        return promRange(metrics[key], end - seconds, end, Math.ceil(seconds / 180), signal);
      },
      select: rangeSeries,
    })),
  });
  const series = results.flatMap(({ data }, i) =>
    (data || []).map(({ metric, points }) => ({
      label: metric.tier || metric.state || sources[i][1],
      points,
    })),
  );
  const segments = series.map(({ label, points }) => ({ label, value: points.at(-1)?.[1] ?? 0 }));
  return (
    <article className="panel pad">
      {results.map(({ error }, i) => (
        <ErrorBanner key={i} label={sources[i][1]} error={error} />
      ))}
      <TimeSeriesChart title={t(zh, en)} subtitle={subtitle} series={series} unit={unit} />
      {sources[0][0] === 'tiers' && segments.length > 0 && (
        <StackedRatioBar
          segments={segments}
          totalLabel={
            'Σ ' +
            number(
              segments.reduce((sum, s) => sum + s.value, 0),
              0,
            )
          }
        />
      )}
    </article>
  );
}

function ScrapeTargets({ interval }) {
  const { t, connected } = useUI();
  const { data, error, isFetching } = useQuery({
    queryKey: ['prom-targets'],
    queryFn: promTargets,
    enabled: connected,
    refetchInterval: interval,
  });
  const targets = data?.data.activeTargets || [];
  return (
    <section className="panel">
      <PanelHead icon={Server} title={t('Prometheus 抓取端点', 'Prometheus scrape targets')}>
        <small>
          {targets.filter((item) => item.health === 'up').length}/{targets.length} up
        </small>
      </PanelHead>
      <ErrorBanner error={error} label="Prometheus targets" />
      <div className="table-wrap">
        <table>
          <thead>
            <tr>
              {[
                'Job',
                t('抓取端点', 'Endpoint'),
                t('状态', 'Health'),
                t('最近抓取', 'Last scrape'),
                t('耗时', 'Duration'),
                t('错误', 'Last error'),
              ].map((h) => (
                <th key={h}>{h}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {targets.map((target) => (
              <tr key={target.scrapePool + target.scrapeUrl}>
                <td>{target.labels.job}</td>
                <td>{target.scrapeUrl}</td>
                <td>
                  <span className={'pill ' + (target.health === 'up' ? 'pass' : 'fail')}>
                    {target.health}
                  </span>
                </td>
                <td>{new Date(target.lastScrape).toLocaleString()}</td>
                <td>{number(target.lastScrapeDuration * 1000)} ms</td>
                <td className="bad">{target.lastError || '—'}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {!targets.length && !error && (
        <div className="empty">
          {isFetching ? t('加载中…', 'Loading…') : t('无抓取端点', 'No scrape targets')}
        </div>
      )}
    </section>
  );
}

const baseline = [
  ['M0', '公平调度微基准', 'Fair slot scheduler', '4.65–4.73 ns/op · 0 allocs/op'],
  ['M1', '网关峰值（零延迟模拟）', 'Gateway peak (0 ms mock)', '17,433.8 QPS · c=256 · 0 errors'],
  ['M2', '千路 SSE 并发', '1,000 concurrent SSE streams', '108,000 requests · 0 errors · ΔTTFT P50 +0.32 ms'],
  ['M3', '回放代理', 'Replay proxy', '35,048 QPS · c=128 · L1 P99 4.82 ms'],
  ['M4', '推理限流', 'Inference quotas', 'HTTP 429 · 0 / 84,652 · RPM 100%'],
  ['M5', '调度器切主与任务回收', 'Scheduler failover & reclaim', 'Leader 6.375 s · Worker 5.009 s'],
  ['M6', '沙箱冷启动与预热', 'Cold vs warm sandbox', '40/40 · mean 1,949 → 1,710 ms'],
  ['M7', '灰度故障回滚', 'Fatal canary rollback', '3.469 s E2E · 0 false rollbacks'],
  ['M8', '端到端链路追踪', 'End-to-end trace linkage', 'W3C trace_id · 7 jobs · 8/8 targets up'],
];

function BenchmarkBaseline() {
  const { t } = useUI();
  return (
    <>
      <section className="panel">
        <PanelHead title={t('全规模压测与故障演练', 'Full-scale benchmarks & chaos drills')} icon={BookOpen}>
          <code>docs/benchmarks/overview.md · branch: benchmark</code>
        </PanelHead>
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>{t('套件', 'Suite')}</th>
                <th>{t('场景', 'Scenario')}</th>
                <th>{t('审计实测值', 'Audited result')}</th>
              </tr>
            </thead>
            <tbody>
              {baseline.map(([id, zh, en, value]) => (
                <tr key={id}>
                  <td>
                    <b>{id}</b>
                  </td>
                  <td>{t(zh, en)}</td>
                  <td>{value}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>
      <section className="panel">
        <PanelHead icon={Database} title="DeepSeek RSI · retail-ops">
          <code>2026-12-19 · 09:59:49 UTC</code>
        </PanelHead>
        <div className="pad stack">
          <h2>stable → v4 · 50.00% → 91.67% (+41.67 pp)</h2>
          <p>
            {t(
              '可见集 24 例，配对检验 p = 0.000977，否决 0 次。裁判校准 16/16，κ = 1.000。评测没有新增真实工具读写。',
              '24 visible cases, paired p = 0.000977, 0 vetos. Judge calibration 16/16, κ = 1.000. No additional live tool reads or writes.',
            )}
          </p>
          <p className="warning">
            {t(
              '成本上涨 15.05%，超过 10% 上限，v4 未进入灰度。',
              'Cost rose 15.05%, exceeding the 10% cap. The rollout stopped before canary.',
            )}
          </p>
          <small>docs/benchmarks/rsi-real-llm.md · deepseek-chat</small>
        </div>
      </section>
    </>
  );
}

export default function Telemetry() {
  const { t } = useUI();
  const [live, setLive] = useState(true);
  const [seconds, setSeconds] = useState(900);
  const [refresh, setRefresh] = useState(true);
  const interval = refresh ? 10000 : false;
  return (
    <>
      <PageHead
        title={t('系统遥测', 'Telemetry')}
        description={
          live
            ? t(
                '各子系统的 Prometheus 时序指标与抓取状态。',
                'Prometheus metrics and scrape health by subsystem.',
              )
            : t('历史审计结果，供对照实时指标。', 'Archived measurements for comparison with live metrics.')
        }
      >
        <GrafanaLink />
      </PageHead>
      <div className="between controls">
        <div className="segments">
          <button aria-pressed={live} onClick={() => setLive(true)}>
            <Activity />
            {t('实时子系统遥测', 'Live subsystem telemetry')}
          </button>
          <button aria-pressed={!live} onClick={() => setLive(false)}>
            <BookOpen />
            {t('已验证基准', 'Verified benchmark baseline')}
          </button>
        </div>
        {live && (
          <div className="row">
            <label className="check">
              <input type="checkbox" checked={refresh} onChange={(e) => setRefresh(e.target.checked)} />
              {t('自动刷新', 'Auto-refresh')} · 10s
            </label>
            <div className="segments">
              {[
                [900, '15m'],
                [3600, '1h'],
                [21600, '6h'],
              ].map(([value, label]) => (
                <button key={value} aria-pressed={seconds === value} onClick={() => setSeconds(value)}>
                  {label}
                </button>
              ))}
            </div>
          </div>
        )}
      </div>
      {live ? (
        <>
          <div className="charts">
            {charts.map((chart) => (
              <RangeChart chart={chart} key={chart[1]} seconds={seconds} interval={interval} />
            ))}
          </div>
          <ScrapeTargets interval={interval} />
        </>
      ) : (
        <BenchmarkBaseline />
      )}
    </>
  );
}
