import { useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import {
  Activity,
  Boxes,
  Braces,
  Container,
  Cpu,
  Database,
  GitBranch,
  Layers3,
  ListTree,
  Network,
  RadioTower,
  Server,
  Workflow,
} from 'lucide-react';
import { metricQuery, overviewKeys } from '../api/metrics';
import { ErrorBanner, Fields, PanelHead, useUI } from '../ui';
import { bytes, number } from './Charts';

const zones = [
  [
    '在线服务',
    'Online Serving',
    'sky',
    [
      ['gateway', 'Gateway', RadioTower, 'gateways', ['qps', 'p99', 'errors']],
      ['collector', 'Collector', Layers3, 'gateways', ['buffer', 'wal']],
      ['kafka', 'Kafka', ListTree, 'kafka', ['lag']],
    ],
  ],
  [
    '分析与控制',
    'OLAP & Control',
    'violet',
    [
      ['release', 'Release Controller', GitBranch, 'release', ['active']],
      ['prom', 'Prometheus', Activity, 'prometheus', ['up']],
      ['benchmark', 'Benchmark Service', Database, 'benchmark-service', ['score', 'vetos']],
    ],
  ],
  [
    '评测与沙箱',
    'Evaluation & Sandbox',
    'teal',
    [
      ['scheduler', 'Scheduler', Workflow, 'scheduler', ['fencing', 'reclaim']],
      ['sandbox', 'Sandbox Pool', Container, 'scheduler', ['ready']],
      ['replay', 'Replay Proxy', Braces, 'replay-proxy', ['replay']],
    ],
  ],
  [
    '异步推理总线',
    'Async Inference Bus',
    'ochre',
    [
      ['inference', 'Inference Proxy', Server, 'inference-proxy', ['inflight', 'limited']],
      ['llm', 'Mock LLM', Boxes, 'mock-llm', ['mock429']],
      ['consumer', 'Model Consumer', Cpu, 'inference', ['inference', 'poison']],
    ],
  ],
];

const labels = {
  qps: 'QPS',
  p99: 'P99 · ms',
  errors: 'Errors · %',
  buffer: 'Buffer',
  wal: 'WAL',
  lag: 'Consumer lag',
  active: 'Active gateways',
  up: 'Targets up',
  score: 'Semantic mean',
  vetos: 'Vetos',
  fencing: 'Fencing rejected',
  reclaim: 'Leases reclaimed',
  ready: 'Ready pods',
  replay: 'Replay QPS',
  inflight: 'In-flight',
  limited: 'HTTP 429',
  mock429: 'HTTP 429',
  inference: 'Requests / s',
  poison: 'Poison pills',
};

function Reading({ name }) {
  const { connected } = useUI();
  const shared = overviewKeys.includes(name);
  const { data: value, error } = useQuery(metricQuery(name, connected && !shared));
  return (
    <div>
      {!shared && <ErrorBanner error={error} />}
      <div className="between">
        <small>{labels[name]}</small>
        <code>{['buffer', 'wal'].includes(name) ? bytes(value) : number(value, 3)}</code>
      </div>
    </div>
  );
}

function Inspector({ node }) {
  const { t } = useUI();
  const { name, probe, targets, keys, job, Icon, tone } = node;
  return (
    <aside className={'inspector stack ' + tone}>
      <h2>
        <span className="tile">
          <Icon />
        </span>
        {name}
      </h2>
      <Fields
        items={[
          [
            t('就绪探针', 'Readiness'),
            probe ? (probe.healthy ? 'OK' : 'FAIL') + ' · HTTP ' + probe.status_code : '—',
          ],
          [t('探针延迟', 'Probe latency'), probe && probe.latency_ms + ' ms'],
          [t('探针路径', 'Probe path'), probe && (node.id === 'prom' ? '/-/ready' : '/readyz')],
          [t('抓取任务', 'Scrape job'), job],
        ]}
      />
      {probe?.error && <p className="bad">{probe.error}</p>}
      <div className="readings">
        <h3>{t('实时指标', 'Live metrics')}</h3>
        {keys.map((key) => (
          <Reading key={key} name={key} />
        ))}
      </div>
      <div className="readings">
        <h3>{t('抓取端点', 'Scrape endpoints')}</h3>
        {targets.length ? (
          targets.map((target) => (
            <div key={target.scrapeUrl}>
              <div className="row">
                <i className={'dot ' + (target.health === 'up' ? 'pass' : 'fail')} />
                <code>{target.scrapeUrl}</code>
              </div>
              {target.lastError && <small className="bad">{target.lastError}</small>}
            </div>
          ))
        ) : (
          <small>{t('无匹配端点', 'No matching targets')}</small>
        )}
      </div>
    </aside>
  );
}

const edges = [
  'M201 87H231',
  'M326 115V138',
  'M649 87H679',
  'M555 138V115',
  'M555 60V55Q555 48 548 48H114Q107 48 107 55V60',
  'M419 164H461',
  'M201 301H231',
  'M326 328V352',
  'M419 301H461',
  'M555 328V352',
  'M775 352V328',
  'M555 191V205Q555 214 546 214H172Q162 214 162 224V273',
];

export default function LiveTopology({ targets }) {
  const { t, status } = useUI();
  const [selected, select] = useState('gateway');
  const groups = zones.map(([zh, en, tone, nodes]) => ({
    title: t(zh, en),
    tone,
    nodes: nodes.map(([id, name, Icon, job, keys]) => {
      const probe = status?.services[id];
      const matches = targets.filter((target) => target.labels.job === job);
      const up = matches.filter((target) => target.health === 'up').length;
      const health =
        probe?.healthy === false || (matches.length && !up)
          ? 'fail'
          : up < matches.length
            ? 'warn'
            : probe?.healthy || up
              ? 'pass'
              : '';
      return { id, name, Icon, job, keys, tone, probe, targets: matches, up, health };
    }),
  }));
  const active = groups.flatMap((g) => g.nodes).find((n) => n.id === selected);
  return (
    <section className="panel">
      <PanelHead icon={Network} title={t('实时服务拓扑', 'Live topology')}>
        <div className="legend">
          <span>
            <i className="dot pass" />
            {t('正常', 'Healthy')}
          </span>
          <span>
            <i className="dot warn" />
            {t('部分异常', 'Partial')}
          </span>
          <span>
            <i className="dot fail" />
            {t('异常', 'Down')}
          </span>
          <span>
            <i className="dot" />
            {t('无数据', 'Unknown')}
          </span>
        </div>
      </PanelHead>
      <div className="topology">
        <div className="map">
          <svg viewBox="0 0 880 428" role="group" aria-label={t('服务拓扑', 'Service topology')}>
            <defs>
              <marker id="arrow" markerWidth="6" markerHeight="6" refX="5" refY="3" orient="auto">
                <path fill="var(--edge-rest)" d="M0 0L6 3L0 6Z" />
              </marker>
            </defs>
            {groups.map(({ title, tone }, i) => (
              <g
                className={tone}
                key={i}
                transform={'translate(' + ((i % 2) * 448 + 6) + ' ' + (Math.floor(i / 2) * 214 + 6) + ')'}
              >
                <rect
                  width="420"
                  height="202"
                  rx="10"
                  fill="var(--zone-fill)"
                  stroke="var(--border-strong)"
                  strokeDasharray="4 3"
                />
                <text x="16" y="30" fill="var(--tone)" fontSize="14" fontWeight="650">
                  {title}
                </text>
              </g>
            ))}
            {edges.map((d) => (
              <path
                key={d}
                d={d}
                fill="none"
                stroke="var(--edge-rest)"
                strokeWidth="1.5"
                markerEnd="url(#arrow)"
              />
            ))}
            {groups.map(({ nodes }, i) =>
              nodes.map(({ id, name, Icon, probe, health, up, targets, tone }, j) => {
                const x = (i % 2) * 448 + (j === 1 ? 231 : 13);
                const y = Math.floor(i / 2) * 214 + (j === 2 ? 138 : 60);
                const width = j === 2 ? 406 : 188;
                const data = [
                  probe && probe.latency_ms + ' ms',
                  targets.length ? up + '/' + targets.length + ' up' : '',
                ].filter(Boolean);
                return (
                  <g
                    key={id}
                    role="button"
                    tabIndex="0"
                    aria-label={name}
                    aria-pressed={id === selected}
                    transform={'translate(' + x + ' ' + y + ')'}
                    className={'node ' + tone}
                    onClick={() => select(id)}
                    onKeyDown={(e) => {
                      if (['Enter', ' '].includes(e.key)) {
                        e.preventDefault();
                        select(id);
                      }
                    }}
                  >
                    <rect className="box" width={width} height="54" rx="7" />
                    <rect x="10" y="11" width="32" height="32" rx="7" fill="var(--soft)" />
                    <Icon x="17" y="18" width="18" height="18" color="var(--tone)" />
                    <text x="50" y="23" fontSize="13" fontWeight="620" fill="var(--text-primary)">
                      {name}
                    </text>
                    <text
                      x="50"
                      y="41"
                      fontSize="11.5"
                      fontFamily="var(--font-mono)"
                      fill="var(--text-muted)"
                    >
                      {data.join(' · ') || '—'}
                    </text>
                    <circle cx={width - 13} cy="13" r="4" className={'dot ' + health} />
                  </g>
                );
              }),
            )}
          </svg>
        </div>
        <Inspector node={active} />
      </div>
    </section>
  );
}
