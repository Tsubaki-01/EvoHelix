import { useEffect, useRef, useState } from 'react';
import {
  Activity,
  Archive,
  Braces,
  Check,
  Clipboard,
  Clock3,
  Database,
  GitBranch,
  ListTree,
  RadioTower,
  Route,
  ShieldCheck,
  Waypoints,
} from 'lucide-react';
import { data, number as n, ratio } from '../data/measurements';
import {
  ArtifactLink,
  DefinitionList,
  IconButton,
  Inline,
  PageHead,
  PanelHead,
  SourceLink,
  Status,
  useUI,
} from '../ui';

const m = data.m8;
const stages = [
  {
    service: 'gateway',
    name: ['请求入口', 'Agent ingress'],
    op: 'POST /v1/agent',
    icon: RadioTower,
    key: 'w3c_trace_preserved',
    source: 'gateway',
    desc: [
      '网关继承注入的 W3C 上下文，返回相同的 trace ID。M8 使用非流式请求验证链路，SSE 由 M2 单独覆盖。',
      'The gateway preserved the injected W3C context and returned the same trace ID. M8 used a non-streaming request. M2 exercised SSE.',
    ],
  },
  {
    service: 'minio',
    name: ['大载荷卸载', 'Oversized input offload'],
    op: 'PutObject bodies/…',
    icon: Archive,
    key: 'w3c_trace_preserved',
    source: 'minio',
    desc: [
      '采集器把原始输入保存为对象。审计通过 GET 读回对象并记录字节数。',
      'The collector stored the original input as an object. The audit read it back with GET and measured its length.',
    ],
  },
  {
    service: 'clickhouse',
    name: ['异常事件入库', 'Badcase ingestion'],
    op: 'INSERT INTO traces',
    icon: Database,
    key: 'w3c_trace_preserved',
    source: 'ingester',
    desc: [
      '入库器写入 request_finished。审计查询按源 trace ID 找到工具错误和相同的 MinIO 引用。',
      'The ingester persisted request_finished. A query by source trace ID recovered the tool error and the same MinIO reference.',
    ],
  },
  {
    service: 'replay-proxy',
    name: ['冻结工具响应', 'Sealed recording'],
    op: 'Record → Seal → L1',
    icon: Braces,
    key: 'recording_source_link',
    source: 'replay',
    desc: [
      '封存索引的条目保留原始 source。后续评测的结果记录了 L1 命中次数。',
      'The sealed recording entry retained the original source. The linked evaluation result counted its L1 hit.',
    ],
  },
  {
    service: 'eval-worker',
    name: ['执行关联评测', 'Linked evaluation'],
    op: 'Paired eval job',
    icon: GitBranch,
    key: 'eval_source_link',
    source: 'worker',
    desc: [
      'PostgreSQL 的任务用例保留来源字段。评测结果记录回放层级、Token 与用例耗时。',
      'The PostgreSQL task retained the source field. Its result recorded the replay tier, token usage and case latency.',
    ],
  },
  {
    service: 'canary-controller',
    name: ['离线门禁与发布', 'Offline gate & release'],
    op: 'Offline gate → release',
    icon: ShieldCheck,
    key: 'release_source_link',
    source: 'release',
    desc: [
      '发布记录通过候选任务关联到同一条线上链路。M8 核验发布关联。实际路由代次 CAS 与回滚时延由 M7 测量。',
      'The release joins back to the same online trace through the candidate job. M8 verifies that link. M7 measures routing-generation CAS and rollback.',
    ],
  },
];
const passed = Object.values(m.checks).filter((c) => c.passed).length;
function toMs(iso) {
  const tail = iso.match(/\.\d{3}(\d+)/)?.[1];
  return Date.parse(iso) + (tail ? Number('0.' + tail) : 0);
}
const intervals = m.probes.map((p) => [toMs(p.at) - p.elapsed, toMs(p.at)]);
intervals[4] = [toMs(m.jobCreated), toMs(m.jobObserved)];
intervals[5] = [toMs(m.release.created_at), toMs(m.gateObserved)];
const origin = intervals[0][0],
  total = intervals[5][1] - origin;
const badges = [
  'HTTP ' + m.probes[0].status,
  n(m.bytes) + ' B',
  m.trace.error_type,
  'L1 · ' + m.result.sources.L1,
  n(m.result.latency_ms) + ' ms',
  'generation ' + m.release.generation,
];
function observed(i, t) {
  return [
    t('网关 HTTP 往返', 'Gateway HTTP round trip'),
    t('对象读回探针', 'Object readback probe'),
    t('入库查询探针', 'Ingestion query probe'),
    t('封存 HTTP 往返', 'Seal HTTP round trip'),
    t('任务创建至完成可见', 'Job creation to observed completion'),
    t('发布创建至门禁可见', 'Release creation to observed gate'),
  ][i];
}
function attributes(i, t) {
  const base = [
    [
      ['traceparent', m.traceparent],
      ['trace_id', m.id],
      ['event_id', m.trace.event_id],
      ['session_id', m.trace.session_id],
      ['latency_ms', m.trace.latency_ms],
    ],
    [
      ['input_ref', m.object],
      ['object_bytes', n(m.bytes)],
      ['input_state', m.trace.input_state],
      ['event_id', m.trace.event_id],
    ],
    [
      ['event_type', m.trace.event_type],
      ['trace_id', m.trace.trace_id],
      ['occurred_at', m.trace.occurred_at],
      ['error_type', m.trace.error_type],
      ['input_ref', m.trace.input_ref],
    ],
    [
      ['X-Source-Trace', m.entry.source],
      ['X-Replay-Source', Object.keys(m.result.sources).join(', ')],
      ['recording_set_id', m.trace.recording_set_id],
      ['object', m.entry.object],
      ['exact', m.entry.exact],
    ],
    [
      ['source_trace_id', m.source],
      ['job_id', m.job],
      ['case_id', m.result.case_id],
      ['sources', JSON.stringify(m.result.sources)],
      ['latency_ms', n(m.result.latency_ms)],
      ['token_usage', n(m.result.token_usage)],
    ],
    [
      ['source_trace_id', m.link.source_trace_id],
      ['release_id', m.link.release_id],
      ['baseline_job_id', m.release.baseline_job_id],
      ['candidate_job_id', m.release.candidate_job_id],
      ['dataset_version', m.link.dataset_version],
      ['generation', m.release.generation],
      [t('创建时状态', 'Status at creation'), m.release.status],
    ],
  ];
  return base[i];
}
export default function Lineage() {
  const { t } = useUI(),
    [selected, setSelected] = useState(0),
    [copy, setCopy] = useState('idle'),
    [zoom, setZoom] = useState(false);
  const copyTimer = useRef(null),
    input = useRef(null),
    inspector = useRef(null),
    stage = stages[selected],
    Icon = stage.icon;
  useEffect(() => () => clearTimeout(copyTimer.current), []);
  async function copyId() {
    try {
      await navigator.clipboard.writeText(m.id);
      setCopy('done');
    } catch {
      input.current.focus();
      input.current.select();
      setCopy(document.execCommand('copy') ? 'done' : 'select');
    }
    clearTimeout(copyTimer.current);
    copyTimer.current = setTimeout(() => setCopy('idle'), 2200);
  }
  const duration = zoom ? Math.max(...intervals.slice(0, 4).map((v) => v[1] - origin)) * 1.12 : total;
  const check = m.checks[stage.key];
  return (
    <>
      <PageHead
        title={['链路闭环', 'Trace Lineage']}
        description={[
          '从一次线上工具错误，追踪对象、录制、评测任务和灰度发布之间的真实关联。',
          'Follow one online tool error through its payload, sealed recording, evaluation and release.',
        ]}
      />
      <section className="panel trace-banner">
        <div className="trace-id-row">
          <span className="large-icon">
            <Waypoints />
          </span>
          <div>
            <span className="field-label">{t('源链路标识', 'Source trace ID')}</span>
            <div className="trace-id">
              <input readOnly ref={input} value={m.id} aria-label="source_trace_id" />
              <IconButton
                icon={copy === 'done' ? Check : Clipboard}
                label={t('复制链路 ID', 'Copy trace ID')}
                onClick={copyId}
              />
              <span className="copy-result" role="status">
                {copy === 'done' ? t('已复制', 'Copied') : copy === 'select' ? t('已选中', 'Selected') : ''}
              </span>
            </div>
          </div>
          <div className="trace-badges">
            <span className="w3c">
              W3C traceparent <Status value={m.checks.w3c_trace_preserved.passed ? 'pass' : 'fail'} />
            </span>
            <span className={'status ' + (passed === Object.keys(m.checks).length ? 'pass' : 'fail')}>
              {ratio(passed, Object.keys(m.checks).length)} {t('项通过', 'passed')}
            </span>
          </div>
        </div>
        <div className="targets">
          <span>
            <Activity />
            Prometheus
          </span>
          {m.targets.map((v) => (
            <span className="target" key={v.instance}>
              <i className={'dot ' + (v.up ? 'pass' : 'warn')} />
              {v.instance} <b>up={v.up}</b>
            </span>
          ))}
        </div>
      </section>
      <div className="lineage-workspace">
        <section className="panel waterfall">
          <PanelHead icon={Route} title={t('闭环瀑布图', 'Lineage waterfall')}>
            <code>{n(total / 1000, 3)} s</code>
          </PanelHead>
          <div className="water-tools">
            <span>
              <Clock3 />
              {t('相对审计时间', 'Relative audit time')}
            </span>
            <div className="seg">
              <button aria-pressed={!zoom} onClick={() => setZoom(false)}>
                {t('全链路', 'Full chain')}
              </button>
              <button aria-pressed={zoom} onClick={() => setZoom(true)}>
                {t('入口放大', 'Zoom ingress')}
              </button>
            </div>
          </div>
          <div className="wf-axis">
            <span>{t('服务 / 操作', 'Service / operation')}</span>
            <div>
              {[0, 0.5, 1].map((v) => (
                <i key={v}>
                  {zoom ? n(duration * v) : n((duration * v) / 1000, 2)} {zoom ? 'ms' : 's'}
                </i>
              ))}
            </div>
          </div>
          <div className="wf-rows">
            {stages.map((s, i) => {
              const start = intervals[i][0] - origin,
                end = intervals[i][1] - origin,
                visible = start < duration,
                I = s.icon;
              const operation =
                i === 4 ? t('配对评测任务', s.op) : i === 5 ? t('离线门禁 → 发布', s.op) : s.op;
              return (
                <button
                  key={s.service}
                  onClick={() => {
                    setSelected(i);
                    if (window.matchMedia('(max-width:700px)').matches)
                      inspector.current?.scrollIntoView({ block: 'start' });
                  }}
                  aria-pressed={selected === i}
                  className={'wf-row ' + (selected === i ? 'on' : '')}
                >
                  <span className="wf-key">
                    <I />
                    <span>
                      <strong>{s.service}</strong>
                      <small>{operation}</small>
                    </span>
                  </span>
                  <span className={'wf-track ' + (i >= 3 ? 'secondary' : '')} aria-label={observed(i, t)}>
                    {visible && (
                      <i
                        style={{
                          left: `${(100 * start) / duration}%`,
                          width: `${(100 * (Math.min(end, duration) - start)) / duration}%`,
                        }}
                      />
                    )}
                    <small>{visible ? badges[i] : t('窗口之外', 'Outside window')}</small>
                  </span>
                </button>
              );
            })}
          </div>
          <p className="chart-note">
            {t(
              '时间轴使用审计 HTTP 探针与任务观察窗口。MinIO 与 ClickHouse 的位置对应读回与查询。',
              'Bars use audit HTTP probes and job observation windows. MinIO and ClickHouse positions mark readback and query time.'
            )}
          </p>
          <div className="trace-checks">
            <h4>
              <ListTree />
              {t('M8 核验记录', 'M8 verification ledger')}
            </h4>
            {Object.entries(m.checks).map(([key, c]) => (
              <div key={key}>
                <code>{key}</code>
                <Status value={c.passed ? 'pass' : 'fail'} />
              </div>
            ))}
          </div>
        </section>
        <aside ref={inspector} className="panel span-inspector">
          <PanelHead icon={Icon} title={t('链路属性', 'Span attributes')}>
            <span className="suite-code">M8</span>
          </PanelHead>
          <div className="span-body">
            <span className="protocol">{stage.service}</span>
            <h3>{t(...stage.name)}</h3>
            <p>
              <Inline>{t(...stage.desc)}</Inline>
            </p>
            <div className="span-timing">
              <small>{observed(selected, t)}</small>
              <b>
                {n(
                  selected < 4 ? m.probes[selected].elapsed : intervals[selected][1] - intervals[selected][0],
                  2
                )}{' '}
                ms
              </b>
            </div>
            <h4>{t('头部与存储上下文', 'Headers & storage context')}</h4>
            <DefinitionList rows={attributes(selected, t)} />
            {selected === 0 && (
              <p className="aux-note">
                {t(
                  'traceparent 按 M8 注入夹具与审计 ID 还原。',
                  'The traceparent is reconstructed from the M8 injection fixture and audited ID.'
                )}
              </p>
            )}
            {selected === 3 && (
              <p className="aux-note">
                {t(
                  '头部值取自封存条目的 source 与评测结果的 sources。',
                  'Header values are evidenced by the sealed entry source and evaluation result sources.'
                )}
              </p>
            )}
            <div className="span-proof">
              <h4>{t('关联断言', 'Linked assertion')}</h4>
              <code>{stage.key}</code>
              <Status value={check.passed ? 'pass' : 'fail'} />
            </div>
            <SourceLink id={stage.source} />
            <ArtifactLink run="lineage" file="raw.json" />
          </div>
        </aside>
      </div>
    </>
  );
}
