import { useState } from 'react';
import {
  ArrowRight,
  Braces,
  ChevronRight,
  Fingerprint,
  GitCompareArrows,
  Layers3,
  Network,
  SlidersHorizontal,
} from 'lucide-react';
import { data, number as n, ratio } from '../data/measurements';
import { ArtifactLink, Inline, PageHead, PanelHead, SourceLink, useUI, pad } from '../ui';

const { m1, m2, m3, m4 } = data,
  b = m2.profiles[0],
  cap = m2.before;
const incidents = [
  {
    suite: 'M1',
    icon: Network,
    title: ['HTTP 连接泄漏与 502 雪崩', 'HTTP pool leak & 502 cascade'],
    name: ['每请求一个 Transport', 'Per-request Transport'],
    metric: ['闭环网关吞吐', 'Closed-loop gateway throughput'],
    measure: [m1.before, m1.peak],
    values: [`${n(m1.before)} QPS`, `${n(m1.peak)} QPS`],
    change: `${n(m1.peak / m1.before, 1)}×`,
    delta: ['吞吐恢复', 'throughput recovery'],
    before: ['transportBefore', 'closed-loop.json'],
    after: ['ceiling', 'closed-loop.json'],
    code: ['client', 'clientUse'],
    story: [
      [
        `修复前，闭环压测仅完成 ${n(m1.before)} QPS，${n(m1.before502)} 次请求全部返回 502。`,
        `The pre-fix run completed ${n(m1.before)} QPS. All ${n(m1.before502)} requests returned HTTP 502.`,
      ],
      [
        '每次模型请求都创建新的 http.Transport。空闲连接和后台 goroutine 无法在请求之间复用。',
        'Each model request created an http.Transport. Idle connections and their background goroutines accumulated across requests.',
      ],
      [
        '用 sync.OnceValue 共享默认 HTTP 客户端，共用连接池，同时保留调用方注入客户端的入口。',
        'Create the default HTTP client once with sync.OnceValue and share its pool. Callers can still inject a client.',
      ],
      [
        `在 c=${m1.beforeConcurrency} 与 c=${m1.concurrency} 的两次闭环运行中，吞吐比为 ${n(m1.peak / m1.before, 1)}×。复测完成 ${n(m1.completed)} 次请求，HTTP 错误为 ${m1.errors}。`,
        `The two closed-loop runs used c=${m1.beforeConcurrency} and c=${m1.concurrency}. Throughput rose ${n(m1.peak / m1.before, 1)}×, with ${n(m1.completed)} requests and ${m1.errors} HTTP errors on retest.`,
      ],
    ],
  },
  {
    suite: 'M2',
    icon: Layers3,
    title: ['环形队列竞争导致异常丢失', 'Ring contention dropped anomalies'],
    name: ['CAS 竞争与队列假满', 'False-full RingBuffer offers'],
    metric: ['遗漏的高优先级异常', 'Missed high-priority anomalies'],
    measure: [cap.expected - cap.captured, b.expected - b.captured],
    values: [ratio(cap.captured, cap.expected), ratio(b.captured, b.expected)],
    change: `${n((b.captured / b.expected) * 100, 0)}%`,
    delta: ['捕获率', 'capture rate'],
    before: ['captureBefore', 'report.json'],
    after: ['capture', 'report.json'],
    code: ['ring'],
    story: [
      [
        `发送 ${n(cap.expected)} 条异常事件，只找回 ${n(cap.captured)} 条。低水位时仍出现 queues_full。`,
        `${n(cap.captured)} of ${n(cap.expected)} injected anomalies were recovered. The queues_full counter advanced even at low occupancy.`,
      ],
      [
        'Workiva/RingBuffer.Offer 的 CAS 竞争可能使一次投递返回失败，采集器将它计为队列已满。',
        'Contention on Workiva/RingBuffer.Offer could fail an offer, which the collector counted as a full queue.',
      ],
      [
        '改用带逐槽序号的 Vyukov MPMC 队列。生产者在争用时重试，写完数据再发布序号。',
        'Use a Vyukov MPMC ring with per-slot sequence numbers. Contending producers retry and publish the sequence after writing the record.',
      ],
      [
        `两个预算下均保留 ${ratio(b.captured, b.expected)} 条异常，queues_full 为 ${b.drops}。`,
        `Both budget profiles preserved ${ratio(b.captured, b.expected)} anomalies with ${b.drops} queues_full drops.`,
      ],
    ],
  },
  {
    suite: 'M3',
    icon: Fingerprint,
    title: ['L1 热路径重复读取与解码', 'Repeated Redis reads on the L1 path'],
    name: ['双重 Redis RTT 与反序列化', 'Double Redis RTT & decoding'],
    metric: ['服务端 L1 P50', 'Server-side L1 P50'],
    measure: [m3.l1Before, m3.l1],
    values: [`${n(m3.l1Before, 3)} ms`, `${n(m3.l1, 3)} ms`],
    change: `${n(m3.l1Before / m3.l1)}×`,
    delta: ['延迟加速比', 'latency speedup'],
    before: ['regression', 'raw.json'],
    after: ['proxy', 'raw.json'],
    code: ['sealed'],
    story: [
      [
        `冻结数据的精确匹配仍有 ${n(m3.l1Before, 3)} ms 的服务端 P50，重复回归承担了远程缓存往返。`,
        `Exact matches on frozen data still had a server P50 of ${n(m3.l1Before, 3)} ms. Repeated regressions paid for remote cache round trips.`,
      ],
      [
        '即使清单已封存，热路径仍反复读取用例索引、获取响应并反序列化 JSON。',
        'Even after sealing, each hot-path call fetched the case index and response and decoded JSON again.',
      ],
      [
        '在不可变的 cachedManifest 内使用 sync.Map 存放已解码索引和响应。draft 与 live-cache 保留各自的读写语义。',
        'Cache decoded indexes and responses in the immutable cachedManifest using sync.Map. Draft and live-cache objects retain their mutable semantics.',
      ],
      [
        `冻结回放直方图的 P50 降至 ${n(m3.l1, 3)} ms。c=${m3.load[1].concurrency} 下实测 ${n(m3.load[1].qps)} QPS，客户端 P99 为 ${n(m3.load[1].p99, 2)} ms。`,
        `The frozen-round histogram P50 fell to ${n(m3.l1, 3)} ms. At c=${m3.load[1].concurrency} the proxy served ${n(m3.load[1].qps)} QPS with a client P99 of ${n(m3.load[1].p99, 2)} ms.`,
      ],
    ],
  },
  {
    suite: 'M4',
    icon: SlidersHorizontal,
    title: ['突发耗尽时的配额抖动', 'Quota jitter at burst exhaustion'],
    name: ['令牌桶边界的 HTTP 429', 'Burst-boundary HTTP 429s'],
    metric: ['HTTP 429 占比', 'HTTP 429 rate'],
    measure: [(100 * m4.before.rejected) / m4.before.requests, (100 * m4.after.rejected) / m4.after.requests],
    values: [ratio(m4.before.rejected, m4.before.requests), ratio(m4.after.rejected, m4.after.requests)],
    change: `${n((100 * m4.after.rejected) / m4.after.requests, 3)}%`,
    delta: ['复测拒绝率', 'retest rejection rate'],
    before: ['isolation', 'raw.json'],
    after: ['quota', 'raw.json'],
    code: ['quota'],
    story: [
      [
        `均衡突发窗口中，${n(m4.before.requests)} 个请求收到 ${m4.before.rejected} 个 HTTP 429。`,
        `The balanced burst window recorded ${m4.before.rejected} HTTP 429s in ${n(m4.before.requests)} requests.`,
      ],
      [
        '本地令牌消耗与上游收到请求之间存在传输抖动。突发额度刚好耗尽时，两端窗口边界发生错位。',
        'Transit jitter shifted arrival at the upstream relative to the local token debit. The mismatch was visible as the burst bucket drained.',
      ],
      [
        'Redis Lua 在请求与 Token 容量中预留一秒突发余量，继续按完整 RPM 与 TPM 连续补充。',
        'The Redis Lua script reserves one second of burst headroom for both capacities while retaining the full continuous RPM and TPM refill rates.',
      ],
      [
        `复测合计均衡与限流窗口，${ratio(m4.after.rejected, m4.after.requests)} 个请求被拒绝。限流阶段稳态 RPM 利用率为 ${n(m4.rpm[0], 2)}%–${n(m4.rpm[1], 2)}%。`,
        `Across the balanced and throttled retest windows, ${ratio(m4.after.rejected, m4.after.requests)} requests were rejected. Steady RPM utilization reached ${n(m4.rpm[0], 2)}%–${n(m4.rpm[1], 2)}%.`,
      ],
    ],
  },
];
const headings = [
  ['暴露现象', 'Symptom'],
  ['根因定位', 'Root cause'],
  ['修复方案', 'Fix'],
  ['复测结果', 'Verified result'],
];
function CodeLines({ id }) {
  const src = data.sources[id];
  return (
    <pre className="code-lines" tabIndex="0">
      <code>
        {src.text.split('\n').map((line, i) => (
          <span className="code-row" key={i}>
            <i aria-hidden="true">{src.line + i}</i>
            <span>
              {line
                .split(/(\/\/.*|-- .*|\b(?:func|var|if|return|for|local|then|end|nil|true|false)\b)/g)
                .map((part, j) => (
                  <span
                    key={j}
                    className={
                      j % 2
                        ? part.startsWith('//') || part.startsWith('--')
                          ? 'comment'
                          : 'keyword'
                        : undefined
                    }
                  >
                    {part}
                  </span>
                ))}
            </span>
          </span>
        ))}
      </code>
    </pre>
  );
}
export default function Bottlenecks() {
  const { t } = useUI(),
    [index, setIndex] = useState(0),
    cur = incidents[index],
    Icon = cur.icon;
  const value = (v) =>
    index === 1 ? n(v) : index === 3 ? n(v, 4) + '%' : index === 2 ? n(v, 3) + ' ms' : n(v, 1) + ' QPS';
  return (
    <>
      <PageHead
        title={['排障复盘', 'Bottlenecks']}
        description={[
          '四个在压测中暴露的生产瓶颈，从故障证据追到修复代码。',
          'Four bottlenecks caught under load, traced from the first symptom to the fix and its retest.',
        ]}
      />
      <div className="incident-layout">
        <div className="incident-menu" aria-label={t('故障案例', 'Incident cases')}>
          {incidents.map((inc, i) => {
            const I = inc.icon;
            return (
              <button
                key={inc.suite}
                className={'incident-card ' + (index === i ? 'on' : '')}
                aria-pressed={index === i}
                onClick={() => setIndex(i)}
              >
                <div>
                  <span className="icon-tile">
                    <I />
                  </span>
                  <small>
                    {inc.suite} / #{pad(i + 1)}
                  </small>
                  <ChevronRight />
                </div>
                <strong>
                  <Inline>{t(...inc.name)}</Inline>
                </strong>
                <span className="before-after">
                  {inc.values[0]} <ArrowRight /> {inc.values[1]}
                </span>
              </button>
            );
          })}
        </div>
        <article className="panel incident-detail">
          <PanelHead icon={Icon} title={t(...cur.title)}>
            <code>#{pad(index + 1)}</code>
          </PanelHead>
          <div className="incident-content">
            <div className="compare-widget">
              <div className="compare-head">
                <h3>
                  <GitCompareArrows />
                  {t(...cur.metric)}
                </h3>
                <span>
                  {cur.change} <small>{t(...cur.delta)}</small>
                </span>
              </div>
              {[0, 1].map((i) => (
                <div className="compare-row" key={i}>
                  <span>{i ? t('修复后', 'After') : t('修复前', 'Before')}</span>
                  <div>
                    <i
                      style={{ width: `${(100 * cur.measure[i]) / Math.max(...cur.measure)}%` }}
                      className={i ? 'after' : ''}
                    />
                  </div>
                  <b>{value(cur.measure[i])}</b>
                </div>
              ))}
            </div>
            <div className="story">
              {cur.story.map((p, i) => (
                <section key={i}>
                  <h4>
                    <span className="story-pin" />
                    {t(...headings[i])}
                  </h4>
                  <p>
                    <Inline>{t(...p)}</Inline>
                  </p>
                </section>
              ))}
            </div>
            <div className="fix-code">
              <div>
                <h4>
                  <Braces />
                  {t('修复代码', 'Source excerpt')}
                </h4>
                <SourceLink id={cur.code[0]} />
              </div>
              {cur.code.map((id) => (
                <CodeLines key={id} id={id} />
              ))}
            </div>
            <div className="incident-artifacts">
              {[cur.before, cur.after].map(([run, file], i) => (
                <div key={run}>
                  <small>{i ? t('修复后', 'After') : t('修复前', 'Before')}</small>
                  <ArtifactLink run={run} file={file} />
                </div>
              ))}
            </div>
          </div>
        </article>
      </div>
    </>
  );
}
