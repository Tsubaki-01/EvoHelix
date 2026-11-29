import { useState } from 'react';
import { Gauge, GitCompareArrows, SlidersHorizontal } from 'lucide-react';
import { data, number as n, speedup } from '../data/measurements';
import { Inline, useUI } from '../ui';

const { m1, m3, m4, m5, m6, m7 } = data;
function Plot({ title, sub, icon: Icon, children }) {
  const [tip, setTip] = useState(null);
  const mark = (key, text, draw) => (
    <g
      className="plot-mark"
      key={key}
      role="img"
      tabIndex="0"
      aria-label={text}
      onMouseEnter={() => setTip(text)}
      onMouseLeave={() => setTip(null)}
      onFocus={() => setTip(text)}
      onBlur={() => setTip(null)}
      onClick={() => setTip(text)}
    >
      <title>{text}</title>
      {draw}
    </g>
  );
  return (
    <section className="panel chart-panel">
      <h3>
        <Icon />
        {title}
      </h3>
      <div className="chart-sub">{sub}</div>
      <div
        className="plot-wrap"
        onKeyDown={(e) => {
          if (e.key === 'Escape') setTip(null);
        }}
      >
        <svg viewBox="0 0 340 216" role="group" aria-label={title}>
          {children(mark)}
        </svg>
        {tip && (
          <div className="chart-tooltip" role="tooltip">
            {tip}
          </div>
        )}
      </div>
    </section>
  );
}
function BarLine({ y, label, value, fraction, fill }) {
  return (
    <>
      <rect className="hit-area" x="0" y={y - 13} width="340" height="32" />
      <text className="plot-label" x="2" y={y}>
        <Inline svg>{label}</Inline>
      </text>
      <text className="plot-value" x="338" y={y} textAnchor="end">
        {value}
      </text>
      <rect className="track" x="2" y={y + 6} width="336" height="6" rx="2" />
      <rect x="2" y={y + 6} width={336 * fraction} height="6" fill={fill} rx={Math.min(2, 168 * fraction)} />
    </>
  );
}
export function Charts() {
  const { t } = useUI();
  const recovery = [
    [t('孤儿 Pod', 'Orphan pod'), m6.orphan],
    [t('KEDA · Kafka', 'KEDA · Kafka'), m6.keda.kafka.wake_seconds],
    [t('致命故障回滚', 'Fatal rollback'), m7.rollback.fatal.injection_to_last_gateway_s, 5],
    [t('Worker 接管', 'Worker reclaim'), m5.reclaim, 10],
    ['KEDA · PG', m6.keda.postgresql.wake_seconds],
    [t('主节点切换', 'Leader failover'), m5.leader, 10],
  ];
  const timing = [
    [t('串行直连 · 估算', 'Serial direct · est.'), m3.serial, 'var(--plot-muted)'],
    [t('16 路直连', '16-way direct'), m3.direct, 'var(--accent-secondary)'],
    [t('16 路回放', '16-way replay'), m3.replay, 'var(--accent-primary)'],
  ];
  const online = m4.fair.online_admitted,
    ev = m4.fair.eval_admitted,
    share = online / (online + ev);
  return (
    <div className="charts">
      <Plot
        title={t('回归加速与代理吞吐', 'Regression & throughput')}
        sub={`${n(m3.cases)} ${t('个用例', 'cases')} · ${n(speedup, 1)}×`}
        icon={GitCompareArrows}
      >
        {(mark) => (
          <>
            {timing.map(([label, v, fill], i) =>
              mark(
                label,
                `${label} · ${n(v, 3)} s`,
                <BarLine
                  y={17 + i * 35}
                  label={label}
                  value={`${n(v, 2)} s`}
                  fraction={v / m3.serial}
                  fill={fill}
                />
              )
            )}
            <path className="plot-rule" d="M2 122H338" />
            <text className="plot-caption" x="2" y="141">
              {t('闭环吞吐', 'Closed-loop throughput')}
            </text>
            {[
              [t('回放代理', 'Replay proxy'), m3.load[1].qps, 'var(--accent-secondary)'],
              [t('网关', 'Gateway'), m1.peak, 'var(--accent-primary)'],
            ].map(([label, v, fill], i) =>
              mark(
                label,
                `${label} · ${n(v, 2)} QPS`,
                <BarLine
                  y={164 + i * 34}
                  label={label}
                  value={`${n(v)} QPS`}
                  fraction={v / m3.load[1].qps}
                  fill={fill}
                />
              )
            )}
          </>
        )}
      </Plot>
      <Plot
        title={t('故障接管与恢复', 'Failover & recovery')}
        sub={t('实测秒数 · 竖线为审计时限', 'Measured seconds · ticks mark audited SLAs')}
        icon={Gauge}
      >
        {(mark) => (
          <>
            {recovery.map(([label, v, target], i) => {
              const y = 16 + i * 30;
              return mark(
                label,
                `${label} · ${n(v, 3)} s${target ? ' / SLA ' + target + ' s' : ''}`,
                <>
                  <rect className="hit-area" y={y - 12} width="340" height="30" />
                  <text className="plot-label" x="2" y={y + 5}>
                    {label}
                  </text>
                  <rect className="track" x="127" y={y - 4} width="149" height="7" rx="2" />
                  <rect
                    x="127"
                    y={y - 4}
                    width={(v / 10) * 149}
                    height="7"
                    rx="2"
                    fill="var(--accent-primary)"
                  />
                  {target && <path className="sla-tick" d={`M${127 + (target / 10) * 149} ${y - 8}v15`} />}
                  <text className="plot-value" x="338" y={y + 5} textAnchor="end">
                    {n(v, 2)} s
                  </text>
                </>
              );
            })}
            <path className="plot-rule" d="M127 190H276" />
            {[0, 5, 10].map((v) => (
              <text key={v} className="axis" x={127 + (149 * v) / 10} y="208" textAnchor="middle">
                {v} s
              </text>
            ))}
          </>
        )}
      </Plot>
      <Plot
        title={t('公平调度与模型隔离', 'Fairness & model isolation')}
        sub={t('在线与评测双队列 · 模型独立配额', 'Online / eval lanes · per-model quotas')}
        icon={SlidersHorizontal}
      >
        {(mark) => (
          <>
            {mark(
              'floor',
              `${t('在线 / 评测', 'Online / eval')} · ${online} : ${ev}`,
              <>
                <rect className="hit-area" width="340" height="70" />
                <text className="plot-label" x="2" y="17">
                  {t('双队列积压', 'Both lanes backlogged')}
                </text>
                <text className="plot-value" x="338" y="17" textAnchor="end">
                  {online} : {ev}
                </text>
                <rect x="2" y="28" width={336 * share} height="16" rx="2" fill="var(--accent-primary)" />
                <rect
                  x={4 + 336 * share}
                  y="28"
                  width={336 * (1 - share) - 2}
                  height="16"
                  rx="2"
                  fill="var(--accent-secondary)"
                />
                <text className="plot-caption" x="2" y="61">
                  {t('在线', 'Online')} {n(share * 100)}%
                </text>
                <text className="plot-caption" x="338" y="61" textAnchor="end">
                  {t('评测保底', 'Eval floor')} {n(m4.fair.eval_share * 100, 2)}%
                </text>
              </>
            )}
            {mark(
              'borrow',
              `${t('空闲借用', 'Idle borrowing')} · ${m4.fair.max_idle_borrowing_percent}%`,
              <BarLine
                y={96}
                label={t('在线空闲时借用', 'Borrowing when online is idle')}
                value={`${n(m4.fair.max_idle_borrowing_percent)}%`}
                fraction={m4.fair.max_idle_borrowing_percent / 100}
                fill="var(--accent-secondary)"
              />
            )}
            <path className="plot-rule" d="M2 128H338" />
            {mark(
              'isolation',
              `${t('跨模型衰减', 'Neighbor attenuation')} · ${n(m4.isolation, 3)}% · < 5%`,
              <>
                <rect className="hit-area" y="139" width="340" height="75" />
                <text className="plot-label" x="2" y="153">
                  {t('相邻模型吞吐衰减', 'Neighbor throughput attenuation')}
                </text>
                <text className="plot-value" x="338" y="153" textAnchor="end">
                  {n(m4.isolation, 3)}%
                </text>
                <path className="plot-rule" d="M2 176H332" />
                <path className="sla-tick" d="M57 171v10M332 169v14" />
                <circle cx={57 + m4.isolation * 55} cy="176" r="4.5" fill="var(--accent-primary)" />
                <text className="axis" x="57" y="202" textAnchor="middle">
                  0%
                </text>
                <text className="axis" x="338" y="202" textAnchor="end">
                  {t('门限', 'Limit')} 5%
                </text>
              </>
            )}
          </>
        )}
      </Plot>
    </div>
  );
}
