import { useId, useState } from 'react';
import { ChartNoAxesCombined } from 'lucide-react';
import { useUI } from '../ui';

const palette = [
  '--accent-primary',
  '--accent-secondary',
  '--teal',
  '--status-warn',
  '--status-fail',
  '--plot-muted',
];
const color = (i) => 'var(' + palette[i % palette.length] + ')';
const clock = (time) => new Date(time * 1000).toTimeString().slice(0, 8);
export const number = (n, digits = 2) =>
  n == null ? '—' : n.toLocaleString('en-US', { maximumFractionDigits: digits });
export function bytes(n) {
  if (n == null) return '—';
  const i = n >= 2 ** 30 ? 3 : n >= 2 ** 20 ? 2 : n >= 1024 ? 1 : 0;
  return number(n / 1024 ** i) + ' ' + ['B', 'KiB', 'MiB', 'GiB'][i];
}

export function MetricCard({ label, value, sub, tone = 'sky', icon: Icon }) {
  return (
    <article className={'panel kpi ' + tone}>
      <div className="row">
        {Icon && (
          <span className="tile">
            <Icon />
          </span>
        )}
        {label}
      </div>
      <strong>{value}</strong>
      <small>{sub}</small>
    </article>
  );
}

export function StackedRatioBar({ segments, totalLabel }) {
  const total = segments.reduce((sum, s) => sum + s.value, 0);
  return (
    <div className="ratio">
      <div className="track">
        {total > 0 &&
          segments.map(({ label, value, color: c }, i) => (
            <i key={label} style={{ width: (value / total) * 100 + '%', background: c || color(i) }} />
          ))}
      </div>
      <div className="legend">
        {segments.map(({ label, value, color: c }, i) => (
          <span key={label}>
            <i style={{ background: c || color(i) }} />
            {label} <b>{total ? number((value * 100) / total, 1) + '%' : '—'}</b>
          </span>
        ))}
        {totalLabel}
      </div>
    </div>
  );
}

export function TimeSeriesChart({ title, subtitle, series, unit = '', height = 170 }) {
  const { t } = useUI();
  const [cursor, setCursor] = useState(null);
  const uid = useId();
  const lines = series.filter((s) => s.points.some(([, v]) => v != null));
  const points = lines.flatMap((s) => s.points);
  const times = points.map(([time]) => time);
  const start = Math.min(...times),
    end = Math.max(...times);
  const max = Math.max(0, ...points.map(([, v]) => v)) || 1;
  const x = (time) => (end === start ? 50 : ((time - start) / (end - start)) * 100);
  const y = (value) => 98 - (value / max) * 94;
  const format = (n) => (unit === 'B' ? bytes(n) : number(n, max < 1 ? 4 : 2) + (n == null ? '' : unit));
  const hoverTime = start + cursor * (end - start);
  const nearest = lines.map(({ points }) =>
    points.reduce((a, b) => (Math.abs(a[0] - hoverTime) < Math.abs(b[0] - hoverTime) ? a : b)),
  );
  return (
    <div className="chart">
      <div className="chart-title">
        <h3>{title}</h3>
        <small>{subtitle}</small>
      </div>
      {!lines.length ? (
        <div className="empty" style={{ height }}>
          <ChartNoAxesCombined />
          {t('此时段没有 Prometheus 样本', 'No Prometheus samples in range')}
        </div>
      ) : (
        <>
          <div
            className="plot"
            style={{ height }}
            onPointerMove={(e) => {
              const box = e.currentTarget.getBoundingClientRect();
              setCursor((e.clientX - box.left) / box.width);
            }}
            onPointerLeave={() => setCursor(null)}
          >
            {[0, 0.25, 0.5, 0.75, 1].map((f) => (
              <div key={f} className="gridline" style={{ top: y(max * f) + '%' }}>
                <span>{format(max * f)}</span>
              </div>
            ))}
            <svg viewBox="0 0 100 100" preserveAspectRatio="none" aria-label={title} role="img">
              <defs>
                <linearGradient id={uid} x2="0" y2="1">
                  <stop stopColor={color(0)} stopOpacity=".16" />
                  <stop offset="1" stopColor={color(0)} stopOpacity=".01" />
                </linearGradient>
              </defs>
              {lines.map(({ points, label }, i) => {
                const path = points
                  .map(([time, v], j) =>
                    v == null ? '' : (points[j - 1]?.[1] == null ? 'M' : 'L') + x(time) + ' ' + y(v),
                  )
                  .join(' ');
                return (
                  <g key={label}>
                    {lines.length === 1 && points.every((p) => p[1] != null) && (
                      <path d={path + ' L100 98 H0 Z'} fill={'url(#' + uid + ')'} />
                    )}
                    <path
                      d={path}
                      fill="none"
                      vectorEffect="non-scaling-stroke"
                      stroke={color(i)}
                      strokeWidth="2"
                      strokeLinejoin="round"
                    />
                  </g>
                );
              })}
            </svg>
            {lines.map(({ points, label }, i) => {
              const [time, v] = cursor == null ? points.at(-1) : nearest[i];
              return (
                v != null && (
                  <i
                    key={label}
                    className="marker"
                    style={{ left: x(time) + '%', top: y(v) + '%', background: color(i) }}
                  />
                )
              );
            })}
            {cursor != null && (
              <div className="crosshair" style={{ left: cursor * 100 + '%' }}>
                <div className={'tooltip' + (cursor > 0.5 ? ' left' : '')}>
                  {clock(nearest[0][0])}
                  {lines.map(({ label }, i) => (
                    <div key={label}>
                      {label} · {format(nearest[i][1])}
                    </div>
                  ))}
                </div>
              </div>
            )}
            <div className="ticks">
              {[0, 0.5, 1].map((f) => (
                <span key={f}>{clock(start + f * (end - start))}</span>
              ))}
            </div>
          </div>
          <div className="legend">
            {lines.map(({ label, points }, i) => (
              <span key={label}>
                <i style={{ background: color(i) }} />
                {label}
                <b>{format(points.at(-1)[1])}</b>
              </span>
            ))}
          </div>
        </>
      )}
    </div>
  );
}
