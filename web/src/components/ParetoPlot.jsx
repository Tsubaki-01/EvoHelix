import { useState } from 'react';
import { ChartScatter } from 'lucide-react';
import { PanelHead, useUI } from '../ui';
import { Select, pct } from './Workspace';
import { number } from './Charts';

export default function ParetoPlot({ records, frontier, open }) {
  const { t } = useUI();
  const [x, setX] = useState('cost_micros'),
    [y, setY] = useState('pass_rate');
  const [hover, setHover] = useState(null);
  const members = new Set(frontier.map((row) => row.experiment_id));
  const max = Math.max(1, ...records.map((row) => row.metrics[x])) * 1.05;
  const points = records.map((row) => {
    const rejected = row.metrics.safety_vetos > 0 || /reject/i.test(row.status);
    return {
      row,
      id: row.experiment_id,
      rejected,
      front: !rejected && members.has(row.experiment_id),
      cx: 84 + (844 * row.metrics[x]) / max,
      cy: 297 - 262 * row.metrics[y],
    };
  });
  const lines = new Map();
  for (const p of points.filter((p) => p.front).sort((a, b) => a.cx - b.cx)) {
    const key = p.row.dataset_version;
    if (!lines.has(key)) lines.set(key, []);
    lines.get(key).push(p.cx + ',' + p.cy);
  }
  const selected = points.find((point) => point.id === hover);
  return (
    <section className="panel">
      <PanelHead icon={ChartScatter} title={t('帕累托前沿', 'Pareto frontier')}>
        <div className="plot-options">
          <Select
            label="X"
            value={x}
            options={['cost_micros', 'p99_latency_ms']}
            onChange={(e) => setX(e.target.value)}
          />
          <Select
            label="Y"
            value={y}
            options={['pass_rate', 'pass_pow_k']}
            onChange={(e) => setY(e.target.value)}
          />
        </div>
      </PanelHead>
      {points.length ? (
        <div className="scatter-scroll">
          <div className="scatter">
            <svg
              viewBox="0 0 970 350"
              role="group"
              aria-label={t('实验指标散点图', 'Experiment metrics scatter plot')}
            >
              {[0, 0.25, 0.5, 0.75, 1].map((f) => (
                <g key={f}>
                  <path
                    d={'M84 ' + (297 - 262 * f) + 'H928 M' + (84 + 844 * f) + ' 35V297'}
                    stroke="var(--border-subtle)"
                    strokeDasharray="4 4"
                  />
                  <text x="72" textAnchor="end" y={301 - 262 * f}>
                    {pct(f)}
                  </text>
                  <text x={84 + 844 * f} y="319" textAnchor="middle">
                    {number(f * max)}
                  </text>
                </g>
              ))}
              <text x="84" y="18">
                {y} ↑
              </text>
              <text x="510" y="342" textAnchor="middle">
                ← {x}
              </text>
              {[...lines].map(([dataset, line]) => (
                <polyline
                  key={dataset}
                  fill="none"
                  points={line.join(' ')}
                  stroke="var(--accent-primary)"
                  strokeWidth="1.8"
                  strokeDasharray="5 3"
                />
              ))}
              {points.map(({ cx, cy, id, rejected, front, row }) => (
                <g
                  transform={'translate(' + cx + ' ' + cy + ')'}
                  key={id}
                  tabIndex="0"
                  role="button"
                  aria-label={row.config_version + ' · ' + id}
                  className="experiment-point"
                  onClick={() => open(id)}
                  onKeyDown={(e) => {
                    if (e.key === 'Enter' || e.key === ' ') {
                      e.preventDefault();
                      open(id);
                    }
                  }}
                  onMouseEnter={() => setHover(id)}
                  onMouseLeave={() => setHover(null)}
                  onFocus={() => setHover(id)}
                  onBlur={() => setHover(null)}
                >
                  <circle r="12" fill="transparent" />
                  {front && (
                    <circle r="9" fill="var(--bg-surface)" stroke="var(--accent-primary)" strokeWidth="2" />
                  )}
                  {rejected ? (
                    <path d="M-5 -5L5 5M-5 5L5 -5" stroke="var(--plot-muted)" strokeWidth="3" />
                  ) : (
                    <circle r="5" fill={front ? 'var(--accent-primary)' : 'var(--accent-secondary)'} />
                  )}
                </g>
              ))}
            </svg>
            {selected && (
              <div
                className="point-label"
                style={{
                  left: selected.cx / 9.7 + '%',
                  top: selected.cy / 3.5 + '%',
                  transform: 'translate(' + (selected.cx > 600 ? '-105%' : '6%') + ',-40%)',
                }}
              >
                <b>{selected.row.config_version}</b> · {selected.row.dataset_version}
                <br />
                {x} · {number(selected.row.metrics[x])}
                <br />
                {y} · {pct(selected.row.metrics[y])}
                <br />
                {selected.row.status}
              </div>
            )}
          </div>
        </div>
      ) : (
        <div className="empty">{t('没有实验数据', 'No experiments')}</div>
      )}
      <div className="legend scatter-key">
        <span>
          <b>◎</b>
          {t('前沿（按数据集）', 'Frontier by dataset')}
        </span>
        <span>
          <b>●</b>
          {t('其他实验', 'Other runs')}
        </span>
        <span>✕ {t('否决或拒绝', 'Vetoed or rejected')}</span>
      </div>
    </section>
  );
}
